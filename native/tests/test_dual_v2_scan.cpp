#include "xuntrade/dual_channel_v2/owner.hpp"
#include <chrono>
#include <stdexcept>
#include <thread>

using namespace xuntrade::v2;
namespace {
void require(bool ok, const char* label) {
    if (!ok) throw std::runtime_error(label);
}

enum class Arrival { none, report, cancel, fence, stop, delay, lease };

struct Feed : Sdk {
    Mapping& m;
    OfflineSdk sdk;
    Arrival arrival;
    std::array<std::uint64_t, 32> sent{};
    unsigned calls{};
    bool injected{true};
    Feed(Mapping& map, Arrival action) : m(map), arrival(action) {}

    SdkResult send(const Event& order) noexcept override {
        sent.at(calls++) = order.command_seq;
        auto result = sdk.send(order);
        if (calls != 1) return result;
        auto e = order;
        switch (arrival) {
        case Arrival::report:
            e.kind = Kind::callback; e.sdk_seq = 1; e.native_id = result.native_id;
            e.status = 3; e.cumulative = 1; e.executed_value = 100;
            injected = m.ring(callbacks).push_multi(e);
            break;
        case Arrival::cancel:
            e.kind = Kind::cancel; e.reference_producer = 1; e.reference_seq = 1;
            e.producer = 2; e.command_seq = 3;
            injected = m.ring(cancels + 1).push(e);
            break;
        case Arrival::fence:
            e.kind = Kind::fence;
            injected = m.ring(controls).push(e);
            break;
        case Arrival::stop: m.header().stop.value.fetch_or(1, release); break;
        case Arrival::delay: std::this_thread::sleep_for(std::chrono::milliseconds(20)); break;
        case Arrival::lease: std::this_thread::sleep_for(std::chrono::milliseconds(220)); break;
        case Arrival::none: break;
        }
        return result;
    }
    SdkResult cancel(const Event& order, const std::array<char, 64>& id) noexcept override {
        sent.at(calls++) = order.command_seq;
        return sdk.cancel(order, id);
    }
};

struct Fixture {
    Mapping m;
    Feed sdk;
    Owner owner;
    Event order{};
    explicit Fixture(Arrival action = Arrival::none)
        : m("scan_" + std::to_string(monotonic_ns()), true, Settings{}, false),
          sdk(m, action), owner(m, sdk, 9) {
        Event grant{};
        grant.kind = Kind::grant;
        grant.account = grant.generation = grant.epoch = grant.grant_id = grant.grant_seq = 1;
        grant.quota = 100000;
        grant.lease_ns = monotonic_ns() + (action == Arrival::lease ? 200000000ULL : 60000000000ULL);
        require(m.ring(controls).push(grant) && owner.step(0), "grant");
        order.kind = Kind::new_order; order.symbol[0] = 'X';
        order.account = order.generation = order.epoch = order.quantity = order.side = 1;
        order.price = 100; order.deadline_ns = monotonic_ns() + 60000000000ULL;
    }
    void post(unsigned lane, unsigned seq) {
        order.producer = lane + 1; order.command_seq = seq;
        require(m.ring(commands + lane).push(order), "input");
    }
    void step() { require(owner.step(0, ScanPolicy::catch_up), "progress"); }
};

void fairness(ScanPolicy policy) {
    Fixture f;
    for (unsigned seq = 1; seq <= 12; ++seq) f.post((seq - 1) % producers, seq);
    require(f.owner.step(0, policy), "first sweep");
    unsigned budget = policy == ScanPolicy::catch_up ? 8 : 4;
    require(f.sdk.calls == budget, "bounded budget");
    for (unsigned i = 0; i < producers; ++i)
        require(f.m.ring(commands + i).size() == (12 - budget) / producers, "per-lane budget");
    while (f.owner.step(0, policy)) {}
    require(f.sdk.calls == 12 && f.m.header().held.value.load() == 1200, "exactly once");
    for (unsigned i = 0; i < 12; ++i) require(f.sdk.sent[i] == i + 1, "round-robin order");
}

void interrupt(Arrival action) {
    Fixture f(action);
    f.post(0, 1);
    if (action == Arrival::delay) f.order.deadline_ns = monotonic_ns() + 5000000ULL;
    f.post(0, 2);
    f.step();
    require(f.sdk.injected && f.sdk.calls == 1, "no second SDK call");
    if (action == Arrival::delay || action == Arrival::lease) {
        auto out = f.m.ring(replies);
        out.pop();
        auto reason = action == Arrival::delay ? "DEADLINE_EXPIRED" : "AUTH_EXPIRED";
        require(out.front() && out.front()->kind == Kind::refused &&
                std::string(out.front()->reason.data()) == reason, "refresh time");
        return;
    }
    require(f.m.ring(commands).size() == 1, "priority interrupted catch-up");
    if (action == Arrival::stop) return;
    f.step();
    if (action == Arrival::report) {
        auto out = f.m.ring(replies);
        out.pop();
        require(out.front() && out.front()->kind == Kind::callback, "callback first");
        out.pop();
        require(out.front() && out.front()->command_seq == 2 && f.m.header().spent.value.load() == 100,
                "order after report");
    } else if (action == Arrival::cancel) {
        require(f.sdk.calls == 3 && f.sdk.sent[1] == 3 && f.sdk.sent[2] == 2, "cancel first");
    } else {
        require(f.sdk.calls == 1 && !f.m.ring(commands).front(), "fence before order");
    }
}

void credit() {
    Fixture f;
    auto replies_out = f.m.ring(replies);
    for (unsigned i = 1; i < f.m.header().settings.capacity; ++i)
        require(replies_out.push(f.order), "fill replies");
    f.post(0, 1); f.post(0, 2); f.post(1, 3); f.post(1, 4);
    f.step();
    require(f.sdk.calls == 3 && f.m.ring(commands).size() == 1 &&
            f.m.ring(commands + 1).size() == 0, "independent lane credit");
    replies_out.pop();
    f.step();
    require(f.sdk.calls == 4 && f.sdk.sent[3] == 2, "resume blocked lane");
}
}

int main() {
    fairness(ScanPolicy::single);
    fairness(ScanPolicy::catch_up);
    for (auto action : {Arrival::report, Arrival::cancel, Arrival::fence, Arrival::stop, Arrival::delay, Arrival::lease})
        interrupt(action);
    credit();
}
