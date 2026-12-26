#include "xuntrade/dual_channel_v2/benchmark.hpp"
#include "xuntrade/dual_channel_v2/owner.hpp"
#include "xuntrade/dual_channel_v2/owner_priority.hpp"
#include <chrono>
#include <stdexcept>
#include <thread>

using namespace xuntrade::v2;
namespace {
void require(bool ok, const char* label) {
    if (!ok) throw std::runtime_error(label);
}

void open_loop_pressure() {
    Settings cfg{};
    Mapping m("pressure_" + std::to_string(monotonic_ns()), true, cfg, false);
    const auto count = cfg.capacity + 4;
    // No consumer. Filling the ring must not turn the driver into a closed loop.
    const auto r = benchmark(m, 123, count, 1000000, 1, 0, 1, 5000000, 50000000, BenchDrain::hot_only);
    require(!r.settled && !r.errors && m.ring(0).size() == cfg.capacity, "pressure accounting");
    for (unsigned i = 0; i < count; ++i) {
        const auto& s = r.samples[i];
        require(s.scheduled == r.begin + i * 1000 && s.attempt >= s.scheduled, "planned time");
        require(s.pushed == (i < cfg.capacity) && !s.reply, "full ring");
    }
    Event stray{};
    // A stale notification must fail a run even if the lane never receives work.
    require(m.ring(replies + 3).push(stray), "inactive notification");
    m.header().stop.value.store(16, release);
    const auto stop = benchmark(m, 124, 5, 100000, count + 1, 0, 4, 5000000, 50000000, BenchDrain::hot_only);
    require(stop.errors == 1, "stray notification detected");
    for (unsigned i = 0; i < 5; ++i) {
        const auto& s = stop.samples[i];
        require(s.scheduled == stop.begin + i * 10000 && !s.attempt && !s.pushed, "stopped schedule");
    }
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

void order_directory() {
    Settings cfg{};
    cfg.max_orders = 8;
    Mapping m("directory_" + std::to_string(monotonic_ns()), true, cfg, false);
    OfflineSdk sdk;
    Owner owner(m, sdk, 9);
    Event e{};
    e.kind = Kind::grant;
    e.account = e.generation = e.epoch = e.grant_id = e.grant_seq = 1;
    e.quota = 100000; e.lease_ns = monotonic_ns() + 60000000000ULL;
    require(m.ring(controls).push(e) && owner.step(0), "directory grant");
    e.kind = Kind::new_order; e.price = 100; e.quantity = e.side = 1; e.symbol[0] = 'X';
    e.deadline_ns = e.lease_ns;
    auto submit = [&](unsigned lane, unsigned seq) {
        e.producer = lane + 1; e.command_seq = seq;
        require(m.ring(commands + lane).push(e) && owner.step(0), "directory order");
        auto replies_in = m.ring(replies + lane);
        require(replies_in.front() != nullptr, "directory response");
        auto reply = *replies_in.front(); replies_in.pop();
        return reply;
    };
    e.price = 0;
    require(submit(0, 1).kind == Kind::refused, "reject before allocation");
    e.price = 100;
    // Force the same recent slot for different sequences on all four lanes.
    std::array<Event, 8> accepted{};
    for (unsigned i = 0; i < accepted.size(); ++i) {
        accepted[i] = submit(i % producers, 64 * (i / producers) + 2);
        require(accepted[i].kind == Kind::sdk_accepted, "distinct producer identities");
    }
    auto full = submit(0, 67);
    require(full.kind == Kind::refused && std::string(full.reason.data()) == "IDENTITY_CAPACITY",
            "directory capacity");
    for (unsigned i = 0; i < accepted.size(); ++i)
        require(submit(i % producers, 64 * (i / producers) + 2) == accepted[i], "replay at capacity");
    for (unsigned i = 0; i < accepted.size(); ++i) {
        auto cb = accepted[accepted.size() - 1 - i];
        cb.kind = Kind::callback; cb.sdk_seq = i + 1; cb.status = 3;
        cb.cumulative = 1; cb.executed_value = 100;
        require(m.ring(callbacks).push_multi(cb) && owner.step(0), "reverse-order fill");
    }
    require(m.header().spent.value.load() == 800 && !m.header().held.value.load() &&
            m.header().sdk_calls.value.load() == 8 && !m.header().fault.value.load(), "directory accounting");
}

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

void wakeups(ScanPolicy policy) {
    Fixture f;
    auto& h = f.m.header();
    std::thread worker([&] { f.owner.run(policy); });
    struct Join {
        Header& h; std::thread& worker;
        ~Join() { h.stop.value.fetch_or(1, release); worker.join(); }
    } join{h, worker};
    auto wait = [](auto predicate) {
        auto limit = monotonic_ns() + 2000000000ULL;
        while (!predicate()) {
            require(monotonic_ns() < limit, "owner did not notice an idle publication");
            std::this_thread::yield();
        }
    };
    auto get = [&](unsigned lane, Kind kind) {
        auto q = f.m.ring(replies + lane);
        wait([&] { return q.front() != nullptr; });
        auto e = *q.front(); q.pop();
        require(e.kind == kind, "wake reply kind");
        return e;
    };
    auto idle = [] { std::this_thread::sleep_for(std::chrono::milliseconds(1)); };
    for (unsigned i = 0; i < producers; ++i) {
        idle();
        f.post(i, 1);
        auto first = get(i, Kind::sdk_accepted);
        auto cancel = f.order;
        cancel.kind = Kind::cancel; cancel.command_seq = 2;
        cancel.reference_producer = i + 1; cancel.reference_seq = 1;
        idle();
        require(f.m.ring(cancels + i).push(cancel), "publish cancel");
        get(i, Kind::sdk_accepted);
        first.kind = Kind::callback; first.status = 3; first.cumulative = 1;
        first.executed_value = 100; first.sdk_seq = i + 1;
        idle();
        require(f.m.ring(callbacks).push_multi(first), "publish callback");
        get(i, Kind::callback);
    }
    // No reply credit: leave the input queued and retry even without a fresh head change.
    auto out = f.m.ring(replies);
    for (unsigned n = 0; n < h.settings.capacity; ++n) require(out.push(f.order), "fill credit");
    f.post(0, 3);
    idle();
    require(f.m.ring(commands).size() == 1, "command lost under backpressure");
    for (unsigned n = 0; n < h.settings.capacity; ++n) out.pop();
    get(0, Kind::sdk_accepted);
    auto fence = f.order;
    fence.kind = Kind::fence;
    auto count = h.published.value.load(acquire);
    idle();
    require(f.m.ring(controls).push(fence), "publish control");
    wait([&] { return h.published.value.load(acquire) == count + 1; });
    f.post(0, 4);
    get(0, Kind::refused);
    require(!h.fault.value.load(acquire) && h.sdk_calls.value.load(acquire) == 9, "exact calls");
    idle(); // Join also tests stop when there are no more commands.
}

void callback_during_send() {
    Fixture f(Arrival::report);
    f.post(0, 1); f.post(1, 2);
    f.step();
    auto facts_in = f.m.ring(facts);
    // Grant, first intent, first acceptance, in-send callback, then lane two.
    for (auto kind : {Kind::control, Kind::intent, Kind::sdk_accepted, Kind::callback,
                      Kind::intent, Kind::sdk_accepted}) {
        require(facts_in.front() && facts_in.front()->kind == kind, "callback before next lane");
        facts_in.pop();
    }
    require(f.sdk.calls == 2 && f.m.header().spent.value.load() == 100, "callback accounting");
}
void callback_budget() {
    Fixture f;
    f.post(0, 1); f.step();
    auto out = f.m.ring(replies);
    auto event = *out.front(); out.pop();
    event.kind = Kind::callback; event.sdk_seq = 1; event.status = 3;
    event.cumulative = 1; event.executed_value = 100;
    for (unsigned i = 0; i < 17; ++i)
        require(f.m.ring(callbacks).push_multi(event), "fill callback queue");
    f.post(1, 2); f.step();
    require(f.m.ring(callbacks).size() == 1 && f.sdk.calls == 2, "shared credit and progress");
    f.step();
    require(f.m.ring(callbacks).size() == 0 && f.m.header().spent.value.load() == 100 &&
            !f.m.header().fault.value.load(), "duplicate callback accounting");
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
    const std::vector<std::uint64_t> caches{
        0xf0000000, 0xf00000, 0xf000000, 0xf0000, 3, 12, 48, 192, 768, 3072, 12288, 49152};
    const ProbeTopology topology{0xff0000, 0xff000000, 0xffffffff, caches};
    const auto matched = select_probe_pools(topology, 0x600000, 0x9000000);
    require(matched.calibrated && matched.owner == 0x600000 && matched.driver == 0x9000000 &&
            matched.background == 0xf00fffff, "isolate both full L2 groups");
    const auto fallback = select_probe_pools(topology);
    require(!fallback.calibrated && fallback.owner == 0xff000000 && fallback.driver == 0xff0000 &&
            fallback.background == 65535, "no measurements use original pools");
    require(!select_probe_pools(topology, 0x400000, 0x9000000).owner &&
            !select_probe_pools(topology, 0x600000, 0x900000).owner &&
            !select_probe_pools(topology, 0x600000, 0x11000000).owner &&
            !select_probe_pools(topology, 3, 0x9000000).owner &&
            !select_probe_pools({6, 2, 7, {}}).owner, "reject single, shared and invalid masks");
    const std::vector<std::uint64_t> unordered{8, 16, 32, 64, 128, 1, 2, 4};
    require(efficient_half(unordered, 255, false) == 15 && efficient_half(unordered, 255, true) == 240,
            "independent physical core halves");
    require(!efficient_half(unordered, 127, false) && !efficient_half({1, 2}, 255, true) &&
            !efficient_half({1, 2, 4, 8, 16, 32, 64, 64}, 255, true), "reject restricted pool layouts");
#ifdef _WIN32
    SIZE_T low{}, high{}, low_after{}, high_after{};
    require(GetProcessWorkingSetSize(GetCurrentProcess(), &low, &high) != 0, "read working set");
    {
        // Two independent regions may close out of order. A restricted Windows
        // runner can decline the reservation, never pretend a region was pinned.
        constexpr SIZE_T size = 2u << 20;
        void* a = VirtualAlloc(nullptr, size, MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE);
        void* b = VirtualAlloc(nullptr, size, MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE);
        require(a && b, "allocate page test");
        bool first = detail::lock_region(a, size);
        bool second = detail::lock_region(b, size);
        if (first) detail::unlock_region(a, size);
        if (second) detail::unlock_region(b, size);
        VirtualFree(a, 0, MEM_RELEASE);
        VirtualFree(b, 0, MEM_RELEASE);
    }
    require(GetProcessWorkingSetSize(GetCurrentProcess(), &low_after, &high_after) &&
            low_after == low && high_after == high, "restore working set");
    auto before = GetThreadPriority(GetCurrentThread());
    if (GetPriorityClass(GetCurrentProcess()) == NORMAL_PRIORITY_CLASS) {
        {
            ScopedThreadPriority hot(false, false, true);
            require(GetThreadPriority(GetCurrentThread()) == THREAD_PRIORITY_TIME_CRITICAL, "hot priority");
        }
        require(GetThreadPriority(GetCurrentThread()) == before &&
                GetPriorityClass(GetCurrentProcess()) == NORMAL_PRIORITY_CLASS, "restore non-realtime priority");
    }
    GROUP_AFFINITY original{};
    require(GetThreadGroupAffinity(GetCurrentThread(), &original) != 0, "original placement");
    const auto mask = owner_pool_mask();
    {
        ScopedOwnerPool pool(mask != 0);
        OwnerPriority priority(false, true);
        GROUP_AFFINITY current{};
        require(GetThreadPriority(GetCurrentThread()) >= THREAD_PRIORITY_HIGHEST, "highest");
        require(GetThreadGroupAffinity(GetCurrentThread(), &current) &&
                current.Mask == (mask ? mask : original.Mask), "pool placement");
    }
    if (auto other = cpu_pool_mask(Placement::driver)) {
        require(mask && !(mask & other), "driver avoids all EMS logical processors");
        if ((original.Mask & other) == other) {
            ScopedOwnerPool driver(true, Placement::driver);
            GROUP_AFFINITY placement{};
            require(GetThreadGroupAffinity(GetCurrentThread(), &placement) && placement.Mask == other,
                    "driver placement");
        }
    }
    for (auto role : {Placement::efficient_owner, Placement::efficient_driver}) {
        auto selected = cpu_pool_mask(role);
        if (!selected || (original.Mask & selected) != selected) continue;
        ScopedOwnerPool scope(true, role);
        GROUP_AFFINITY actual{};
        require(GetThreadGroupAffinity(GetCurrentThread(), &actual) && actual.Mask == selected,
                "verify efficiency pool");
    }
    const auto probe = probe_pools();
    if (probe.owner && (original.Mask & probe.owner) == probe.owner) {
        ScopedOwnerPool scope(true, Placement::efficient_owner, true);
        GROUP_AFFINITY actual{};
        require(GetThreadGroupAffinity(GetCurrentThread(), &actual) && actual.Mask == probe.owner,
                "verify probe placement");
    }
    GROUP_AFFINITY restored{};
    require(GetThreadGroupAffinity(GetCurrentThread(), &restored) && restored.Mask == original.Mask &&
            restored.Group == original.Group, "restore placement");
    require(GetThreadPriority(GetCurrentThread()) == before, "restore highest");
    {
        OwnerPriority priority(true);
        auto current = GetThreadPriority(GetCurrentThread());
        require(current != THREAD_PRIORITY_ERROR_RETURN &&
                current >= THREAD_PRIORITY_ABOVE_NORMAL, "owner priority");
    }
    require(GetThreadPriority(GetCurrentThread()) == before, "restore priority");
#else
    require(!owner_pool_mask(), "no Windows pool");
    bool invalid_pool = false;
    try { ScopedOwnerPool pool(true); }
    catch (const std::invalid_argument&) { invalid_pool = true; }
    require(invalid_pool, "unsupported placement");
    OwnerPriority unchanged(false);
    bool rejected = false;
    try { OwnerPriority unsupported(true); }
    catch (const std::invalid_argument&) { rejected = true; }
    require(rejected, "unsupported platform");
#endif
    bool conflict = false;
    try { OwnerPriority both(true, true); }
    catch (const std::invalid_argument&) { conflict = true; }
    require(conflict, "reject ambiguous priority");
    order_directory();
    fairness(ScanPolicy::single);
    fairness(ScanPolicy::catch_up);
    for (auto action : {Arrival::report, Arrival::cancel, Arrival::fence, Arrival::stop, Arrival::delay, Arrival::lease})
        interrupt(action);
    credit();
    callback_during_send();
    callback_budget();
    open_loop_pressure();
    wakeups(ScanPolicy::single);
    wakeups(ScanPolicy::catch_up);
}
