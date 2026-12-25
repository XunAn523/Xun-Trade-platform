#include "xuntrade/dual_channel_v2/owner.hpp"
#include <atomic>
#include <cstdlib>
#include <new>
#include <stdexcept>
#include <thread>
using namespace xuntrade::v2;
namespace { std::atomic<unsigned> allocations{}; bool measure = false; }
void* operator new(std::size_t size) {
    if (measure) ++allocations;
    if (auto* p = std::malloc(size ? size : 1)) return p;
    throw std::bad_alloc();
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void* operator new[](std::size_t n) { return ::operator new(n); }
void operator delete[](void* p) noexcept { ::operator delete(p); }
void operator delete[](void* p, std::size_t) noexcept { ::operator delete(p); }
void check(bool b) { if (!b) throw std::runtime_error("native EMS invariant"); }
struct SlowSdk : Sdk {
    SdkResult send(const Event&) noexcept override {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        SdkResult result; result.kind = Kind::sdk_accepted; result.native_id[0] = 'S'; return result;
    }
    SdkResult cancel(const Event& e, const std::array<char, 64>&) noexcept override { return send(e); }
};
int main() {
    Settings c; c.max_orders = 256; c.retained_capacity = 1024; c.trace_capacity = 1024;
    Mapping m("owner_" + std::to_string(monotonic_ns()), true, c, false);
    OfflineSdk sdk; Owner owner(m, sdk, 123);
    Event grant{}; grant.kind = Kind::grant; grant.account = grant.generation = grant.epoch = 1;
    grant.grant_id = grant.grant_seq = 1; grant.quota = 1000000; grant.lease_ns = monotonic_ns() + 60000000000ULL;
    check(m.ring(controls).push(grant)); owner.step(monotonic_ns());
    Event order = grant; order.kind = Kind::new_order; order.price = 10; order.quantity = 1;
    order.producer = 1; order.side = 1; order.symbol[0] = 'X'; order.deadline_ns = grant.lease_ns;
    measure = true;
    for (unsigned i = 1; i <= 100; ++i) {
        order.command_seq = i; check(m.ring(commands).push(order)); owner.step(monotonic_ns());
        check(m.ring(replies).front()->kind == Kind::sdk_accepted); m.ring(replies).pop();
        while (m.ring(facts).front()) m.ring(facts).pop();
    }
    order.command_seq = 1;
    Event callback = order; callback.kind = Kind::callback; callback.native_id = sdk.send(order).native_id;
    callback.reason.fill('R');
    callback.sdk_seq = 1; callback.cumulative = 1; callback.executed_value = 10; callback.status = 3;
    check(m.ring(callbacks).push_multi(callback)); owner.step(monotonic_ns());
    check(m.ring(callbacks).push_multi(callback)); owner.step(monotonic_ns());
    check(m.ring(replies).front()->kind == Kind::callback); m.ring(replies).pop();
    check(m.ring(commands).push(order)); owner.step(monotonic_ns());
    check(m.ring(replies).front()->kind == Kind::sdk_accepted); m.ring(replies).pop();
    Event cancel = order; cancel.kind = Kind::cancel; cancel.command_seq = 101;
    cancel.reference_producer = 1; cancel.reference_seq = 2;
    check(m.ring(cancels).push(cancel)); owner.step(monotonic_ns());
    measure = false;
    check(allocations == 0); check(m.header().sdk_calls.value.load() == 101);
    check(m.header().durable.value.load() == 0); // No writer/capture exists.
    check(m.header().held.value.load() == 990); check(m.header().spent.value.load() == 10);
    check(m.header().published.value.load() == 204);
    // A full reply lane must leave the command queued. A future floor still rejects it.
    check(m.ring(replies).front() != nullptr); m.ring(replies).pop();
    check(!owner.step(0));
    auto out = m.ring(replies);
    for (unsigned i = 0; i < c.capacity; ++i) check(out.push(order));
    order.command_seq = 102;
    check(m.ring(commands).push(order));
    check(!owner.step(0) && m.ring(commands).size() == 1);
    while (out.front()) out.pop();
    check(owner.step(grant.lease_ns));
    check(out.front() && out.front()->kind == Kind::refused);
    check(std::string(out.front()->reason.data()) == "DEADLINE_EXPIRED"); out.pop();
    check(m.header().sdk_calls.value.load() == 101);
    check(m.ring(commands).push(order) && owner.step(0));
    check(out.front() && std::string(out.front()->reason.data()) == "HISTORY_UNKNOWN"); out.pop();
    check(!m.header().fault.value.load());
    callback.reason.back() = '!';
    check(m.ring(callbacks).push_multi(callback) && owner.step(0));
    check(m.header().fault.value.load() == integrity && !out.front());
    check(m.header().spent.value.load() == 10 && m.header().published.value.load() == 204);
    order.command_seq = 1;

    // Occupied slots must remain replayable even when no insertion slot exists.
    Settings small = c; small.max_orders = 8;
    Mapping full("full_" + std::to_string(monotonic_ns()), true, small, false);
    Owner full_owner(full, sdk, 456);
    check(full.ring(controls).push(grant) && full_owner.step(0));
    auto submit = [&](Event event) {
        check(full.ring(commands).push(event) && full_owner.step(0));
        auto replies_out = full.ring(replies);
        check(replies_out.front() != nullptr);
        Event reply = *replies_out.front(); replies_out.pop();
        return reply;
    };
    Event request = order;
    for (unsigned i = 1; i <= small.max_orders; ++i) {
        request.command_seq = i;
        check(submit(request).kind == Kind::sdk_accepted);
    }
    ++request.command_seq;
    check(std::string(submit(request).reason.data()) == "IDENTITY_CAPACITY");
    check(std::string(submit(request).reason.data()) == "HISTORY_UNKNOWN");
    ++request.command_seq; request.deadline_ns = 1;
    check(std::string(submit(request).reason.data()) == "DEADLINE_EXPIRED");
    check(submit(order).kind == Kind::sdk_accepted);
    request = order; ++request.price;
    check(std::string(submit(request).reason.data()) == "ID_CONFLICT");
    check(full.header().fault.value.load() == integrity && full.header().sdk_calls.value.load() == 8);
    // The live loop must not accept an expired grant when no time was injected.
    Mapping expired("expired_" + std::to_string(monotonic_ns()), true, c, false);
    Owner expired_owner(expired, sdk, 321);
    auto stale = grant; stale.lease_ns = 1;
    check(expired.ring(controls).push(stale) && expired_owner.step(0));
    check(expired.header().fault.value.load() == integrity && !expired.header().published.value.load());
    Mapping slow_map("slow_" + std::to_string(monotonic_ns()), true, c, false);
    SlowSdk slow_sdk; Owner slow_owner(slow_map, slow_sdk, 456);
    check(slow_map.ring(controls).push(grant));
    check(slow_map.ring(commands).push(order));
    order.producer = 2; order.deadline_ns = monotonic_ns() + 1000000;
    check(slow_map.ring(commands + 1).push(order));
    slow_owner.step(0);
    check(slow_map.header().sdk_calls.value.load() == 1);
    check(slow_map.ring(replies + 1).front()->kind == Kind::refused);
}
