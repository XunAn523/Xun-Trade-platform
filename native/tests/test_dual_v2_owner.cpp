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
int main() {
    Settings c; c.max_orders = 256; c.retained_capacity = 1024;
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
    measure = false;
    check(allocations == 0); check(m.header().sdk_calls.value.load() == 100);
    check(m.header().durable.value.load() == 0); // No writer/capture exists.
    check(m.header().held.value.load() == 1000);
    check(m.header().published.value.load() == 201);
}
