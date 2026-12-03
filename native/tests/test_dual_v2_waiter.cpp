#include "xuntrade/dual_channel_v2/waiter.hpp"
#include <stdexcept>
using namespace xuntrade::v2;
void check(bool value) { if (!value) throw std::runtime_error("OMS wait invariant"); }
int main() {
    Settings c; c.capacity = 16; c.retained_capacity = 32; c.emergency = 2;
    Mapping m("wait_" + std::to_string(monotonic_ns()), true, c, false);
    bool rejected = false;
    try { OmsWaiter invalid(m, 3); } catch (const std::invalid_argument&) { rejected = true; }
    check(rejected);
    m.claim(3, 3);
    OmsWaiter waiter(m, 3);
    check(m.header().oms_wait_mode.value.load() != 0);
    check(!waiter.wait());
    Event event{}; event.event_seq = 1;
    check(m.ring(live).push(event));
    check(waiter.wait());
    m.ring(live).pop();
    m.header().durable.value.store(1, release);
    check(waiter.wait());
    m.header().oms_applied.value.store(1, release);
    m.header().pause.value.store(8, release);
    check(!waiter.wait());
    m.header().pause.value.store(0, release);
    m.header().stop.value.store(8, release);
    check(!waiter.wait());
}
