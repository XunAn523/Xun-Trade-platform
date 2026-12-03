#include "xuntrade/dual_channel_v2/transport.hpp"
#include <atomic>
#include <cstdlib>
#include <stdexcept>
#include <thread>
#include <vector>
using namespace xuntrade::v2;
void check(bool b) { if (!b) throw std::runtime_error("v2 transport invariant failed"); }
int main(int argc, char** argv) {
    Settings c; c.capacity = 16; c.retained_capacity = 32; c.emergency = 2;
    if (argc == 2) {
        Mapping child(argv[1], false, c, false);
        std::uint64_t ticket;
        check(child.ring(callbacks).reserve_multi(ticket, 1));
        std::_Exit(23); // Die after reservation, before release publication.
    }
    auto name = "native_" + std::to_string(monotonic_ns());
    Mapping guardian(name, true, c, false), peer(name, false, c, false);
    check(guardian.address() != peer.address());
    auto a = guardian.ring(commands), b = peer.ring(commands);
    Event e{};
    for (unsigned wrap = 0; wrap < 100; ++wrap) {
        for (unsigned i = 0; i < 16; ++i) { e.command_seq = i + 16 * wrap; check(a.push(e)); }
        check(!a.push(e));
        for (unsigned i = 0; i < 16; ++i) { check(b.front()->command_seq == i + 16 * wrap); b.pop(); }
        check(!b.front());
    }
    auto m = guardian.ring(callbacks);
    auto spsc = guardian.ring(commands + 1);
    std::thread single([&] {
        Event value{};
        for (unsigned i = 0; i < 20000; ++i) {
            value.command_seq = i; value.quantity = i;
            while (!spsc.push(value)) std::this_thread::yield();
        }
    });
    for (unsigned i = 0; i < 20000;) {
        if (auto* value = spsc.front()) {
            check(value->command_seq == i && value->quantity == i);
            spsc.pop(); ++i;
        } else std::this_thread::yield();
    }
    single.join();
    std::uint64_t first;
    check(m.reserve_multi(first, 1)); // A preempted producer owns the FIFO head.
    check(m.push_multi(e)); check(!m.front_multi());
    m.publish_multi(first, e); check(m.front_multi()); m.pop_multi(); check(m.front_multi()); m.pop_multi();
    constexpr unsigned count = 10000;
    std::vector<std::thread> threads;
    for (unsigned p = 0; p < 4; ++p) threads.emplace_back([&, p] {
        // Same virtual address in thread stress so TSan observes both sides.
        auto r = guardian.ring(callbacks); Event value{}; value.producer = p;
        for (unsigned i = 0; i < count; ++i) {
            value.command_seq = i;
            // Test harness retries rejected publication; production latches callback gap.
            while (!r.push_multi(value)) std::this_thread::yield();
        }
    });
    std::array<unsigned, 4> seen{};
    for (unsigned i = 0; i < 4 * count;) {
        if (auto* v = m.front_multi()) { check(v->command_seq == seen[v->producer]++); m.pop_multi(); ++i; }
        else std::this_thread::yield();
    }
    for (auto& t : threads) t.join();
    guardian.claim(0, 12);
    bool rejected = false;
    try { peer.claim(0, 13); } catch (const std::exception&) { rejected = true; }
    check(rejected); peer.unclaim(0, 13);
    check(guardian.header().owners[0].value.load() == 12);
    guardian.unclaim(0, 12);
    check(Atomic::is_always_lock_free);
    const auto command = std::string("\"") + argv[0] + "\" " + name;
    check(std::system(command.c_str()) != 0);
    check(m.size() == 1); check(m.push_multi(e));
    check(!m.front_multi()); // Never skip a crashed producer's unknown FIFO head.
}
