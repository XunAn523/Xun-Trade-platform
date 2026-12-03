#include "xuntrade/dual_channel_v2/transport.hpp"
#include <stdexcept>
using namespace xuntrade::v2;
void check(bool b) { if (!b) throw std::runtime_error("trace invariant failed"); }
int main() {
    Settings c; c.capacity = 16; c.retained_capacity = 32; c.emergency = 2;
    Mapping disabled("trace_off_" + std::to_string(monotonic_ns()), true, c, false);
    auto off = disabled.trace(0);
    check(!off.enabled() && off.clock() == 0);
    off.append(sdk_enter, 1, 99);
    check(disabled.header().traces[0].written.value.load() == 0);
    c.trace_capacity = 8;
    auto name = "trace_on_" + std::to_string(monotonic_ns());
    Mapping first(name, true, c, false), second(name, false, c, false);
    auto writer = first.trace(0), reader = second.trace(0);
    for (unsigned n = 0; n < 12; ++n) writer.append(sdk_enter, n, n + 100, 7, 8, 2);
    check(first.header().traces[0].written.value.load() == 8);
    check(first.header().traces[0].dropped.value.load() == 4);
    check(first.header().traces[1].written.value.load() == 0);
    for (unsigned n = 0; n < 8; ++n) {
        const auto& row = reader.at(n);
        check(row.key == n && row.timestamp == n + 100 && row.stage == sdk_enter && row.producer == 2);
    }
    c.trace_capacity = 0;
    bool rejected = false;
    try { Mapping wrong(name, false, c, false); } catch (const std::runtime_error&) { rejected = true; }
    check(rejected);
}
