#include "xuntrade/dual_channel_v2/persistence.hpp"
#include <stdexcept>
using namespace xuntrade::v2;
void check(bool b) { if (!b) throw std::runtime_error("persistence invariant"); }
int main() {
    auto base = std::filesystem::temp_directory_path() / ("xuntrade_v2_" + std::to_string(monotonic_ns()));
    Settings c; c.capacity = 16; c.retained_capacity = 32; c.emergency = 2; c.trace_capacity = 32;
    for (unsigned fault = 0; fault <= 4; ++fault) {
        auto path = base / std::to_string(fault);
        Mapping m("wal_" + std::to_string(monotonic_ns()), true, c, false);
        Event e{}; e.kind = Kind::intent; e.account = e.generation = e.epoch = 1;
        e.event_seq = 1; e.timestamp_ns = monotonic_ns();
        check(m.ring(facts).push(e)); m.header().published.value.store(1, release);
        Wal wal(m, path, WalSettings{1024, 2, 2, 1000000}, 2, true);
        {
            Capture capture(m, 3);
            check(!capture.step(1)); check(!wal.step(true));
            check(m.ring(facts).size() == 1 && m.ring(retained).size() == 1);
        }
        Capture capture(m, 4); check(capture.step());
        check(m.ring(facts).size() == 0 && m.ring(retained).size() == 1);
        bool failed = false;
        try { check(wal.step(true, fault)); } catch (const std::exception&) { failed = true; }
        check(failed == (fault != 0));
        check(m.header().durable.value.load() == (fault ? 0u : 1u));
        check(m.ring(retained).size() == (fault ? 1u : 0u));
        if (!fault) {
            check(m.header().traces[2].written.value.load() == 11);
            auto trace = m.trace(2);
            for (unsigned n = 0; n < 5; ++n) {
                const auto& row = trace.at(n * 2);
                check(row.stage == wal_encode + n && row.key == 1 && row.correlation == 1);
                check(row.timestamp >= row.value && row.value > 0);
                check(trace.at(n * 2 + 1).stage == row.stage + 5);
                check(trace.at(n * 2 + 1).timestamp == row.timestamp);
            }
            check(trace.at(10).stage == durable_batch);
        }
    }
    // Only this test's freshly-created unique temporary directory is removed.
    std::filesystem::remove_all(base);
}
