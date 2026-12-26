#pragma once
#include "transport.hpp"
#include <span>
#include <vector>

namespace xuntrade::v2 {
enum class BenchDrain { full, hot_only };
struct BenchSample {
    std::uint64_t sequence{}, producer{}, scheduled{}, attempt{}, reply{}, callback_enter{}, callback_seen{};
    std::uint64_t reply_kind{}, callback_pushed{};
    bool pushed{};
    std::array<char, 96> reason{};
};
struct BenchResult {
    std::vector<BenchSample> samples;
    std::uint64_t begin{}, hot_end{}, end{}, callback_sequence{}, errors{}, clock_step{};
    std::uint64_t process_faults{UINT64_MAX}; // Windows process counter, hot window only.
    bool settled{};
};
// Offline fixture only. One native thread drives up to four SPSC lanes and one callback source.
// Samples are preallocated; the hot loop has no Python API, file I/O, allocations or sleeps.
BenchResult benchmark(Mapping&, std::uint64_t token, unsigned count, unsigned rate,
                      std::uint64_t first_sequence, std::uint64_t callback_sequence,
                      unsigned lanes, std::uint64_t deadline_ns, std::uint64_t drain_ns,
                      BenchDrain drain = BenchDrain::full, std::span<PublishSample> probes = {},
                      bool driver_above_normal = false, bool driver_pool = false, bool driver_highest = false,
                      bool efficiency_pools = false, bool priority_15 = false,
                      std::uint64_t owner_mask = 0, std::uint64_t driver_mask = 0);
}
