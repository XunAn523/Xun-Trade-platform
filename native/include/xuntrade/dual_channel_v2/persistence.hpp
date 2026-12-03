#pragma once
#include "transport.hpp"
#include <filesystem>
#include <vector>

namespace xuntrade::v2 {
class Capture {
    Mapping& m_;
    std::uint64_t token_;
public:
    Capture(Mapping&, std::uint64_t token);
    ~Capture();
    // stop_after is for deterministic handoff fault tests; normal workers pass zero.
    bool step(unsigned stop_after = 0) noexcept;
    void run() noexcept;
};
struct WalSettings {
    std::uint32_t batch_bytes{1048576}, segment_frames{8192}, max_segments{64};
    std::uint64_t batch_ns{1000000};
};
class ColdFile;
class Wal {
    Mapping& m_;
    std::filesystem::path root_;
    WalSettings c_;
    bool diagnose_{};
    std::uint64_t token_, commit_counter_{}, first_pending_{}, open_segment_{UINT64_MAX};
    std::unique_ptr<ColdFile> lease_, marker_, data_;
    std::vector<Frame> batch_;
    std::filesystem::path segment_path(std::uint64_t index) const;
    Frame marker(std::uint64_t seq, std::uint64_t timestamp) const noexcept;
    void prepare();
public:
    Wal(Mapping&, std::filesystem::path, WalSettings, std::uint64_t token, bool diagnose = false);
    ~Wal();
    // Faults: 1 before write, 2 before data flush, 3 before marker flush, 4 after flush before RAM ack.
    bool step(bool force = false, unsigned fault = 0);
    void run();
};
}
