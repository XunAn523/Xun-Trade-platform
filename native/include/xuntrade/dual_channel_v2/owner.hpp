#pragma once
#include "transport.hpp"
#include <span>

namespace xuntrade::v2 {
struct SdkResult {
    Kind kind{Kind::unknown};
    std::array<char, 64> native_id{};
    std::int64_t vendor_code{};
    std::array<char, 96> reason{};
};
// Implemented by a native adapter in D05. All methods must be noexcept; no Python API.
class Sdk {
public:
    virtual ~Sdk() = default;
    virtual SdkResult send(const Event& command) noexcept = 0;
    virtual SdkResult cancel(const Event& command, const std::array<char, 64>& native_id) noexcept = 0;
};
// Explicit offline fixture, never selected as a production broker adapter.
class OfflineSdk final : public Sdk {
    Kind outcome_;
public:
    explicit OfflineSdk(Kind outcome = Kind::sdk_accepted) : outcome_(outcome) {}
    SdkResult send(const Event&) noexcept override;
    SdkResult cancel(const Event&, const std::array<char, 64>& id) noexcept override { return {outcome_, id}; }
};
struct Record {
    Event command{}, reply{};
    std::int64_t remaining{}, cumulative{}, executed_value{}, fees{};
    std::uint32_t terminal_status{};
    bool terminal{};
};
enum class ScanPolicy { single, catch_up };
struct HeadSample {
    std::uint64_t observed{}, depth{}, producer{};
    std::uint64_t previous_poll{}, handlers{};
    unsigned previous_cpu{}, cpu{};
    // Windows diagnostic interval, shared by successive observations. Not a per-order CPU duration.
    std::uint64_t cycle_start_ns{}, cycle_end_ns{}, thread_cycles{};
};
class Owner {
    Mapping& m_;
    Header& h_;
    Sdk& sdk_;
    // Only the Owner writes this directory. Never move or recycle a live record.
    struct Entry {
        std::uint32_t id{}, tag{};
    };
    struct Lookup {
        Record* match{};
        Entry* vacancy{};
        std::uint32_t tag{};
    };
    std::unique_ptr<Entry[]> index_;
    std::unique_ptr<Record[]> table_;
    std::uint32_t used_{};
    // A hint for near-term SDK reports. Entries never own or recycle records.
    static constexpr std::size_t recent_slots = 64;
    std::array<std::array<Record*, recent_slots>, producers> recent_{};
    std::uint64_t token_, grant_seq_{}, grant_id_{}, lease_{}, quota_{}, held_{}, spent_{};
    std::array<std::uint64_t, producers> high_seq_{};
    std::array<std::uint64_t, 8> callback_seq_{};
    std::array<Event, 8> callback_last_{};
    bool killed_{}, table_locked_{}, index_locked_{};
    void unlock_tables() noexcept;
    Lookup find(std::uint64_t producer, std::uint64_t seq) noexcept;
    bool matches(const Event&) const noexcept;
    void publish(Event&) noexcept;
    void refuse(Event, unsigned lane, const char*) noexcept;
    bool command(unsigned lane, bool cancel, std::uint64_t now, Ring input, const Event& front) noexcept;
    bool control(std::uint64_t now, Ring q, const Event& front) noexcept;
    bool callback(Ring q, const Event& front) noexcept;
    bool priority_pending() noexcept;
    bool congested(std::uint64_t now) noexcept;
    struct PollState;
    template<bool observe, bool catch_up>
    bool scan(std::uint64_t now, PollState*) noexcept;
    template<bool observe>
    void loop(ScanPolicy, std::span<HeadSample>) noexcept;
public:
    Owner(Mapping&, Sdk&, std::uint64_t token);
    ~Owner();
    // Zero selects a live clock, sampled only when necessary. Nonzero supplies a test time floor.
    bool step(std::uint64_t now, ScanPolicy policy = ScanPolicy::single) noexcept;
    void run(ScanPolicy policy = ScanPolicy::single) noexcept;
    // Offline driver uses globally distinct, one-based command sequence numbers.
    void run_observed(std::span<HeadSample>, ScanPolicy policy = ScanPolicy::single) noexcept;
};
}
