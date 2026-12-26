#pragma once
#include "protocol.hpp"
#define BOOST_ATOMIC_NO_LIB
#include <boost/atomic/ipc_atomic.hpp>
#include <memory>
#include <stdexcept>
#include <string>

namespace xuntrade::v2 {
using Atomic = boost::ipc_atomic<std::uint64_t>;
static_assert(Atomic::is_always_lock_free && sizeof(void*) == 8,
              "v2 requires native lock-free IPC uint64 and a 64-bit process");
constexpr auto acquire = boost::memory_order_acquire;
constexpr auto release = boost::memory_order_release;
constexpr auto relaxed = boost::memory_order_relaxed;
struct alignas(64) Counter { Atomic value{0}; };
struct Settings {
    std::uint64_t account{1}, generation{1}, epoch{1};
    std::uint32_t capacity{256}, retained_capacity{4096}, max_orders{4096}, emergency{32};
    std::uint32_t high{70}, low{50};
    std::uint64_t max_age_ns{15000000000ULL};
    std::uint32_t trace_capacity{0}; // Zero disables instrumentation, including extra clock reads.
};
enum TraceStage : unsigned { sdk_enter = 1, sdk_exit, fact_publish, capture_commit, durable_batch, oms_apply,
    wal_encode, wal_write, wal_data_flush, wal_marker_write, wal_marker_flush,
    wal_cpu_encode, wal_cpu_write, wal_cpu_data_flush, wal_cpu_marker_write, wal_cpu_marker_flush };
struct TraceEntry {
    std::uint64_t timestamp{}, key{}, value{}, correlation{};
    std::uint32_t stage{}, producer{};
};
struct alignas(64) TraceHeader {
    Counter written, dropped;
    std::uint64_t offset{}, capacity{};
};
std::uint64_t monotonic_ns() noexcept;
std::uint64_t thread_cpu_ns() noexcept; // UINT64_MAX means unavailable; diagnostic cold workers only.
// One append-only lane per worker. Export only after all writers have joined.
class Trace {
    TraceHeader* h_;
    TraceEntry* entries_;
public:
    Trace(void* base, TraceHeader& h) noexcept : h_(&h), entries_(reinterpret_cast<TraceEntry*>(
        static_cast<std::byte*>(base) + h.offset)) {}
    bool enabled() const noexcept { return h_->capacity != 0; }
    std::uint64_t clock() const noexcept { return enabled() ? monotonic_ns() : 0; }
    void append(unsigned stage, std::uint64_t key, std::uint64_t timestamp,
                std::uint64_t value = 0, std::uint64_t correlation = 0, unsigned producer = 0) noexcept {
        if (!enabled()) return;
        auto n = h_->written.value.load(relaxed);
        if (n == h_->capacity) { h_->dropped.value.fetch_add(1, relaxed); return; }
        entries_[n] = {timestamp, key, value, correlation, stage, producer};
        h_->written.value.store(n + 1, release);
    }
    const TraceEntry& at(std::size_t n) const noexcept { return entries_[n]; }
};
constexpr unsigned producers = 4;
enum RingId : unsigned {
    commands = 0, cancels = 4, replies = 8, controls = 12, callbacks = 13,
    facts = 14, live = 15, retained = 16, ring_count = 17
};
enum Fault : std::uint64_t {
    integrity = 1, callback_gap = 2, wal_failure = 4, capacity_exhausted = 8
};
struct alignas(64) RingHeader {
    Counter head, tail;
    std::uint64_t slots_offset{}, capacity{};
};
struct alignas(64) Slot { Counter sequence; Event event; };
struct alignas(64) Header {
    std::uint64_t magic{}, abi{}, bytes{};
    Settings settings;
    Counter initialized, stop, pause, fault, published, captured, durable, oms_applied;
    Counter first_undurable_ns, durable_timestamp_ns, oms_gap, sdk_calls, held, spent, ready, locked, congested, reply_gap;
    Counter snapshot_applied, snapshot_written, snapshot_fault;
    Counter oms_wait_mode;
    Counter owners[24];
    RingHeader rings[ring_count];
    TraceHeader traces[4];
};
// Optional process-local SPSC probe. It never changes the shared-memory ABI.
struct PublishSample {
    std::uint64_t before_release{}, after_release{}, ahead{};
};
class Ring {
    RingHeader* h_;
    Slot* slots_;
    template<bool observe> bool push_impl(const Event&, PublishSample*) noexcept;
public:
    Ring(void* base, RingHeader& h) noexcept : h_(&h), slots_(reinterpret_cast<Slot*>(
        static_cast<std::byte*>(base) + h.slots_offset)) {}
    std::uint64_t size() const noexcept;
    std::uint64_t free() const noexcept { return h_->capacity - size(); }
    bool push(const Event&) noexcept;
    bool push_observed(const Event&, PublishSample&) noexcept;
    const Event* front(std::uint64_t* available = nullptr) const noexcept {
        auto tail = h_->tail.value.load(relaxed);
        auto head = h_->head.value.load(acquire);
        if (available) *available = head - tail;
        if (tail == head) return nullptr;
        return &slots_[tail & (h_->capacity - 1)].event;
    }
    void pop() noexcept;
    // MPSC: bounded attempts only before reservation; publication after claim cannot fail.
    bool push_multi(const Event&, unsigned attempts = 8) noexcept;
    bool reserve_multi(std::uint64_t& ticket, unsigned attempts) noexcept;
    void publish_multi(std::uint64_t ticket, const Event&) noexcept;
    const Event* front_multi() const noexcept {
        auto tail = h_->tail.value.load(relaxed);
        auto& s = slots_[tail & (h_->capacity - 1)];
        return s.sequence.value.load(acquire) == tail + 1 ? &s.event : nullptr;
    }
    void pop_multi() noexcept;
    const Event* last() const noexcept;
    const Event* at(std::uint64_t offset) const noexcept;
};
// Process-local page pinning is a setup/teardown operation only.
namespace detail {
bool lock_region(void*, std::size_t);
void unlock_region(void*, std::size_t) noexcept;
}
class Mapping {
    void* base_{};
    std::size_t bytes_{};
    bool locked_{}, creator_{};
    std::string name_;
#ifdef _WIN32
    void* handle_{};
#else
    int fd_{-1};
#endif
public:
    Mapping(const std::string& name, bool create, const Settings&, bool lock_pages);
    ~Mapping();
    Mapping(const Mapping&) = delete;
    Mapping& operator=(const Mapping&) = delete;
    Header& header() noexcept { return *static_cast<Header*>(base_); }
    Ring ring(unsigned id) {
        if (id >= ring_count) throw std::invalid_argument("invalid ring id");
        return Ring(base_, header().rings[id]);
    }
    Trace trace(unsigned lane) noexcept { return Trace(base_, header().traces[lane]); }
    bool locked() const noexcept { return locked_; }
    std::uintptr_t address() const noexcept { return reinterpret_cast<std::uintptr_t>(base_); }
    std::size_t bytes() const noexcept { return bytes_; }
    void claim(unsigned role, std::uint64_t token);
    void unclaim(unsigned role, std::uint64_t token) noexcept;
};
std::size_t layout_bytes(const Settings&);
std::uint64_t monotonic_ns() noexcept;
}
