#pragma once
#include "protocol.hpp"
#define BOOST_ATOMIC_NO_LIB
#include <boost/atomic/ipc_atomic.hpp>
#include <memory>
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
    Counter owners[24];
    RingHeader rings[ring_count];
};
class Ring {
    RingHeader* h_;
    Slot* slots_;
public:
    Ring(void* base, RingHeader& h) noexcept : h_(&h), slots_(reinterpret_cast<Slot*>(
        static_cast<std::byte*>(base) + h.slots_offset)) {}
    std::uint64_t size() const noexcept;
    std::uint64_t free() const noexcept { return h_->capacity - size(); }
    bool push(const Event&) noexcept;
    const Event* front() const noexcept;
    void pop() noexcept;
    // MPSC: bounded attempts only before reservation; publication after claim cannot fail.
    bool push_multi(const Event&, unsigned attempts = 8) noexcept;
    bool reserve_multi(std::uint64_t& ticket, unsigned attempts) noexcept;
    void publish_multi(std::uint64_t ticket, const Event&) noexcept;
    const Event* front_multi() const noexcept;
    void pop_multi() noexcept;
    const Event* last() const noexcept;
    const Event* at(std::uint64_t offset) const noexcept;
};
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
    Ring ring(unsigned id);
    bool locked() const noexcept { return locked_; }
    std::uintptr_t address() const noexcept { return reinterpret_cast<std::uintptr_t>(base_); }
    std::size_t bytes() const noexcept { return bytes_; }
    void claim(unsigned role, std::uint64_t token);
    void unclaim(unsigned role, std::uint64_t token) noexcept;
};
std::size_t layout_bytes(const Settings&);
std::uint64_t monotonic_ns() noexcept;
}
