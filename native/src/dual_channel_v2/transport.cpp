#include "xuntrade/dual_channel_v2/transport.hpp"
#include <chrono>
#include <ctime>
#include <new>
#include <stdexcept>
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#include <algorithm>
#include <mutex>
#else
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace xuntrade::v2 {
namespace detail {
#ifdef _WIN32
namespace {
// Changing a working-set budget is process-wide. Serialize setup only and
// release the original budget after the last region, even for non-LIFO closes.
struct PageBudget {
    std::mutex setup;
    SIZE_T minimum{}, maximum{}, bytes{};
    bool expanded{};
};
PageBudget& budget() {
    static PageBudget instance;
    return instance;
}
constexpr SIZE_T margin = 1u << 20;
}
#endif
bool lock_region(void* p, std::size_t n) {
#ifdef _WIN32
    auto& b = budget();
    std::lock_guard guard(b.setup);
    auto process = GetCurrentProcess();
    SIZE_T low{}, high{};
    if (!GetProcessWorkingSetSize(process, &low, &high)) return false;
    if (!b.bytes) { b.minimum = low; b.maximum = high; }
    // Keep room for two partial pages and the process's existing locked regions.
    const SIZE_T reserve = n + margin;
    if (reserve < n || reserve > SIZE_MAX - b.bytes) return false;
    if (!VirtualLock(p, n)) {
        if (GetLastError() != ERROR_WORKING_SET_QUOTA || low > SIZE_MAX - reserve ||
            high > SIZE_MAX - reserve) return false;
        if (!SetProcessWorkingSetSize(process, low + reserve, high + reserve)) return false;
        if (!VirtualLock(p, n)) {
            SetProcessWorkingSetSize(process, low, high);
            return false;
        }
        b.expanded = true;
    }
    b.bytes += reserve;
    return true;
#else
    return mlock(p, n) == 0;
#endif
}
void unlock_region(void* p, std::size_t n) noexcept {
#ifdef _WIN32
    auto& b = budget();
    std::lock_guard guard(b.setup);
    VirtualUnlock(p, n);
    b.bytes -= n + margin;
    if (!b.bytes && b.expanded) {
        SetProcessWorkingSetSize(GetCurrentProcess(), b.minimum, b.maximum);
        b.expanded = false;
    }
#else
    munlock(p, n);
#endif
}
}
constexpr std::uint64_t magic = 0x5854444352414d32ULL;
bool power2(std::uint32_t n) { return n >= 8 && n <= 1048576 && !(n & (n - 1)); }
std::size_t layout_bytes(const Settings& c) {
    if (!c.account || !c.generation || !c.epoch || !power2(c.capacity) ||
        !power2(c.retained_capacity) || !power2(c.max_orders) || c.emergency < 2 ||
        c.emergency >= c.capacity / 2 || !c.low || c.low >= c.high || c.high >= 100 || !c.max_age_ns ||
        (c.trace_capacity && !power2(c.trace_capacity)))
        throw std::invalid_argument("invalid shared RAM settings");
    return sizeof(Header) + (std::size_t(c.capacity) * (ring_count - 1) + c.retained_capacity) * sizeof(Slot)
        + std::size_t(c.trace_capacity) * 4 * sizeof(TraceEntry);
}
std::uint64_t monotonic_ns() noexcept {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}
std::uint64_t thread_cpu_ns() noexcept {
#ifdef _WIN32
    FILETIME created{}, exited{}, kernel{}, user{};
    if (!GetThreadTimes(GetCurrentThread(), &created, &exited, &kernel, &user)) return UINT64_MAX;
    auto ticks = [](FILETIME t) { return (std::uint64_t(t.dwHighDateTime) << 32) | t.dwLowDateTime; };
    return (ticks(kernel) + ticks(user)) * 100;
#else
    timespec t{};
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t)) return UINT64_MAX;
    return std::uint64_t(t.tv_sec) * 1000000000ULL + std::uint64_t(t.tv_nsec);
#endif
}
std::uint64_t Ring::size() const noexcept {
    // Single endpoint owns either head or tail; external monitoring is approximate.
    auto tail = h_->tail.value.load(acquire);
    auto head = h_->head.value.load(acquire);
    return head - tail;
}
template<bool observe>
bool Ring::push_impl(const Event& e, PublishSample* sample) noexcept {
    auto head = h_->head.value.load(relaxed);
    auto ahead = head - h_->tail.value.load(acquire);
    if (ahead >= h_->capacity) return false;
    slots_[head & (h_->capacity - 1)].event = e;
    std::uint64_t start{};
    if constexpr (observe) start = monotonic_ns();
    h_->head.value.store(head + 1, release);
    if constexpr (observe) *sample = {start, monotonic_ns(), ahead};
    return true;
}
bool Ring::push(const Event& e) noexcept { return push_impl<false>(e, nullptr); }
bool Ring::push_observed(const Event& e, PublishSample& sample) noexcept {
    return push_impl<true>(e, &sample);
}
void Ring::pop() noexcept { h_->tail.value.store(h_->tail.value.load(relaxed) + 1, release); }
const Event* Ring::last() const noexcept {
    auto head = h_->head.value.load(acquire);
    if (head == h_->tail.value.load(acquire)) return nullptr;
    return &slots_[(head - 1) & (h_->capacity - 1)].event;
}
const Event* Ring::at(std::uint64_t offset) const noexcept {
    auto tail = h_->tail.value.load(relaxed);
    if (offset >= h_->head.value.load(acquire) - tail) return nullptr;
    return &slots_[(tail + offset) & (h_->capacity - 1)].event;
}
bool Ring::reserve_multi(std::uint64_t& ticket, unsigned attempts) noexcept {
    auto head = h_->head.value.load(relaxed);
    for (unsigned n = 0; n < attempts; ++n) {
        auto& s = slots_[head & (h_->capacity - 1)];
        if (s.sequence.value.load(acquire) != head) return false;
        if (h_->head.value.compare_exchange_weak(head, head + 1, relaxed, relaxed)) {
            ticket = head; return true;
        }
    }
    return false;
}
void Ring::publish_multi(std::uint64_t ticket, const Event& e) noexcept {
    auto& s = slots_[ticket & (h_->capacity - 1)];
    s.event = e; s.sequence.value.store(ticket + 1, release);
}
bool Ring::push_multi(const Event& e, unsigned attempts) noexcept {
    std::uint64_t ticket;
    if (!reserve_multi(ticket, attempts)) return false;
    publish_multi(ticket, e); return true;
}
void Ring::pop_multi() noexcept {
    auto tail = h_->tail.value.load(relaxed);
    slots_[tail & (h_->capacity - 1)].sequence.value.store(tail + h_->capacity, release);
    h_->tail.value.store(tail + 1, release);
}
Mapping::Mapping(const std::string& name, bool create, const Settings& c, bool lock_pages)
    : bytes_(layout_bytes(c)), creator_(create), name_(name) {
    if (name.empty() || name.size() > 100 || name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != std::string::npos)
        throw std::invalid_argument("invalid shared RAM name");
    try {
#ifdef _WIN32
        auto full = "Local\\XunTradeV2_" + name;
        if (create) {
            handle_ = CreateFileMappingA(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE,
                static_cast<DWORD>(bytes_ >> 32), static_cast<DWORD>(bytes_), full.c_str());
            if (handle_ && GetLastError() == ERROR_ALREADY_EXISTS) {
                CloseHandle(handle_); handle_ = nullptr;
                throw std::runtime_error("shared RAM already exists");
            }
        } else handle_ = OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, full.c_str());
        if (!handle_) throw std::runtime_error("shared RAM open failed");
        base_ = MapViewOfFile(handle_, FILE_MAP_ALL_ACCESS, 0, 0, bytes_);
#else
        name_ = "/XunTradeV2_" + name;
        fd_ = shm_open(name_.c_str(), O_RDWR | (create ? O_CREAT | O_EXCL : 0), 0600);
        if (fd_ < 0) { creator_ = false; throw std::runtime_error("shared RAM open failed"); }
        if (create && ftruncate(fd_, static_cast<off_t>(bytes_))) throw std::runtime_error("shared RAM resize failed");
        struct stat st{};
        if (fstat(fd_, &st) || st.st_size != static_cast<off_t>(bytes_)) throw std::runtime_error("shared RAM size mismatch");
        base_ = mmap(nullptr, bytes_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (base_ == MAP_FAILED) base_ = nullptr;
#endif
        if (!base_) throw std::runtime_error("shared RAM mapping failed");
        if (create) {
            // Creator pre-faults every byte before publishing initialized.
            std::memset(base_, 0, bytes_);
            auto* h = new(base_) Header{};
            h->magic = magic; h->abi = 5; h->bytes = bytes_; h->settings = c;
            std::size_t offset = sizeof(Header);
            for (unsigned id = 0; id < ring_count; ++id) {
                auto& r = h->rings[id]; r.slots_offset = offset;
                r.capacity = id == retained ? c.retained_capacity : c.capacity;
                for (std::uint64_t n = 0; n < r.capacity; ++n) {
                    auto* s = new(static_cast<std::byte*>(base_) + offset) Slot{};
                    s->sequence.value.store(n, relaxed); offset += sizeof(Slot);
                }
            }
            for (auto& trace : h->traces) {
                trace.offset = offset; trace.capacity = c.trace_capacity;
                for (unsigned n = 0; n < c.trace_capacity; ++n) {
                    new(static_cast<std::byte*>(base_) + offset) TraceEntry{};
                    offset += sizeof(TraceEntry);
                }
            }
        } else {
            auto& h = header();
            if (h.initialized.value.load(acquire) != 1 || h.magic != magic || h.abi != 5 ||
                h.bytes != bytes_ || h.settings.account != c.account || h.settings.generation != c.generation ||
                h.settings.epoch != c.epoch || h.settings.capacity != c.capacity ||
                h.settings.retained_capacity != c.retained_capacity || h.settings.max_orders != c.max_orders ||
                h.settings.emergency != c.emergency || h.settings.high != c.high || h.settings.low != c.low ||
                h.settings.max_age_ns != c.max_age_ns || h.settings.trace_capacity != c.trace_capacity)
                throw std::runtime_error("shared RAM ABI/config mismatch");
        }
        if (lock_pages) {
            locked_ = detail::lock_region(base_, bytes_);
            if (!locked_) throw std::runtime_error("strict RAM locking failed; READY forbidden");
        }
        if (create) header().initialized.value.store(1, release);
    } catch (...) {
#ifdef _WIN32
        if (base_) UnmapViewOfFile(base_);
        if (handle_) CloseHandle(handle_);
#else
        if (base_) munmap(base_, bytes_);
        if (fd_ >= 0) close(fd_);
        if (creator_) shm_unlink(name_.c_str());
#endif
        throw;
    }
}
Mapping::~Mapping() {
    if (locked_) detail::unlock_region(base_, bytes_);
#ifdef _WIN32
    if (base_) UnmapViewOfFile(base_);
    if (handle_) CloseHandle(handle_);
#else
    if (base_) munmap(base_, bytes_);
    if (fd_ >= 0) close(fd_);
    if (creator_) shm_unlink(name_.c_str());
#endif
}
void Mapping::claim(unsigned role, std::uint64_t token) {
    if (role >= 24 || !token) throw std::invalid_argument("invalid owner token");
    std::uint64_t expected = 0;
    if (!header().owners[role].value.compare_exchange_strong(expected, token, boost::memory_order_acq_rel))
        throw std::runtime_error("role already owned; crashed owner requires offline recovery");
}
void Mapping::unclaim(unsigned role, std::uint64_t token) noexcept {
    if (role < 24) header().owners[role].value.compare_exchange_strong(token, 0, boost::memory_order_acq_rel);
}
}
