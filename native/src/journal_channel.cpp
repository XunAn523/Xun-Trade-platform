#include "xuntrade/journal_channel.hpp"
#include "rigtorp/SPSCQueue.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <semaphore>
#include <stdexcept>
#include <vector>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

static_assert(__cplusplus == 202002L, "Journal channel requires ISO C++20");
static_assert(std::atomic<std::size_t>::is_always_lock_free);
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
static_assert(std::atomic<std::uint8_t>::is_always_lock_free);
static_assert(std::atomic<bool>::is_always_lock_free);

namespace xuntrade {
namespace {
std::uint64_t thread_token() {
    static std::atomic<std::uint64_t> next{1};
    thread_local const auto token = [] {
        auto value = next.load(std::memory_order_relaxed);
        do {
            if (value == std::numeric_limits<std::uint64_t>::max())
                throw std::runtime_error("thread token exhausted");
        } while (!next.compare_exchange_weak(value, value + 1, std::memory_order_relaxed));
        return value;
    }();
    return token;
}
int process_id() noexcept {
#ifdef _WIN32
    return _getpid();
#else
    return static_cast<int>(getpid());
#endif
}
JournalChannelConfig checked(JournalChannelConfig cfg) {
    constexpr std::uint64_t max_arena = 64 * 1024 * 1024;
    if (!cfg.inflight || cfg.inflight > 4096 || !cfg.slot_bytes || cfg.slot_bytes > 1048576 ||
        std::uint64_t(cfg.inflight) * cfg.slot_bytes > max_arena || !cfg.record_limit ||
        cfg.record_limit > 1048576 || !cfg.byte_limit || cfg.byte_limit > max_arena || !cfg.generation)
        throw std::invalid_argument("invalid journal channel limits/generation");
    return cfg;
}
void check_timeout(std::chrono::milliseconds timeout) {
    if (timeout.count() < 0 || timeout.count() > 60000)
        throw std::invalid_argument("channel wait must be in 0..60000 milliseconds");
}

// One outstanding wake token, even if polling consumers drain without waiting.
// Clear after acquiring and recheck the queue: publication during clearing is
// either visible on the recheck or generates the next token. No unbounded permits.
struct WakeLatch {
    std::binary_semaphore semaphore{0};
    std::atomic<bool> signaled{false};
    void notify() noexcept {
        if (!signaled.exchange(true, std::memory_order_acq_rel)) semaphore.release();
    }
    bool wait_until(std::chrono::steady_clock::time_point deadline) {
        if (!semaphore.try_acquire_until(deadline)) return false;
        // Acquire even a producer's true->true exchange: its preceding queue
        // publication must be visible to the consumer's next empty check.
        signaled.exchange(false, std::memory_order_acq_rel);
        return true;
    }
};
enum class Phase : std::uint8_t { free, preparing, queued, writing, completed };
struct Descriptor {
    std::uint64_t ticket, journal;
    std::uint32_t slot, records, bytes;
};
struct Completed {
    Descriptor request;
    JournalCompletion result;
};
static_assert(std::is_trivially_copyable_v<Descriptor> && std::is_trivially_copyable_v<Completed>);
}

struct JournalChannel::Impl {
    const JournalChannelConfig config;
    const std::uint64_t owner = thread_token();
    const int process = process_id();
    std::atomic<std::uint64_t> writer{0};
    std::atomic<bool> closing{false}, stopped{false};
    bool closed = false;
    rigtorp::SPSCQueue<Descriptor> requests;
    rigtorp::SPSCQueue<Completed> completions;
    std::vector<std::byte> payload;
    std::unique_ptr<std::atomic<std::uint8_t>[]> phases;
    std::vector<std::uint32_t> free_slots;
    std::optional<Descriptor> active; // Writer-only.
    std::uint64_t next_ticket = 1, used_bytes = 0, peak_bytes = 0;
    std::uint32_t used_records = 0, peak_records = 0, peak_inflight = 0;
    WakeLatch request_wake, completion_wake;

    explicit Impl(JournalChannelConfig cfg)
        : config(checked(cfg)), requests(config.inflight), completions(config.inflight),
          payload(std::size_t(config.inflight) * config.slot_bytes),
          phases(std::make_unique<std::atomic<std::uint8_t>[]>(config.inflight)) {
        if (requests.capacity() != config.inflight || completions.capacity() != config.inflight)
            throw std::runtime_error("unexpected SPSC usable capacity");
        free_slots.reserve(config.inflight);
        for (std::uint32_t i = 0; i < config.inflight; ++i) {
            free_slots.push_back(i);
            phase(i, Phase::free);
        }
    }
    void phase(std::uint32_t slot, Phase value) noexcept {
        phases[slot].store(static_cast<std::uint8_t>(value), std::memory_order_release);
    }
    void identity(std::uint64_t generation) const {
        if (process_id() != process) throw std::logic_error("journal channel cannot survive fork");
        if (generation != config.generation) throw std::invalid_argument("stale journal generation");
    }
    void check_owner(std::uint64_t generation, bool allow_closed = false) const {
        identity(generation);
        if (owner != thread_token()) throw std::logic_error("journal owner thread mismatch");
        if (closed && !allow_closed) throw std::logic_error("journal channel is closed");
    }
    void check_writer(std::uint64_t generation) const {
        identity(generation);
        if (writer.load(std::memory_order_acquire) != thread_token())
            throw std::logic_error("journal writer thread mismatch");
        if (stopped.load(std::memory_order_acquire)) throw std::logic_error("journal writer stopped");
    }
};

JournalChannel::JournalChannel(JournalChannelConfig cfg) : impl_(std::make_unique<Impl>(cfg)) {}
JournalChannel::~JournalChannel() = default;

std::uint64_t JournalChannel::next_ticket(std::uint64_t generation) const {
    impl_->check_owner(generation);
    return impl_->next_ticket;
}

std::optional<std::uint64_t> JournalChannel::try_submit(
    std::uint64_t generation, std::uint64_t journal, std::uint32_t records,
    std::span<const std::byte> bytes) {
    auto& p = *impl_;
    p.check_owner(generation);
    if (!journal || !records || bytes.empty()) throw std::invalid_argument("empty journal request");
    if (p.closing.load(std::memory_order_acquire) || p.free_slots.empty() ||
        records > p.config.record_limit - p.used_records || bytes.size() > p.config.slot_bytes ||
        bytes.size() > p.config.byte_limit - p.used_bytes) return std::nullopt;
    if (p.next_ticket == std::numeric_limits<std::uint64_t>::max())
        throw std::overflow_error("journal ticket exhausted");
    const auto slot = p.free_slots.back();
    p.phase(slot, Phase::preparing);
    std::memcpy(p.payload.data() + std::size_t(slot) * p.config.slot_bytes, bytes.data(), bytes.size());
    Descriptor request{p.next_ticket, journal, slot, records, static_cast<std::uint32_t>(bytes.size())};
    // From here publication cannot allocate or throw. Mark before release-push
    // so the producer never overwrites a later writer phase.
    p.phase(slot, Phase::queued);
    if (!p.requests.try_push(request)) {
        p.phase(slot, Phase::free);
        return std::nullopt;
    }
    p.free_slots.pop_back();
    p.used_records += records;
    p.used_bytes += bytes.size();
    p.peak_records = std::max(p.peak_records, p.used_records);
    p.peak_bytes = std::max(p.peak_bytes, p.used_bytes);
    p.peak_inflight = std::max(p.peak_inflight, p.config.inflight - static_cast<std::uint32_t>(p.free_slots.size()));
    ++p.next_ticket;
    p.request_wake.notify();
    return request.ticket;
}

void JournalChannel::bind_writer(std::uint64_t generation) {
    auto& p = *impl_;
    p.identity(generation);
    const auto token = thread_token();
    if (token == p.owner) throw std::logic_error("journal writer must be a separate thread");
    std::uint64_t expected = 0;
    if (!p.writer.compare_exchange_strong(expected, token, std::memory_order_acq_rel))
        throw std::logic_error("journal writer already bound");
    if (p.stopped.load(std::memory_order_acquire)) throw std::logic_error("journal writer stopped");
}

std::optional<JournalRequest> JournalChannel::try_receive(std::uint64_t generation) {
    auto& p = *impl_;
    p.check_writer(generation);
    if (p.active) throw std::logic_error("previous journal request is still writer-owned");
    Descriptor request{};
    if (!p.requests.try_pop(request)) return std::nullopt;
    p.active = request;
    p.phase(request.slot, Phase::writing);
    return JournalRequest{request.ticket, generation, request.journal, request.records,
        {p.payload.data() + std::size_t(request.slot) * p.config.slot_bytes, request.bytes}};
}

bool JournalChannel::complete(std::uint64_t generation, std::uint64_t ticket, JournalOutcome outcome,
                              std::uint64_t first_lsn, std::uint64_t last_lsn) {
    auto& p = *impl_;
    p.check_writer(generation);
    if (!p.active || p.active->ticket != ticket) throw std::logic_error("journal completion ticket mismatch");
    if (outcome == JournalOutcome::durable) {
        if (!first_lsn || last_lsn < first_lsn || last_lsn - first_lsn != p.active->records - 1)
            throw std::invalid_argument("invalid durable LSN range");
    } else if ((outcome != JournalOutcome::unknown && outcome != JournalOutcome::not_written) || first_lsn || last_lsn) {
        throw std::invalid_argument("invalid failed journal completion");
    }
    const auto request = *p.active;
    Completed completion{request, {ticket, generation, request.journal, first_lsn, last_lsn, outcome}};
    p.phase(request.slot, Phase::completed);
    if (!p.completions.try_push(completion)) {
        p.phase(request.slot, Phase::writing);
        return false;
    }
    // Do not touch the slot after publication: the owner can already reclaim it.
    p.active.reset();
    p.completion_wake.notify();
    return true;
}

std::optional<JournalCompletion> JournalChannel::peek_completion(std::uint64_t generation) {
    auto& p = *impl_;
    p.check_owner(generation);
    const auto* completion = p.completions.front();
    if (!completion) return std::nullopt;
    return completion->result;
}

void JournalChannel::acknowledge(std::uint64_t generation, std::uint64_t ticket) {
    auto& p = *impl_;
    p.check_owner(generation);
    const auto* completion = p.completions.front();
    if (!completion || completion->result.ticket != ticket)
        throw std::logic_error("journal acknowledgement ticket mismatch");
    const auto request = completion->request;
    // Reserve was retained through peek and business handling; only ack recycles.
    p.completions.pop();
    p.used_records -= request.records;
    p.used_bytes -= request.bytes;
    p.phase(request.slot, Phase::free);
    p.free_slots.push_back(request.slot); // capacity reserved at construction.
}

bool JournalChannel::wait_request(std::uint64_t generation, std::chrono::milliseconds timeout) {
    auto& p = *impl_;
    p.check_writer(generation);
    check_timeout(timeout);
    if (p.active) throw std::logic_error("cannot wait with an active journal request");
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
        if (p.requests.front()) return true;
        if (p.closing.load(std::memory_order_acquire)) return false;
        if (!p.request_wake.wait_until(deadline)) return p.requests.front() != nullptr;
    }
}

bool JournalChannel::wait_completion(std::uint64_t generation, std::chrono::milliseconds timeout) {
    auto& p = *impl_;
    p.check_owner(generation);
    check_timeout(timeout);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
        if (p.completions.front()) return true;
        if (p.stopped.load(std::memory_order_acquire)) return false;
        if (!p.completion_wake.wait_until(deadline)) return p.completions.front() != nullptr;
    }
}

void JournalChannel::request_close(std::uint64_t generation) {
    auto& p = *impl_;
    p.check_owner(generation, true);
    p.closing.store(true, std::memory_order_release);
    p.request_wake.notify();
}

bool JournalChannel::writer_should_stop(std::uint64_t generation) const {
    auto& p = *impl_;
    p.check_writer(generation);
    return p.closing.load(std::memory_order_acquire) && !p.active && !p.requests.front();
}

void JournalChannel::stop_writer(std::uint64_t generation) {
    auto& p = *impl_;
    if (!writer_should_stop(generation)) throw std::logic_error("journal writer has not drained");
    p.stopped.store(true, std::memory_order_release);
    p.completion_wake.notify();
}

bool JournalChannel::finalize_close(std::uint64_t generation) {
    auto& p = *impl_;
    p.check_owner(generation, true);
    if (!p.closing.load(std::memory_order_acquire) || p.free_slots.size() != p.config.inflight) return false;
    // A fresh channel can close without ever starting a writer.
    if (p.writer.load(std::memory_order_acquire) == 0) p.stopped.store(true, std::memory_order_release);
    if (!p.stopped.load(std::memory_order_acquire)) return false;
    p.closed = true;
    return true;
}

JournalChannelStats JournalChannel::stats(std::uint64_t generation) const {
    auto& p = *impl_;
    p.check_owner(generation, true);
    JournalChannelStats result{};
    result.inflight = p.config.inflight - static_cast<std::uint32_t>(p.free_slots.size());
    result.records = p.used_records;
    result.bytes = p.used_bytes;
    // One observation per slot avoids double-counting a Q->W->C transition.
    // Phase counts are a bounded observation, not a simultaneous global cut.
    for (std::uint32_t i = 0; i < p.config.inflight; ++i) {
        switch (static_cast<Phase>(p.phases[i].load(std::memory_order_acquire))) {
        case Phase::preparing: ++result.preparing; break;
        case Phase::queued: ++result.queued; break;
        case Phase::writing: ++result.writing; break;
        case Phase::completed: ++result.completed; break;
        case Phase::free: break;
        }
    }
    result.peak_inflight = p.peak_inflight;
    result.peak_records = p.peak_records;
    result.peak_bytes = p.peak_bytes;
    result.arena_bytes = p.payload.size();
    result.closing = p.closing.load(std::memory_order_acquire);
    result.writer_stopped = p.stopped.load(std::memory_order_acquire);
    result.closed = p.closed;
    return result;
}
} // namespace xuntrade
