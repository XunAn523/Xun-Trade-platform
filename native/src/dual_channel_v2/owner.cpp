#include "xuntrade/dual_channel_v2/owner.hpp"
#include <algorithm>
#include <bit>
#include <charconv>
#include <limits>
#include <stdexcept>
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#endif

namespace xuntrade::v2 {
namespace {
void reason(Event& e, const char* text) noexcept {
    e.reason.fill(0);
    for (std::size_t i = 0; text[i] && i < e.reason.size(); ++i) e.reason[i] = text[i];
}
bool same_request(const Event& a, const Event& b) noexcept {
    return a.kind == b.kind && a.side == b.side && a.price == b.price && a.quantity == b.quantity &&
        a.symbol == b.symbol && a.reference_seq == b.reference_seq &&
        a.reference_producer == b.reference_producer && a.deadline_ns == b.deadline_ns;
}
}
SdkResult OfflineSdk::send(const Event& c) noexcept {
    SdkResult result; result.kind = outcome_; auto& id = result.native_id;
    id.fill(0); id[0] = 'T';
    auto a = std::to_chars(id.data() + 1, id.data() + 20, c.producer);
    *a.ptr++ = '-'; std::to_chars(a.ptr, id.data() + 63, c.command_seq);
    return result;
}
Owner::Owner(Mapping& m, Sdk& sdk, std::uint64_t token)
    : m_(m), h_(m.header()), sdk_(sdk), index_(std::make_unique<Entry[]>(h_.settings.max_orders)),
      table_(std::make_unique<Record[]>(h_.settings.max_orders)), token_(token) {
    if (h_.published.value.load(acquire) || h_.sdk_calls.value.load(acquire))
        throw std::runtime_error("owner restart requires reconciled state; no automatic SDK replay");
    try {
        if (m.locked()) {
            table_locked_ = detail::lock_region(table_.get(), sizeof(Record) * h_.settings.max_orders);
            if (!table_locked_) throw std::runtime_error("strict EMS table locking failed");
            index_locked_ = detail::lock_region(index_.get(), sizeof(Entry) * h_.settings.max_orders);
            if (!index_locked_) throw std::runtime_error("strict EMS index locking failed");
        }
        m_.claim(0, token_);
    } catch (...) { unlock_tables(); throw; }
    h_.ready.value.fetch_or(1, release);
}
void Owner::unlock_tables() noexcept {
    if (index_locked_) detail::unlock_region(index_.get(), sizeof(Entry) * h_.settings.max_orders);
    if (table_locked_) detail::unlock_region(table_.get(), sizeof(Record) * h_.settings.max_orders);
}
Owner::~Owner() {
    h_.ready.value.fetch_and(~1ULL, release); m_.unclaim(0, token_);
    unlock_tables();
}
Owner::Lookup Owner::find(std::uint64_t producer, std::uint64_t seq) noexcept {
    const auto mask = h_.settings.max_orders - 1;
    auto hash = (seq ^ (producer * 0x9e3779b97f4a7c15ULL));
    hash ^= hash >> 30; hash *= 0xbf58476d1ce4e5b9ULL; hash ^= hash >> 27;
    const auto tag = static_cast<std::uint32_t>(hash >> 32);
    for (unsigned n = 0; n < std::min(32u, h_.settings.max_orders); ++n) {
        auto& slot = index_[(hash + n) & mask];
        if (!slot.id) return {nullptr, &slot, tag};
        if (slot.tag != tag) continue;
        auto& r = table_[slot.id - 1];
        if (r.command.producer == producer && r.command.command_seq == seq) return {&r};
    }
    return {};
}
bool Owner::matches(const Event& e) const noexcept {
    return e.account == h_.settings.account && e.generation == h_.settings.generation && e.epoch == h_.settings.epoch;
}
void Owner::publish(Event& e) noexcept {
    auto previous = h_.published.value.load(relaxed);
    if (previous == h_.durable.value.load(acquire)) h_.first_undurable_ns.value.store(e.timestamp_ns, release);
    e.event_seq = previous + 1;
    auto trace = m_.trace(0);
    auto timestamp = trace.clock(); // Before release publication: consumers may run immediately.
    if (!m_.ring(facts).push(e)) { h_.fault.value.fetch_or(integrity, release); killed_ = true; return; }
    h_.published.value.store(e.event_seq, release);
    trace.append(fact_publish, e.event_seq, timestamp, static_cast<unsigned>(e.kind), e.command_seq,
                 static_cast<unsigned>(e.producer));
}
void Owner::refuse(Event e, unsigned lane, const char* message) noexcept {
    e.kind = Kind::refused; e.event_seq = 0; reason(e, message);
    m_.ring(replies + lane).push(e); // Reply credit checked before dequeue.
}
bool Owner::congested(std::uint64_t now) noexcept {
    const auto pending = h_.published.value.load(relaxed) - h_.durable.value.load(acquire);
    const auto oldest = std::max(h_.first_undurable_ns.value.load(acquire), h_.durable_timestamp_ns.value.load(acquire));
    const bool previous = h_.congested.value.load(relaxed) != 0;
    bool value = previous;
    if (pending * 100 >= std::uint64_t(h_.settings.retained_capacity) * h_.settings.high ||
        (pending && now > oldest && now - oldest >= h_.settings.max_age_ns)) value = true;
    else if (pending * 100 <= std::uint64_t(h_.settings.retained_capacity) * h_.settings.low) value = false;
    if (value != previous) h_.congested.value.store(value, release);
    return value;
}
bool Owner::control(std::uint64_t now, Ring q, const Event& front) noexcept {
    if (!m_.ring(facts).free()) return false;
    if (!now) now = monotonic_ns();
    auto e = front; q.pop(); e.timestamp_ns = now;
    if (!matches(e)) { h_.fault.value.fetch_or(integrity, release); return true; }
    if (e.kind == Kind::fence) {
        killed_ = true; e.kind = Kind::control; reason(e, "FENCED"); publish(e); return true;
    }
    if (e.kind != Kind::grant || e.quota < 0 || !e.grant_id || !e.grant_seq) {
        h_.fault.value.fetch_or(integrity, release); return true;
    }
    if (e.grant_seq == grant_seq_ && e.grant_id == grant_id_ &&
        static_cast<std::uint64_t>(e.quota) == quota_ && e.lease_ns == lease_) return true;
    if (e.grant_seq <= grant_seq_ || e.grant_id <= grant_id_ || e.lease_ns <= now) {
        h_.fault.value.fetch_or(integrity, release); return true;
    }
    grant_seq_ = e.grant_seq; grant_id_ = e.grant_id; quota_ = static_cast<std::uint64_t>(e.quota); lease_ = e.lease_ns;
    e.kind = Kind::control; e.hold = static_cast<std::int64_t>(held_); publish(e); return true;
}
bool Owner::command(unsigned lane, bool cancel_request, std::uint64_t now,
                    Ring q, const Event& front) noexcept {
    if (!m_.ring(replies + lane).free()) return false;
    // Earlier lanes can block in the SDK. Never reuse their time for this deadline.
    now = std::max(now, monotonic_ns());
    auto e = front;
    // Capacity permits, not uncommitted sequence holes. Owner alone publishes facts.
    q.pop(); e.timestamp_ns = now;
    if (!matches(e) || e.producer != lane + 1 || !e.command_seq ||
        e.flags || e.event_seq || e.cumulative || e.hold || e.executed_value || e.fees || e.vendor_code || e.native_id[0] || e.trade_id[0] ||
        e.kind != (cancel_request ? Kind::cancel : Kind::new_order)) {
        refuse(e, lane, "INVALID_IDENTITY"); return true;
    }
    // Single writer, no deletions. Keep the probe result but claim a free slot only after validation.
    const auto lookup = find(e.producer, e.command_seq);
    if (auto* record = lookup.match) {
        if (!same_request(record->command, e)) {
            h_.fault.value.fetch_or(integrity, release); refuse(e, lane, "ID_CONFLICT");
        } else m_.ring(replies + lane).push(record->reply);
        return true;
    }
    if (e.command_seq <= high_seq_[lane]) { refuse(e, lane, "HISTORY_UNKNOWN"); return true; }
    high_seq_[lane] = e.command_seq; // Refused identities cannot later silently execute.
    if (m_.ring(facts).free() < 2 + (cancel_request ? 0u : h_.settings.emergency)) {
        refuse(e, lane, "FACT_CAPACITY"); return true;
    }
    auto fault = h_.fault.value.load(acquire);
    if (killed_ || (fault & (integrity | callback_gap)) || (!cancel_request && fault)) { refuse(e, lane, "FENCED"); return true; }
    if (now >= e.deadline_ns) { refuse(e, lane, "DEADLINE_EXPIRED"); return true; }
    if (now >= lease_) { refuse(e, lane, "AUTH_EXPIRED"); return true; }
    if (!cancel_request && congested(now)) { refuse(e, lane, "DURABILITY_BUDGET"); return true; }
    if (!lookup.vacancy || used_ >= h_.settings.max_orders) {
        refuse(e, lane, "IDENTITY_CAPACITY"); return true;
    }
    Record* target = nullptr;
    std::uint64_t amount = 0;
    if (cancel_request) {
        target = find(e.reference_producer, e.reference_seq).match;
        if (!target || target->command.kind != Kind::new_order || target->terminal || !target->reply.native_id[0]) {
            refuse(e, lane, "UNKNOWN_NATIVE_ID"); return true;
        }
        e.native_id = target->reply.native_id; e.flags |= 1u;
    } else {
        if ((e.side != 1 && e.side != 2) || e.price <= 0 || e.quantity <= 0 || !e.symbol[0] ||
            e.quantity > std::numeric_limits<std::int64_t>::max() / e.price) {
            refuse(e, lane, "INVALID_ORDER"); return true;
        }
        amount = static_cast<std::uint64_t>(e.price * e.quantity);
        if (held_ + spent_ > quota_ || amount > quota_ - held_ - spent_) {
            refuse(e, lane, "QUOTA_EXHAUSTED"); return true;
        }
    }
    // Append in admission order. Rejects before this point never spend an ID.
    auto* record = &table_[used_];
    record->command = e;
    *lookup.vacancy = {++used_, lookup.tag};
    if (!cancel_request) recent_[lane][e.command_seq % recent_slots] = record;
    record->remaining = static_cast<std::int64_t>(amount); held_ += amount;
    h_.held.value.store(held_, release);
    e.hold = static_cast<std::int64_t>(amount); e.kind = Kind::intent; publish(e);
    // No call to capture, WAL, OMS, Python or flush between intent and SDK.
    auto call_time = monotonic_ns();
    Kind result;
    fault = h_.fault.value.load(acquire);
    if (call_time >= e.deadline_ns || call_time >= lease_ || (fault & (integrity | callback_gap)) ||
        (!cancel_request && fault) || (h_.stop.value.load(acquire) & 1)) {
        result = Kind::refused; reason(e, "NOT_EXECUTED_PRE_SDK");
    } else {
        auto trace = m_.trace(0);
        auto enter = trace.clock();
        auto outcome = cancel_request ? sdk_.cancel(record->command, e.native_id) : sdk_.send(record->command);
        auto exit = trace.clock();
        // Reuse the actual dequeue clock. No additional timer on the SDK path.
        trace.append(sdk_enter, e.command_seq, enter, now, 0, static_cast<unsigned>(e.producer));
        trace.append(sdk_exit, e.command_seq, exit, 0, 0, static_cast<unsigned>(e.producer));
        result = outcome.kind; e.native_id = outcome.native_id; e.vendor_code = outcome.vendor_code; e.reason = outcome.reason;
        if (result != Kind::sdk_accepted && result != Kind::sdk_rejected && result != Kind::unknown) result = Kind::unknown;
        // Owner has the exclusive writer claim. Readers only need an atomic snapshot.
        auto& calls = h_.sdk_calls.value;
        calls.store(calls.load(relaxed) + 1, relaxed);
    }
    e.timestamp_ns = monotonic_ns();
    if (result != Kind::sdk_accepted && result != Kind::sdk_rejected && result != Kind::refused) result = Kind::unknown;
    if (result == Kind::sdk_accepted && !e.native_id[0]) result = Kind::unknown;
    e.kind = result;
    if ((result == Kind::sdk_rejected || result == Kind::refused) && !cancel_request) {
        held_ -= amount; record->remaining = 0; record->terminal = true; record->terminal_status = 5;
        h_.held.value.store(held_, release);
    }
    if (result == Kind::unknown) h_.fault.value.fetch_or(integrity, release);
    publish(e); record->reply = e; m_.ring(replies + lane).push(e);
    return true;
}
bool Owner::callback(Ring q, const Event& front) noexcept {
    if (!m_.ring(facts).free()) return false;
    auto raw = front; q.pop_multi();
    Record* r = nullptr;
    if (raw.producer && raw.producer <= producers) {
        r = recent_[raw.producer - 1][raw.command_seq % recent_slots];
        // A delayed or colliding callback still has the full bounded directory.
        if (!r || r->command.command_seq != raw.command_seq || r->command.producer != raw.producer)
            r = find(raw.producer, raw.command_seq).match;
    }
    bool valid = matches(raw) && raw.kind == Kind::callback && raw.sdk_source < callback_seq_.size() &&
        raw.sdk_seq && r && r->command.kind == Kind::new_order && raw.native_id == r->reply.native_id &&
        r->reply.kind != Kind::sdk_rejected && r->reply.kind != Kind::refused &&
        raw.cumulative >= 0 && raw.cumulative <= r->command.quantity &&
        raw.executed_value >= 0 && raw.fees >= 0 && (!raw.cumulative || raw.executed_value > 0) &&
        raw.status >= 1 && raw.status <= 5 &&
        (raw.status != 1 || raw.cumulative == 0) &&
        (raw.status != 2 || (raw.cumulative > 0 && raw.cumulative < r->command.quantity));
    if (valid) {
        auto& seq = callback_seq_[raw.sdk_source];
        if (raw.sdk_seq == seq) {
            // Compare the complete payload without serializing two frames on the EMS thread.
            if (raw != callback_last_[raw.sdk_source]) h_.fault.value.fetch_or(integrity, release);
            return true;
        }
        if (raw.sdk_seq < seq) {
            if (raw.cumulative > r->cumulative) h_.fault.value.fetch_or(integrity, release);
            return true;
        }
        valid = raw.sdk_seq == seq + 1 && raw.cumulative >= r->cumulative &&
            raw.executed_value >= r->executed_value && raw.fees >= r->fees &&
            (raw.cumulative != r->cumulative || raw.executed_value == r->executed_value) &&
            (!r->terminal || (raw.cumulative == r->cumulative && raw.status == r->terminal_status)) &&
            (raw.status != 3 || raw.cumulative == r->command.quantity);
        if (valid) { seq = raw.sdk_seq; callback_last_[raw.sdk_source] = raw; }
    }
    Event e = r ? r->command : raw;
    // Invalid external identity remains a quarantined fact in THIS owner's stream.
    // Publishing a foreign account/generation here would poison the WAL prefix.
    e.account = h_.settings.account; e.generation = h_.settings.generation; e.epoch = h_.settings.epoch;
    e.kind = Kind::callback; e.native_id = raw.native_id; e.sdk_seq = raw.sdk_seq; e.sdk_source = raw.sdk_source;
    e.status = raw.status; e.cumulative = raw.cumulative; e.timestamp_ns = monotonic_ns();
    e.executed_value = raw.executed_value; e.fees = raw.fees; e.trade_id = raw.trade_id;
    e.vendor_code = raw.vendor_code;
    if (!valid) {
        reason(e, "CALLBACK_INTEGRITY src=");
        char* at = e.reason.data() + sizeof("CALLBACK_INTEGRITY src=") - 1;
        for (auto value : {raw.account, raw.generation, raw.epoch}) {
            at = std::to_chars(at, e.reason.data() + 94, value).ptr; *at++ = ':';
        }
        e.flags |= 2u; h_.fault.value.fetch_or(callback_gap, release);
    }
    else if (!r->terminal) {
        auto consumed = (raw.cumulative - r->cumulative) * r->command.price;
        r->remaining -= consumed; held_ -= static_cast<std::uint64_t>(consumed); spent_ += static_cast<std::uint64_t>(consumed);
        r->cumulative = raw.cumulative;
        r->executed_value = raw.executed_value; r->fees = raw.fees;
        if (raw.status >= 3) {
            held_ -= static_cast<std::uint64_t>(r->remaining); r->remaining = 0;
            r->terminal = true; r->terminal_status = raw.status;
        }
        h_.held.value.store(held_, release); h_.spent.value.store(spent_, release);
    }
    else if (valid) r->fees = raw.fees;
    e.hold = r ? r->remaining : 0; publish(e);
    if (raw.producer >= 1 && raw.producer <= producers && !m_.ring(replies + static_cast<unsigned>(raw.producer - 1)).push(e))
        h_.reply_gap.value.fetch_add(1, relaxed); // Rebuildable strategy notification; facts remain authoritative.
    return true;
}
bool Owner::priority_pending() noexcept {
    if ((h_.stop.value.load(acquire) & 1) || m_.ring(callbacks).front_multi() ||
        m_.ring(controls).front()) return true;
    for (unsigned i = 0; i < producers; ++i)
        if (m_.ring(cancels + i).front()) return true;
    return false;
}

// Diagnostics only. Each lane keeps the last poll, including polls of an empty queue.
// The rolling counter includes the previous command if its handler ran after that poll.
struct Owner::PollState {
    struct Poll {
        std::uint64_t timestamp{}, handlers{};
        unsigned cpu{};
    };
    std::span<HeadSample> samples;
    std::array<Poll, producers> last{};
    std::uint64_t handlers{};
#ifdef _WIN32
    std::uint64_t sampled_at{}, previous_cycles{}, start{}, cycles{};
    void sample_cycles(std::uint64_t now) noexcept {
        // Diagnostics only. Never query a kernel counter in the ordinary scan.
        if (now - sampled_at < 50000) return;
        ULONG64 value{};
        if (!QueryThreadCycleTime(GetCurrentThread(), &value)) {
            sampled_at = start = cycles = 0;
            return;
        }
        start = value >= previous_cycles ? sampled_at : 0;
        cycles = start ? value - previous_cycles : 0;
        sampled_at = now;
        previous_cycles = value;
    }
#endif

    void record(unsigned lane, const Event* front, std::uint64_t depth) noexcept {
        auto now = monotonic_ns();
#ifdef _WIN32
        unsigned cpu = GetCurrentProcessorNumber();
        sample_cycles(now);
#else
        unsigned cpu = ~0u; // No CPU identifier available.
#endif
        auto& prior = last[lane];
        if (front && front->command_seq && front->command_seq <= samples.size()) {
            auto& dst = samples[front->command_seq - 1];
            if (!dst.observed) {
                dst = {now, depth, front->producer, prior.timestamp, handlers - prior.handlers, prior.cpu, cpu};
#ifdef _WIN32
                if (start) {
                    dst.cycle_start_ns = start;
                    dst.cycle_end_ns = sampled_at;
                    dst.thread_cycles = cycles;
                }
#endif
            }
        }
        prior = {now, handlers, cpu};
    }
};

template<bool observe, bool catch_up>
bool Owner::scan(std::uint64_t now, PollState* probe) noexcept {
    bool did = false;
    // Stay out of the large handlers on an empty scan. Only this owner advances their tails.
    auto reports = m_.ring(callbacks);
    unsigned report_budget = 16;
    auto take_report = [&]() noexcept {
        if (!report_budget) return false;
        auto* front = reports.front_multi();
        if (!front) return false;
        if constexpr (observe) ++probe->handlers;
        if (!callback(reports, *front)) return false;
        --report_budget;
        did = true;
        return true;
    };
    while (take_report()) {}
    auto admin = m_.ring(controls);
    for (unsigned i = 0; i < 4; ++i) {
        auto* front = admin.front();
        if (!front) break;
        if constexpr (observe) ++probe->handlers;
        if (!control(now, admin, *front)) break;
        did = true;
    }
    for (unsigned i = 0; i < producers; ++i) {
        auto q = m_.ring(cancels + i);
        if (auto* front = q.front()) {
            if constexpr (observe) ++probe->handlers;
            if (command(i, true, now, q, *front)) did = true;
        }
    }
    unsigned backlog = 0;
    bool defer_extra = false;
    auto take = [&](unsigned lane, bool first) {
        auto q = m_.ring(commands + lane);
        std::uint64_t depth{};
        const auto* front = q.front(&depth);
        if constexpr (observe) probe->record(lane, front, depth);
        if (!front) return;
        if constexpr (observe) ++probe->handlers;
        if (!command(lane, false, now, q, *front)) return;
        did = true;
        // A callback can arrive inside send(). Do not hold it behind the next
        // lane's SDK call. Share the original budget, and yield the extra pass.
        if (take_report()) defer_extra = true;
        if constexpr (catch_up) {
            if (first && depth > 1) backlog |= 1u << lane;
        }
    };
    for (unsigned i = 0; i < producers; ++i) take(i, true);
    if constexpr (catch_up) {
        // One extra per backlogged lane only after all lanes had a turn. Never bypass the gates.
        while (backlog && !defer_extra) {
            if (priority_pending()) break;
            auto lane = std::countr_zero(backlog);
            backlog &= backlog - 1;
            take(static_cast<unsigned>(lane), false);
        }
    }
    return did;
}

bool Owner::step(std::uint64_t now, ScanPolicy policy) noexcept {
    return policy == ScanPolicy::catch_up ? scan<false, true>(now, {}) : scan<false, false>(now, {});
}

namespace {
// Owner alone advances these SPSC tails. Snapshot the read positions after an empty
// sweep, never the heads: a concurrent publication between scan and snapshot must wake us.
// This is just a readiness hint. The next full scan rechecks credit, priority and data.
void wait_for_input(Mapping& m, Header& h) noexcept {
    static_assert(commands == 0 && cancels == producers && replies == 2 * producers);
    std::array<std::uint64_t, producers * 2> tails{};
    for (unsigned i = 0; i < tails.size(); ++i)
        tails[i] = h.rings[i].tail.value.load(relaxed);
    auto admin = h.rings[controls].tail.value.load(relaxed);
    auto reports = m.ring(callbacks);
    while (!(h.stop.value.load(acquire) & 1)) {
        if (reports.front_multi() || h.rings[controls].head.value.load(acquire) != admin) return;
        for (unsigned i = 0; i < tails.size(); ++i)
            if (h.rings[i].head.value.load(acquire) != tails[i]) return;
    }
}
}

template<bool observe>
void Owner::loop(ScanPolicy policy, std::span<HeadSample> samples) noexcept {
    PollState state{samples};
    auto run_loop = [&]<bool catch_up>() {
        while (!(h_.stop.value.load(acquire) & 1)) {
            bool busy = scan<observe, catch_up>(0, &state);
            // Per-poll diagnostics require observing empty scans as well.
            if constexpr (!observe) {
                if (!busy) wait_for_input(m_, h_);
            }
        }
    };
    if (policy == ScanPolicy::catch_up) run_loop.template operator()<true>();
    else run_loop.template operator()<false>();
}
void Owner::run_observed(std::span<HeadSample> samples, ScanPolicy policy) noexcept {
    loop<true>(policy, samples);
}
void Owner::run(ScanPolicy policy) noexcept { loop<false>(policy, {}); }
}
