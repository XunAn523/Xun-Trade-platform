#include "xuntrade/dual_channel_v2/benchmark.hpp"
#include "xuntrade/dual_channel_v2/owner_priority.hpp"
#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <thread>
#include <utility>
#ifdef _WIN32
#include <psapi.h>
#endif

namespace xuntrade::v2 {
BenchResult benchmark(Mapping& m, std::uint64_t token, unsigned count, unsigned rate,
                      std::uint64_t first, std::uint64_t callback_sequence,
                      unsigned lanes, std::uint64_t deadline_ns, std::uint64_t drain_ns,
                      BenchDrain drain, std::span<PublishSample> probes, bool driver_above_normal,
                      bool driver_pool, bool driver_highest, bool efficiency_pools, bool priority_15,
                      std::uint64_t owner_mask, std::uint64_t driver_mask) {
    if (priority_15 && !efficiency_pools) throw std::invalid_argument("priority 15 needs efficiency pools");
    if (driver_pool && efficiency_pools) throw std::invalid_argument("conflicting driver pools");
    if (!count || count > 1000000 || !rate || rate > 1000000 || !first || first > 10000000 ||
        !lanes || lanes > producers || deadline_ns > 3600000000000ULL ||
        (!probes.empty() && probes.size() != count) || !drain_ns || drain_ns > 120000000000ULL || !token)
        throw std::invalid_argument("invalid bounded offline benchmark settings");
    struct Claims {
        Mapping& m; std::uint64_t token; unsigned claimed{};
        ~Claims() { for (unsigned n = 0; n < claimed; ++n) m.unclaim(4 + n, token); }
    } claims{m, token};
    for (; claims.claimed < lanes; ++claims.claimed) m.claim(4 + claims.claimed, token);
    BenchResult result;
    result.samples.resize(count); // Touch samples before starting the timed interval.
    struct Samples {
        void* ptr;
        std::size_t bytes;
        ~Samples() { if (ptr) detail::unlock_region(ptr, bytes); }
    } pages{nullptr, count * sizeof(BenchSample)};
    if (m.locked()) {
        if (!detail::lock_region(result.samples.data(), pages.bytes))
            throw std::runtime_error("strict benchmark sample locking failed");
        pages.ptr = result.samples.data();
    }
    result.callback_sequence = callback_sequence;
    result.clock_step = UINT64_MAX;
    auto previous = monotonic_ns();
    for (unsigned n = 0; n < 10000; ++n) {
        auto now = monotonic_ns();
        if (now > previous) result.clock_step = std::min(result.clock_step, now - previous);
        previous = now;
    }
    auto& h = m.header();
    auto cfg = h.settings;
    Event command{};
    command.kind = Kind::new_order; command.account = cfg.account;
    command.generation = cfg.generation; command.epoch = cfg.epoch;
    command.side = 1; command.price = 100; command.quantity = 1;
    std::memcpy(command.symbol.data(), "SSE.600000", 10);
    // Compute offsets before starting the open-loop clock. A large input must not
    // consume its own first deadlines during initialization.
    for (unsigned n = 0; n < count; ++n) {
        auto& s = result.samples[n];
        s.sequence = first + n; s.producer = n % lanes + 1;
        s.scheduled = std::uint64_t(n) * 1000000000ULL / rate;
    }
    // Resolve shared-memory offsets once. Only the driver writes these command
    // lanes and consumes these replies. Ring views remain valid until unmapping.
    const auto views = [&]<std::size_t... I>(unsigned base, std::index_sequence<I...>) {
        return std::array{m.ring(base + static_cast<unsigned>(I))...};
    };
    auto outbound = views(commands, std::make_index_sequence<producers>{});
    auto inbound = views(replies, std::make_index_sequence<producers>{});
    auto callback_ring = m.ring(callbacks);
    unsigned offered = 0, in_flight = 0;
    // One outstanding completion per accepted offer: an SDK reply either ends it
    // or converts it to a callback. Never poll idle SPSC lanes in the timed loop.
    std::array<unsigned, producers> outstanding{};
    auto receive = [&](unsigned lane, Ring q, const Event& front, std::uint64_t seen) noexcept {
        // Read the strategy notification directly from its slot. Only a simulated
        // SDK acknowledgement needs a private copy for constructing a new callback.
        if (front.command_seq < first || front.command_seq >= first + count) {
            q.pop(); ++result.errors; return;
        }
        auto& s = result.samples[std::size_t(front.command_seq - first)];
        if (front.producer != s.producer || front.producer != lane + 1 || !s.pushed) {
            q.pop(); ++result.errors; return;
        }
        auto complete = [&]() noexcept {
            if (!outstanding[lane]) { ++result.errors; return; }
            --outstanding[lane]; --in_flight;
        };
        if (front.kind == Kind::callback) {
            if (!s.callback_pushed || s.callback_seen || front.status != 3 ||
                front.cumulative != 1 || front.flags) ++result.errors;
            else { s.callback_seen = seen; complete(); }
            q.pop(); return;
        }
        if (s.reply) { q.pop(); ++result.errors; return; }
        s.reply = seen; s.reply_kind = static_cast<unsigned>(front.kind);
        s.reason = front.reason;
        if (front.kind != Kind::sdk_accepted) {
            if (front.kind != Kind::refused && front.kind != Kind::sdk_rejected && front.kind != Kind::unknown)
                ++result.errors;
            complete(); q.pop(); return;
        }
        Event e = front;
        q.pop();
        e.kind = Kind::callback; e.sdk_source = 0;
        e.sdk_seq = ++result.callback_sequence; e.status = 3; e.cumulative = 1;
        e.executed_value = 100; e.fees = 0;
        s.callback_enter = monotonic_ns();
        if (callback_ring.push_multi(e)) s.callback_pushed = 1;
        else { complete(); h.fault.value.fetch_or(callback_gap, release); ++result.errors; }
    };
    std::uint64_t limit{};
    {
        ScopedOwnerPool placement(driver_pool || efficiency_pools,
                                  efficiency_pools ? Placement::efficient_driver : Placement::driver, priority_15,
                                  owner_mask, driver_mask);
        ScopedThreadPriority priority(driver_above_normal, driver_highest, priority_15);
#ifdef _WIN32
        PROCESS_MEMORY_COUNTERS prior{};
        const bool observed = GetProcessMemoryInfo(GetCurrentProcess(), &prior, sizeof(prior)) != 0;
#endif
        result.begin = monotonic_ns() + 1000000;
        limit = result.begin + result.samples.back().scheduled + drain_ns;
        unsigned first_lane = 0;
        while (!(h.stop.value.load(acquire) & 16)) {
            auto now = monotonic_ns();
            if (now >= limit) break;
            // At most one round of overdue offers, then serve every reply lane.
            // Never shift the planned times, drop overdue sends, or wait for the prior SDK call.
            for (unsigned budget = 0; budget < lanes && offered < count; ++budget) {
                auto& s = result.samples[offered];
                if (now < result.begin + s.scheduled) break;
                s.scheduled += result.begin;
                command.producer = s.producer; command.command_seq = s.sequence;
                command.deadline_ns = s.scheduled + deadline_ns;
                s.attempt = monotonic_ns();
                auto& q = outbound[s.producer - 1];
                s.pushed = probes.empty() ? q.push(command) : q.push_observed(command, probes[offered]);
                if (s.pushed) { ++in_flight; ++outstanding[s.producer - 1]; }
                ++offered;
                now = s.attempt;
            }
            if (in_flight) {
                unsigned lane = first_lane;
                unsigned serviced = 0;
                // Under a burst, recheck the absolute send deadline after a
                // pair of replies. Always make reply progress even when late.
                const auto next_send = offered < count ? result.begin + result.samples[offered].scheduled : limit;
                for (unsigned n = 0; n < lanes && in_flight; ++n) {
                    auto current = lane;
                    if (++lane == lanes) lane = 0;
                    if (!outstanding[current]) continue;
                    auto& q = inbound[current];
                    // One command can produce one reply and one strategy notification.
                    for (unsigned budget = 0; budget < 2; ++budget) {
                        const auto* p = q.front(); if (!p) break;
                        const auto seen = monotonic_ns();
                        receive(current, q, *p, seen);
                        ++serviced;
                        if (!outstanding[current]) break;
                    }
                    if (serviced >= 2 && offered < count && monotonic_ns() >= next_send) break;
                }
                if (++first_lane == lanes) first_lane = 0;
            } else {
                if (offered == count) break;
                // No in-flight events. A CPU spin hint between clock reads never
                // parks the driver or yields the remainder of its time slice.
#ifdef _WIN32
                YieldProcessor();
#elif defined(__x86_64__) || defined(__i386__)
                __builtin_ia32_pause();
#endif
            }
        }
        result.hot_end = monotonic_ns();
#ifdef _WIN32
        PROCESS_MEMORY_COUNTERS final_counts{};
        if (observed && GetProcessMemoryInfo(GetCurrentProcess(), &final_counts, sizeof(final_counts)))
            result.process_faults = static_cast<DWORD>(final_counts.PageFaultCount - prior.PageFaultCount);
#endif
    }
    // A stray notification must still fail a run, even on a stopped or idle lane.
    for (unsigned lane = 0; lane < lanes; ++lane)
        if (m.ring(replies + lane).front()) ++result.errors;
    // Preserve absolute planned times even when the stop flag cut a trial short.
    for (unsigned i = offered; i < count; ++i) result.samples[i].scheduled += result.begin;
    if (drain == BenchDrain::hot_only) {
        result.end = result.hot_end;
        return result; // No cold workers. Do not report settlement.
    }
    // Cold drain is outside the traffic interval, but fact latency includes this time.
    while (monotonic_ns() < limit && !(h.stop.value.load(acquire) & 16)) {
        auto published = h.published.value.load(acquire);
        if (offered == count && !in_flight &&
            h.captured.value.load(acquire) == published && h.durable.value.load(acquire) == published &&
            h.oms_applied.value.load(acquire) == published) { result.settled = true; break; }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    result.end = monotonic_ns();
    return result;
}
}
