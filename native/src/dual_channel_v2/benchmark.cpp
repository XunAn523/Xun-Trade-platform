#include "xuntrade/dual_channel_v2/benchmark.hpp"
#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <thread>

namespace xuntrade::v2 {
BenchResult benchmark(Mapping& m, std::uint64_t token, unsigned count, unsigned rate,
                      std::uint64_t first, std::uint64_t callback_sequence,
                      unsigned lanes, std::uint64_t deadline_ns, std::uint64_t drain_ns,
                      BenchDrain drain, std::span<PublishSample> probes) {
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
    result.begin = monotonic_ns() + 1000000;
    for (unsigned n = 0; n < count; ++n) {
        auto& s = result.samples[n];
        s.sequence = first + n; s.producer = n % lanes + 1;
        s.scheduled = result.begin + std::uint64_t(n) * 1000000000ULL / rate;
    }
    const auto limit = result.samples.back().scheduled + drain_ns;
    unsigned offered = 0, pending = 0, callbacks_pending = 0;
    while (monotonic_ns() < limit && !(h.stop.value.load(acquire) & 16)) {
        // Drain before sending another bounded batch; offered arrivals never wait for a reply.
        for (unsigned lane = 0; lane < lanes; ++lane) {
            auto q = m.ring(replies + lane);
            for (unsigned budget = 0; budget < 64; ++budget) {
                const auto* p = q.front(); if (!p) break;
                auto seen = monotonic_ns();
                Event e = *p; q.pop();
                if (e.command_seq < first || e.command_seq >= first + count) { ++result.errors; continue; }
                auto& s = result.samples[std::size_t(e.command_seq - first)];
                if (e.producer != s.producer || !s.pushed) { ++result.errors; continue; }
                if (e.kind == Kind::callback) {
                    if (!s.callback_pushed || s.callback_seen || e.status != 3 || e.cumulative != 1 || e.flags) {
                        ++result.errors; continue;
                    }
                    s.callback_seen = seen; --callbacks_pending;
                } else {
                    if (s.reply) { ++result.errors; continue; }
                    s.reply = seen; s.reply_kind = static_cast<unsigned>(e.kind); s.reason = e.reason; --pending;
                    if (e.kind == Kind::sdk_accepted) {
                        e.kind = Kind::callback; e.sdk_source = 0;
                        e.sdk_seq = ++result.callback_sequence; e.status = 3; e.cumulative = 1;
                        e.executed_value = 100; e.fees = 0;
                        s.callback_enter = monotonic_ns();
                        if (m.ring(callbacks).push_multi(e)) { s.callback_pushed = 1; ++callbacks_pending; }
                        else { h.fault.value.fetch_or(callback_gap, release); ++result.errors; }
                    } else if (e.kind != Kind::refused && e.kind != Kind::sdk_rejected && e.kind != Kind::unknown) {
                        ++result.errors;
                    }
                }
            }
        }
        for (unsigned budget = 0; budget < 16 && offered < count; ++budget) {
            auto& s = result.samples[offered];
            if (monotonic_ns() < s.scheduled) break;
            command.producer = s.producer; command.command_seq = s.sequence;
            command.deadline_ns = s.scheduled + deadline_ns;
            s.attempt = monotonic_ns();
            auto lane = m.ring(static_cast<unsigned>(s.producer - 1));
            s.pushed = probes.empty() ? lane.push(command) : lane.push_observed(command, probes[offered]);
            if (s.pushed) ++pending;
            ++offered;
        }
        if (offered == count && !pending && !callbacks_pending) break;
    }
    result.hot_end = monotonic_ns();
    if (drain == BenchDrain::hot_only) {
        result.end = result.hot_end;
        return result; // No cold workers. Do not report settlement.
    }
    // Cold drain is outside the traffic interval, but fact latency includes this time.
    while (monotonic_ns() < limit && !(h.stop.value.load(acquire) & 16)) {
        auto published = h.published.value.load(acquire);
        if (offered == count && !pending && !callbacks_pending &&
            h.captured.value.load(acquire) == published && h.durable.value.load(acquire) == published &&
            h.oms_applied.value.load(acquire) == published) { result.settled = true; break; }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    result.end = monotonic_ns();
    return result;
}
}
