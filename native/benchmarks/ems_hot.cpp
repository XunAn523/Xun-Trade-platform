#include "xuntrade/dual_channel_v2/benchmark.hpp"
#include "xuntrade/dual_channel_v2/owner.hpp"
#include "xuntrade/dual_channel_v2/owner_priority.hpp"
#include <algorithm>
#include <future>
#include <charconv>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <thread>

namespace {
using namespace xuntrade::v2;
using Ns = std::uint64_t;
void require(bool ok, const char* what) {
    if (!ok) throw std::runtime_error(what);
}
void authorize(Mapping& m, Owner& owner) {
    Event grant{};
    grant.kind = Kind::grant;
    grant.account = grant.generation = grant.epoch = grant.grant_id = grant.grant_seq = 1;
    grant.quota = 100000000;
    grant.lease_ns = monotonic_ns() + 60000000000ULL;
    require(m.ring(controls).push(grant) && owner.step(monotonic_ns()), "grant");
}
void verify(Header& h, unsigned total) {
    require(!h.fault.value.load() && !h.congested.value.load() && !h.reply_gap.value.load(), "fault or gap");
    require(h.sdk_calls.value.load() == total && h.published.value.load() == 1 + 3 * total, "calls or facts");
    require(h.held.value.load() == 0 && h.spent.value.load() == 100 * total, "accounting");
    require(!h.captured.value.load() && !h.durable.value.load() && !h.oms_applied.value.load(), "cold worker");
}

// Isolate one whole four-lane sweep. Ring input, output checks and draining are outside each timer.
void micro(unsigned warm, unsigned count, ScanPolicy policy) {
    Settings cfg;
    cfg.retained_capacity = count < 100 ? 1024 : 65536;
    cfg.max_orders = count < 100 ? 512 : 32768;
    Mapping m("micro_" + std::to_string(monotonic_ns()), true, cfg, false);
    OfflineSdk sdk;
    Owner owner(m, sdk, 1);
    authorize(m, owner);
    Event order{};
    order.account = order.generation = order.epoch = order.side = order.quantity = 1;
    order.price = 100; order.symbol[0] = 'X'; order.kind = Kind::new_order;
    order.deadline_ns = monotonic_ns() + 60000000000ULL;
    std::vector<std::array<Ns, 3>> samples(warm + count);
    for (unsigned i = 0; i < samples.size(); ++i) {
        unsigned lane = i % producers;
        order.producer = lane + 1; order.command_seq = i + 1;
        auto out = m.ring(replies + lane);
        auto step = [&] {
            auto start = monotonic_ns();
            bool did = owner.step(0, policy);
            auto elapsed = monotonic_ns() - start;
            require(did, "empty step");
            return elapsed;
        };
        require(m.ring(commands + lane).push(order), "input full");
        samples[i][0] = step();
        require(out.front() && out.front()->kind == Kind::sdk_accepted, "order refused");
        Event cb = *out.front(); out.pop();
        cb.kind = Kind::callback; cb.sdk_seq = i + 1; cb.status = 3;
        cb.cumulative = 1; cb.executed_value = 100;
        require(m.ring(callbacks).push_multi(cb), "callback full");
        samples[i][1] = step();
        require(out.front() && out.front()->kind == Kind::callback, "callback missing");
        out.pop();
        require(m.ring(callbacks).push_multi(cb), "duplicate full");
        samples[i][2] = step();
        require(!out.front(), "duplicate delivery");
        auto q = m.ring(facts);
        while (q.front()) q.pop();
    }
    verify(m.header(), warm + count);
    const unsigned loops = count * 100;
    const auto begin = monotonic_ns();
    for (unsigned i = 0; i < loops; ++i) owner.step(0, policy);
    auto elapsed = monotonic_ns() - begin;
    std::cout << "new_step,callback_step,duplicate_step,idle_mean\n";
    for (unsigned i = warm; i < samples.size(); ++i) {
        auto& row = samples[i];
        std::cout << row[0] << ',' << row[1] << ',' << row[2] << ',' << double(elapsed) / loops << '\n';
    }
}

void traffic(unsigned rate, unsigned warm, unsigned count, bool diagnose = false, ScanPolicy policy = ScanPolicy::single,
             bool above_normal = false, bool driver_priority = false, bool highest = false,
             bool performance_pool = false, bool lock_pages = false, bool driver_pool = false,
             bool driver_highest = false, bool efficiency_pools = false, bool priority_15 = false,
             Ns owner_mask = 0, Ns driver_mask = 0) {
    Settings cfg;
    // Keep every fact, including warm-up, without simulating any durability progress.
    cfg.capacity = count < 100 ? 512 : 32768;
    cfg.max_orders = cfg.capacity;
    cfg.retained_capacity = cfg.trace_capacity = 2 * cfg.capacity;
    Mapping m("hot_" + std::to_string(monotonic_ns()), true, cfg, lock_pages);
    OfflineSdk sdk;
    Owner owner(m, sdk, 1);
    authorize(m, owner);
    auto& h = m.header();
    // Single-writer buffers on different threads. Read only after the worker joins.
#ifdef _WIN32
    DWORD owner_tid{};
    const DWORD driver_tid = diagnose ? GetCurrentThreadId() : 0;
    LARGE_INTEGER qpc{}, frequency{};
    Ns anchor{}, uncertainty{};
#endif
    std::vector<PublishSample> published(diagnose ? warm + count : 0);
    std::vector<HeadSample> heads(diagnose ? warm + count : 0);
    auto drive = [&](unsigned n, unsigned hz, unsigned offset) {
        std::span<PublishSample> probes;
        if (diagnose) probes = std::span(published).subspan(offset, n);
        auto r = benchmark(m, 2, n, hz, offset + 1, offset, producers, 1000000000, 3000000000ULL,
                           BenchDrain::hot_only, probes, driver_priority, driver_pool, driver_highest, efficiency_pools, priority_15,
                           owner_mask, driver_mask);
        require(!r.errors && r.callback_sequence == offset + n, "driver error or rejected command");
        for (const auto& s : r.samples)
            require(s.pushed && s.reply_kind == static_cast<unsigned>(Kind::sdk_accepted) &&
                    s.callback_pushed && s.callback_seen >= s.callback_enter && s.callback_enter, "lost reply");
        return r;
    };
    BenchResult result;
    {
        std::promise<void> ready;
        auto started = ready.get_future();
        std::thread worker([&] {
            try {
                ScopedOwnerPool placement(performance_pool || efficiency_pools,
                                          efficiency_pools ? Placement::efficient_owner : Placement::owner, priority_15,
                                          owner_mask, driver_mask);
                OwnerPriority priority(above_normal, highest, priority_15);
#ifdef _WIN32
                if (diagnose) owner_tid = GetCurrentThreadId();
#endif
                ready.set_value();
                if (diagnose) owner.run_observed(heads, policy);
                else owner.run(policy);
            } catch (...) {
                ready.set_exception(std::current_exception());
            }
        });
        struct Join {
            Header& h; std::thread& worker;
            ~Join() { h.stop.value.fetch_or(1, release); worker.join(); }
        } join{h, worker};
        started.get();
        drive(warm, 50000, 0);
#ifdef _WIN32
        if (diagnose) {
            require(QueryPerformanceFrequency(&frequency) != 0, "QPC frequency");
            const auto first = monotonic_ns();
            require(QueryPerformanceCounter(&qpc) != 0, "QPC sample");
            uncertainty = monotonic_ns() - first;
            anchor = first + uncertainty / 2;
        }
#endif
        result = drive(count, rate, warm);
    }
    verify(h, count + warm);
    // Reconstruct phases after join from existing timestamps. No added clock on either live thread.
    struct Stages { Ns owner_seen{}, intent{}, enter{}, exit{}, callback_publish{}; };
    std::vector<Stages> stages(count);
    struct Previous { Ns sequence{}, timestamp{}; };
    std::vector<Previous> prior(diagnose ? count : 0);
    Previous last{};
    auto facts_in = m.ring(facts);
    for (Ns seq = 1; seq <= 1 + 3 * (count + warm); ++seq) {
        const auto* fact = facts_in.front();
        require(fact && fact->event_seq == seq, "fact gap");
        if (fact->kind == Kind::intent && fact->command_seq > warm) {
            require(fact->command_seq <= count + warm, "intent identity");
            stages[fact->command_seq - warm - 1].owner_seen = fact->timestamp_ns;
        }
        if (diagnose && fact->kind == Kind::intent && fact->command_seq > warm)
            prior[fact->command_seq - warm - 1] = last;
        if (diagnose && fact->kind == Kind::callback)
            last = {fact->command_seq, fact->timestamp_ns};
        facts_in.pop();
    }
    auto trace = m.trace(0);
    auto& th = h.traces[0];
    require(!th.dropped.value.load() && th.written.value.load() == 1 + 5 * (count + warm), "trace loss");
    for (Ns i = 0; i < th.written.value.load(); ++i) {
        const auto& t = trace.at(i);
        auto id = t.stage == fact_publish ? t.correlation : t.key;
        if (id <= warm) continue;
        require(id <= count + warm && result.samples[id - warm - 1].producer == t.producer, "trace identity");
        auto& s = stages[id - warm - 1];
        if (t.stage == sdk_enter) {
            require(t.value == s.owner_seen, "pickup stamp mismatch");
            s.enter = t.timestamp;
        }
        if (t.stage == sdk_exit) s.exit = t.timestamp;
        if (t.stage == fact_publish && t.value == static_cast<unsigned>(Kind::intent)) s.intent = t.timestamp;
        if (t.stage == fact_publish && t.value == static_cast<unsigned>(Kind::callback)) s.callback_publish = t.timestamp;
    }
    std::cout << "command,sdk,callback,to_intent,intent_to_sdk,driver_late,"
                 "to_owner,owner_to_sdk,callback_to_fact,fact_to_strategy,"
                 "sdk_to_reply,reply_to_callback,scheduled_to_strategy";
    if (result.process_faults != UINT64_MAX) std::cout << ",run_process_faults";
    if (diagnose)
        std::cout << ",sequence,producer,attempt_ns,pre_release_ns,post_release_ns,observed_ns,"
                     "ahead,depth,previous_callback,previous_callback_ns,prepare,release_window,"
                     "handoff_min,observed_to_owner,previous_poll_ns,handlers,previous_cpu,cpu,"
                     "cycle_start_ns,cycle_end_ns,thread_cycles";
#ifdef _WIN32
    if (diagnose)
        std::cout << ",owner_tid,driver_tid,qpc_ticks,qpc_hz,anchor_ns,anchor_width_ns";
#endif
    std::cout << '\n';
    for (unsigned i = 0; i < count; ++i) {
        auto& s = result.samples[i];
        auto& t = stages[i];
        require(s.scheduled <= s.attempt && s.attempt <= t.owner_seen && t.owner_seen <= t.intent &&
                t.intent <= t.enter && t.enter <= t.exit && t.exit <= s.reply &&
                s.reply <= s.callback_enter && s.callback_enter <= t.callback_publish &&
                t.callback_publish <= s.callback_seen, "invalid stage order");
        std::cout << t.enter - s.attempt << ',' << t.exit - t.enter << ',' << s.callback_seen - s.callback_enter
                  << ',' << t.intent - s.attempt << ',' << t.enter - t.intent << ',' << s.attempt - s.scheduled
                  << ',' << t.owner_seen - s.attempt << ',' << t.enter - t.owner_seen
                  << ',' << t.callback_publish - s.callback_enter << ',' << s.callback_seen - t.callback_publish
                  << ',' << s.reply - t.exit << ',' << s.callback_enter - s.reply
                  << ',' << s.callback_seen - s.scheduled;
        if (result.process_faults != UINT64_MAX) std::cout << ',' << result.process_faults;
        if (diagnose) {
            const auto& p = published[s.sequence - 1];
            const auto& q = heads[s.sequence - 1];
            const auto& prev = prior[i];
            require(q.producer == s.producer && q.depth && q.depth <= cfg.capacity &&
                    p.ahead < cfg.capacity && s.attempt <= p.before_release &&
                    p.before_release <= p.after_release && p.before_release <= q.observed &&
                    q.previous_poll <= q.observed && q.observed <= t.owner_seen && prev.timestamp <= q.observed && prev.sequence,
                    "invalid handoff observation");
            // The consumer can see a released slot before the producer reads the clock again.
            auto bound = std::min(p.after_release, q.observed);
            std::cout << ',' << s.sequence << ',' << s.producer << ',' << s.attempt << ',' << p.before_release
                      << ',' << p.after_release << ',' << q.observed << ',' << p.ahead << ',' << q.depth
                      << ',' << prev.sequence << ',' << prev.timestamp << ',' << p.before_release - s.attempt
                      << ',' << bound - p.before_release << ',' << q.observed - bound
                      << ',' << t.owner_seen - q.observed << ',' << q.previous_poll << ',' << q.handlers
                      << ',' << q.previous_cpu << ',' << q.cpu
                      << ',' << q.cycle_start_ns << ',' << q.cycle_end_ns << ',' << q.thread_cycles;
#ifdef _WIN32
            std::cout << ',' << owner_tid << ',' << driver_tid << ',' << qpc.QuadPart << ',' << frequency.QuadPart
                      << ',' << anchor << ',' << uncertainty;
#endif
        }
        std::cout << '\n';
    }
}
}

int main(int argc, char** argv) try {
    bool diagnose = false, above_normal = false, driver_priority = false, highest = false, pool = false, lock_pages = false;
    bool driver_pool = false, driver_highest = false, efficiency = false, priority_15 = false;
    Ns owner_mask{}, driver_mask{};
    auto policy = ScanPolicy::single;
    require(argc >= 2 && argc <= 9, "usage: xuntrade_ems_hot_bench --smoke | [--catch-up] --micro | [--catch-up] [--diagnose] [--above-normal | --highest] [--driver-above-normal | --driver-highest] [--performance-pool] [--lock-pages] [--driver-pool] [--efficiency-pools [--priority-15 [--cpu-pools=OWNER,DRIVER]]] RATE");
    for (int i = 1; i < argc - 1; ++i) {
        std::string_view flag(argv[i]);
        if (flag == "--driver-above-normal" && !driver_priority && !driver_highest) driver_priority = true;
        else if (flag == "--driver-highest" && !driver_priority && !driver_highest) driver_highest = true;
        else if (flag == "--above-normal" && !above_normal && !highest) above_normal = true;
        else if (flag == "--highest" && !highest && !above_normal) highest = true;
        else if (flag.starts_with("--cpu-pools=") && !owner_mask && !driver_mask) {
            flag.remove_prefix(std::string_view("--cpu-pools=").size());
            const auto end = flag.data() + flag.size();
            const auto [mid, ec] = std::from_chars(flag.data(), end, owner_mask);
            require(ec == std::errc{} && mid < end && *mid == ',' && owner_mask, "owner mask");
            const auto [ptr, err] = std::from_chars(mid + 1, end, driver_mask);
            require(err == std::errc{} && ptr == end && driver_mask, "driver mask");
        }
        else if (flag == "--priority-15" && !priority_15) priority_15 = true;
        else if (flag == "--efficiency-pools" && !efficiency) efficiency = true;
        else if (flag == "--driver-pool" && !driver_pool) driver_pool = true;
        else if (flag == "--lock-pages" && !lock_pages) lock_pages = true;
        else if (flag == "--performance-pool" && !pool) pool = true;
        else if (flag == "--diagnose" && !diagnose) diagnose = true;
        else if (flag == "--catch-up" && policy == ScanPolicy::single) policy = ScanPolicy::catch_up;
        else throw std::invalid_argument("invalid or duplicate flag");
    }
    require(!owner_mask || priority_15, "dynamic pools require priority 15");
    require(!priority_15 || (efficiency && !highest && !driver_highest && !above_normal && !driver_priority),
            "priority 15 requires separate efficiency pools and no other priority flags");
    require(!(efficiency && (pool || driver_pool)), "conflicting CPU pools");
    std::string_view arg(argv[argc - 1]);
    if (argc == 2 && arg == "--smoke") {
        micro(8, 32, ScanPolicy::single);
        micro(8, 32, ScanPolicy::catch_up);
        traffic(2000, 8, 32);
        traffic(2000, 8, 32, true);
        traffic(2000, 8, 32, true, ScanPolicy::catch_up);
    }
    else if (!diagnose && !efficiency && !driver_highest && !driver_pool && !lock_pages && !pool && !above_normal && !highest && !driver_priority && arg == "--micro") micro(256, 10000, policy);
    else {
        unsigned rate{};
        auto [end, ec] = std::from_chars(arg.data(), arg.data() + arg.size(), rate);
        require(ec == std::errc{} && end == arg.data() + arg.size() && rate >= 1000 && rate <= 1000000, "rate");
        require(!priority_15 || rate == 500000, "priority 15 is limited to the short 500k/s offline probe");
        traffic(rate, 256, 10000, diagnose, policy, above_normal, driver_priority, highest, pool, lock_pages, driver_pool,
                driver_highest, efficiency, priority_15, owner_mask, driver_mask);
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
