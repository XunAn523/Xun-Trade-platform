#include "rigtorp/SPSCQueue.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <ctime>
#include <iostream>
#include <memory>
#include <mutex>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#include <psapi.h>
#else
#include <sys/resource.h>
#endif

static_assert(__cplusplus == 202002L);
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
namespace {
std::atomic<unsigned> queue_allocations{0};
template<class T> struct CountedAllocator {
    using value_type = T;
    T* allocate(std::size_t n) { ++queue_allocations; return std::allocator<T>{}.allocate(n); }
    void deallocate(T* p, std::size_t n) { std::allocator<T>{}.deallocate(p, n); }
};
struct Message { std::uint64_t sequence, scheduled; std::array<unsigned char, 48> payload; };
static_assert(sizeof(Message) == 64);
class LockedQueue {
    std::vector<Message, CountedAllocator<Message>> slots_;
    std::size_t head_ = 0, tail_ = 0, count_ = 0;
    std::mutex mutex_;
public:
    explicit LockedQueue(std::size_t capacity) : slots_(capacity) {}
    bool try_push(const Message& value) {
        std::lock_guard lock(mutex_);
        if (count_ == slots_.size()) return false;
        slots_[tail_] = value;
        tail_ = (tail_ + 1) % slots_.size();
        ++count_; return true;
    }
    bool try_pop(Message& value) {
        std::lock_guard lock(mutex_);
        if (!count_) return false;
        value = slots_[head_];
        head_ = (head_ + 1) % slots_.size();
        --count_; return true;
    }
};
std::uint64_t now() { return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count(); }
std::uint64_t peak_rss() {
#ifdef _WIN32
    PROCESS_MEMORY_COUNTERS memory{};
    if (!GetProcessMemoryInfo(GetCurrentProcess(), &memory, sizeof(memory))) throw std::runtime_error("RSS query failed");
    return memory.PeakWorkingSetSize;
#else
    rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage)) throw std::runtime_error("RSS query failed");
    return static_cast<std::uint64_t>(usage.ru_maxrss) * 1024;
#endif
}
std::uint64_t cpu_ns() {
#ifdef _WIN32
    FILETIME created{}, exited{}, kernel{}, user{};
    if (!GetProcessTimes(GetCurrentProcess(), &created, &exited, &kernel, &user)) throw std::runtime_error("CPU query failed");
    const auto ticks = [](FILETIME t) { return (static_cast<std::uint64_t>(t.dwHighDateTime) << 32) | t.dwLowDateTime; };
    return (ticks(kernel) + ticks(user)) * 100;
#else
    return static_cast<std::uint64_t>(std::clock() * 1e9 / CLOCKS_PER_SEC);
#endif
}
void percentiles(const char* name, std::vector<std::uint64_t>& samples) {
    std::sort(samples.begin(), samples.end());
    std::cout << '"' << name << "\":{\"count\":" << samples.size();
    for (auto p : {50.0, 95.0, 99.0, 99.9}) {
        auto value = samples.empty() ? 0 : samples[static_cast<std::size_t>(std::ceil(samples.size()*p/100)) - 1];
        std::cout << ",\"p" << p << "_ns\":" << value;
    }
    std::cout << ",\"max_ns\":" << (samples.empty() ? 0 : samples.back()) << '}';
}
template<class Queue> void run(const std::string& mode, unsigned count, unsigned capacity, double rate) {
    Queue requests(capacity), replies(capacity);
    // Identical per-message semaphore policy in both implementations. These
    // are queue-pair measurements, not the production channel's latch policy.
    std::counting_semaphore<4097> request_ready{0}, reply_ready{0};
    std::atomic<bool> done{false}, failed{false}, ready{false};
    std::vector<std::uint64_t> latency, lateness;
    latency.reserve(count); lateness.reserve(count);
    std::jthread worker([&] {
        ready.store(true, std::memory_order_release);
        while (!failed.load()) {
            if (!request_ready.try_acquire_for(10ms)) {
                if (done.load()) break;
                continue;
            }
            Message message{};
            if (!requests.try_pop(message)) {
                if (done.load()) break;
                failed.store(true); break;
            }
            if (!std::all_of(message.payload.begin(), message.payload.end(), [&](auto b) { return b == (message.sequence & 255); }) || !replies.try_push(message)) {
                failed.store(true); break;
            }
            reply_ready.release();
        }
    });
    while (!ready.load(std::memory_order_acquire)) std::this_thread::yield();
    const auto allocation_start = queue_allocations.load();
    const auto started = now(); const auto cpu_started = cpu_ns();
    unsigned inflight = 0, accepted = 0, rejected = 0, peak = 0;
    std::uint64_t last_sequence = 0, offered_until = started;
    auto drain = [&] {
        while (reply_ready.try_acquire()) {
            Message message{};
            if (!replies.try_pop(message) || message.sequence <= last_sequence || !inflight) { failed.store(true); return; }
            last_sequence = message.sequence;
            latency.push_back(now() - message.scheduled);
            --inflight;
        }
    };
    for (unsigned i = 0; i < count && !failed.load(); ++i) {
        const auto scheduled = rate ? started + static_cast<std::uint64_t>(i * 1e9 / rate) : started;
        while (now() < scheduled && !failed.load()) { drain(); std::this_thread::yield(); }
        drain();
        lateness.push_back(now() - scheduled);
        Message message{i + 1, scheduled, {}};
        message.payload.fill(static_cast<unsigned char>((i + 1) & 255));
        if (inflight == capacity || !requests.try_push(message)) ++rejected;
        else { ++inflight; ++accepted; peak = std::max(peak, inflight); request_ready.release(); }
    }
    offered_until = now();
    while (inflight && !failed.load()) { drain(); std::this_thread::yield(); }
    const auto finished = now();
    const auto allocated = queue_allocations.load() - allocation_start;
    done.store(true); request_ready.release(); worker.join();
    if (failed.load() || accepted != latency.size() || accepted + rejected != count)
        throw std::runtime_error("native benchmark accounting/ownership failure");
    std::cout << "{\"profile\":\"pure_cpp_queue_pair\",\"mode\":\"" << mode << "\",\"cxx_standard\":202002,\"capacity\":" << capacity
              << ",\"message_bytes\":64,\"target_rate\":" << rate << ",\"offered\":" << count << ",\"completed\":" << accepted
              << ",\"rejected\":" << rejected << ",\"failed\":0,\"unresolved\":0,\"peak_inflight\":" << peak
              << ",\"elapsed_ns\":" << finished-started << ",\"drain_ns\":" << finished-offered_until
              << ",\"process_cpu_ns\":" << cpu_ns()-cpu_started
              << ",\"process_lifetime_peak_rss_bytes\":" << peak_rss()
              << ",\"queue_storage_allocations_total\":" << queue_allocations.load() << ",\"queue_storage_allocations_during_load\":" << allocated
              << ",\"wake_policy\":\"one semaphore permit per published message\",\"durability\":\"none\",";
    percentiles("latency", latency); std::cout << ','; percentiles("generator_lateness", lateness); std::cout << "}\n";
}
}
int main(int argc, char** argv) {
    try {
        if (argc != 5) throw std::invalid_argument("usage: journal_queue <spsc|lock> <count> <capacity> <rate-or-zero>");
        const std::string mode = argv[1];
        const auto count = std::stoul(argv[2]), capacity = std::stoul(argv[3]); const auto rate = std::stod(argv[4]);
        if (!count || count > 1000000 || !capacity || capacity > 4096 || !std::isfinite(rate) || rate < 0 || rate > 1000000 || (rate && count/rate > 120)) throw std::invalid_argument("invalid workload bounds");
        if (mode == "spsc") run<rigtorp::SPSCQueue<Message, CountedAllocator<Message>>>(mode, static_cast<unsigned>(count), static_cast<unsigned>(capacity), rate);
        else if (mode == "lock") run<LockedQueue>(mode, static_cast<unsigned>(count), static_cast<unsigned>(capacity), rate);
        else throw std::invalid_argument("unknown mode");
    } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
