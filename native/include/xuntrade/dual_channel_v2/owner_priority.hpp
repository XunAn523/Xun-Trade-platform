#pragma once
#include <stdexcept>
#include <cstdint>
#include <bit>
#include <algorithm>
#include <vector>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace xuntrade::v2 {
// Opt-in for a single EMS or offline driver thread. Never change affinity, process class or system policy.
class ScopedThreadPriority {
#ifdef _WIN32
    int saved_{THREAD_PRIORITY_ERROR_RETURN};
#endif
public:
    explicit ScopedThreadPriority(bool enabled, bool highest = false, bool priority_15 = false) {
        if (int(enabled) + int(highest) + int(priority_15) > 1)
            throw std::invalid_argument("choose one thread priority");
        if (!enabled && !highest && !priority_15) return;
#ifdef _WIN32
        // TIME_CRITICAL means base 15 only outside the realtime class. Only allow
        // a normal process; never elevate the whole process or its cold workers.
        if (priority_15 && GetPriorityClass(GetCurrentProcess()) != NORMAL_PRIORITY_CLASS)
            throw std::runtime_error("priority 15 requires normal process class");
        int previous = GetThreadPriority(GetCurrentThread());
        if (previous == THREAD_PRIORITY_ERROR_RETURN)
            throw std::runtime_error("cannot query thread priority");
        const int target = priority_15 ? THREAD_PRIORITY_TIME_CRITICAL :
                           highest ? THREAD_PRIORITY_HIGHEST : THREAD_PRIORITY_ABOVE_NORMAL;
        if (previous >= target) return;
        if (!SetThreadPriority(GetCurrentThread(), target))
            throw std::runtime_error("cannot set thread priority");
        saved_ = previous;
#else
        throw std::invalid_argument("thread priority override requires Windows");
#endif
    }
    ~ScopedThreadPriority() {
#ifdef _WIN32
        if (saved_ != THREAD_PRIORITY_ERROR_RETURN) SetThreadPriority(GetCurrentThread(), saved_);
#endif
    }
    ScopedThreadPriority(const ScopedThreadPriority&) = delete;
    ScopedThreadPriority& operator=(const ScopedThreadPriority&) = delete;
};
using OwnerPriority = ScopedThreadPriority;

// Keep a choice of physical cores. The lower half of the fast cores remains
// available to the scheduler without this busy poller. No CPU is reserved.
enum class Placement { owner, driver, efficient_owner, efficient_driver };

// Use complete physical cores and keep the two hot threads off each other's pool.
// Unsupported, asymmetric and partially allowed layouts require an explicit fallback.
inline std::uint64_t efficient_half(std::vector<std::uint64_t> cores, std::uint64_t allowed, bool upper) {
    if (cores.size() < 8 || cores.size() % 2) return 0;
    std::sort(cores.begin(), cores.end());
    std::uint64_t used{}, selected{};
    for (std::size_t i = 0; i < cores.size(); ++i) {
        const auto mask = cores[i];
        if (!mask || (used & mask) || (mask & allowed) != mask) return 0;
        used |= mask;
        if ((i >= cores.size() / 2) == upper) selected |= mask;
    }
    return selected;
}

inline std::uint64_t cpu_pool_mask(Placement role) {
#ifdef _WIN32
    if (GetActiveProcessorGroupCount() != 1) return 0;
    DWORD bytes{};
    GetLogicalProcessorInformationEx(RelationProcessorCore, nullptr, &bytes);
    if (!bytes || GetLastError() != ERROR_INSUFFICIENT_BUFFER) return 0;
    std::vector<unsigned char> data(bytes);
    using Info = PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX;
    if (!GetLogicalProcessorInformationEx(RelationProcessorCore, reinterpret_cast<Info>(data.data()), &bytes))
        return 0;
    unsigned fastest = 0, slowest = 255;
    std::vector<std::uint64_t> cores, efficient;
    for (DWORD offset = 0; offset < bytes;) {
        const auto* info = reinterpret_cast<Info>(data.data() + offset);
        if (!info->Size || info->Size > bytes - offset || info->Relationship != RelationProcessorCore)
            return 0;
        const auto& cpu = info->Processor;
        if (cpu.GroupCount != 1 || cpu.GroupMask[0].Group) return 0;
        const unsigned tier = cpu.EfficiencyClass;
        if (tier < slowest) { slowest = tier; efficient.clear(); }
        if (tier == slowest) efficient.push_back(cpu.GroupMask[0].Mask);
        if (tier > fastest) { fastest = tier; cores.clear(); }
        if (tier == fastest) cores.push_back(cpu.GroupMask[0].Mask);
        offset += info->Size;
    }
    if (fastest == slowest) return 0;
    DWORD_PTR allowed{}, system{};
    if (!GetProcessAffinityMask(GetCurrentProcess(), &allowed, &system)) return 0;
    if (role == Placement::efficient_owner || role == Placement::efficient_driver)
        return efficient_half(efficient, allowed, role == Placement::efficient_owner);
    if (cores.size() < 4) return 0;
    std::sort(cores.begin(), cores.end());
    std::uint64_t mask{};
    for (auto i = (cores.size() + 1) / 2; i < cores.size(); ++i) mask |= cores[i];
    if ((mask & allowed) != mask) return 0;
    if (role == Placement::driver) {
        // Avoid the owner's SMT siblings and the first fast core. Leave the
        // driver free to migrate between the remaining fast and efficient cores.
        mask = allowed & ~(mask | cores.front());
        if (!mask || !(mask & (mask - 1))) return 0;
    }
    return mask;
#else
    (void)role;
    return 0;
#endif
}

inline std::uint64_t owner_pool_mask() { return cpu_pool_mask(Placement::owner); }

struct ProbePools {
    std::uint64_t owner{}, driver{}, background{};
    bool calibrated{};
};

struct ProbeTopology {
    std::uint64_t low{}, high{}, allowed{};
    std::vector<std::uint64_t> l2;
};

// Validate the frozen plan again in every worker before changing affinity. Zero
// masks keep the original disjoint half-pools when no measurements are available.
inline ProbePools select_probe_pools(const ProbeTopology& t, std::uint64_t owner = 0, std::uint64_t driver = 0) {
    const auto efficient = t.low | t.high;
    if (!t.low || !t.high || (t.low & t.high) || (efficient & ~t.allowed)) return {};
    if (!owner && !driver) return {t.high, t.low, t.allowed & ~efficient, false};
    if ((owner & driver) || ((owner | driver) & ~efficient)) return {};
    auto group = [&](std::uint64_t mask) {
        std::uint64_t found{};
        if (std::popcount(mask) < 2 || std::popcount(mask) > 4) return found;
        for (auto cache : t.l2) {
            if (!(cache & mask)) continue;
            if (found || (mask & ~cache) || (cache & ~efficient)) return std::uint64_t{};
            found = cache;
        }
        return found;
    };
    const auto first = group(owner), second = group(driver);
    const auto cold = t.allowed & ~(first | second);
    if (!first || !second || (first & second) || !cold) return {};
    return {owner, driver, cold, true};
}

inline ProbeTopology probe_topology() {
#ifdef _WIN32
    const auto low = cpu_pool_mask(Placement::efficient_driver);
    const auto high = cpu_pool_mask(Placement::efficient_owner);
    DWORD_PTR allowed{}, system{};
    if (!low || !high || !GetProcessAffinityMask(GetCurrentProcess(), &allowed, &system)) return {};
    std::vector<std::uint64_t> l2;
    DWORD bytes{};
    GetLogicalProcessorInformationEx(RelationCache, nullptr, &bytes);
    if (bytes && GetLastError() == ERROR_INSUFFICIENT_BUFFER) {
        std::vector<unsigned char> data(bytes);
        using Info = PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX;
        if (GetLogicalProcessorInformationEx(RelationCache, reinterpret_cast<Info>(data.data()), &bytes)) {
            for (DWORD offset = 0; offset < bytes;) {
                const auto* info = reinterpret_cast<Info>(data.data() + offset);
                if (!info->Size || info->Size > bytes - offset || info->Relationship != RelationCache)
                    return {};
                const auto& cache = info->Cache;
                if (cache.Level == 2 && cache.Type == CacheUnified && cache.GroupMask.Group == 0)
                    l2.push_back(cache.GroupMask.Mask);
                offset += info->Size;
            }
        }
    }
    return {low, high, allowed, std::move(l2)};
#else
    return {};
#endif
}

inline ProbePools probe_pools(std::uint64_t owner = 0, std::uint64_t driver = 0) {
    return select_probe_pools(probe_topology(), owner, driver);
}

class ScopedOwnerPool {
#ifdef _WIN32
    DWORD_PTR saved_{};
#endif
public:
    explicit ScopedOwnerPool(bool enabled, Placement role = Placement::owner, bool probe = false,
                             std::uint64_t owner_mask = 0, std::uint64_t driver_mask = 0) {
        if ((!enabled || !probe) && (owner_mask || driver_mask))
            throw std::invalid_argument("measured pools require a 500k probe");
        if (!enabled) return;
#ifdef _WIN32
        std::uint64_t mask{};
        if (probe) {
            const auto pools = probe_pools(owner_mask, driver_mask);
            if (role == Placement::efficient_owner) mask = pools.owner;
            if (role == Placement::efficient_driver) mask = pools.driver;
        } else mask = cpu_pool_mask(role);
        GROUP_AFFINITY prior{};
        if (!mask || !GetThreadGroupAffinity(GetCurrentThread(), &prior) || (prior.Mask & mask) != mask)
            throw std::runtime_error("no compatible CPU pool for the selected hot thread");
        saved_ = SetThreadAffinityMask(GetCurrentThread(), static_cast<DWORD_PTR>(mask));
        if (!saved_) throw std::runtime_error("cannot configure EMS thread CPU pool");
        GROUP_AFFINITY actual{};
        if (!GetThreadGroupAffinity(GetCurrentThread(), &actual) || actual.Mask != mask) {
            SetThreadAffinityMask(GetCurrentThread(), saved_);
            throw std::runtime_error("hot affinity verification failed");
        }
#else
        (void)role; (void)probe;
        throw std::invalid_argument("hot thread placement requires Windows");
#endif
    }
    ~ScopedOwnerPool() {
#ifdef _WIN32
        if (saved_) SetThreadAffinityMask(GetCurrentThread(), saved_);
#endif
    }
    ScopedOwnerPool(const ScopedOwnerPool&) = delete;
    ScopedOwnerPool& operator=(const ScopedOwnerPool&) = delete;
};
}
