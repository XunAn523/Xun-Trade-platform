#pragma once
#include <stdexcept>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace xuntrade::v2 {
// Opt-in for the EMS owner only. Never change affinity, process class or system policy.
class OwnerPriority {
#ifdef _WIN32
    int saved_{THREAD_PRIORITY_ERROR_RETURN};
#endif
public:
    explicit OwnerPriority(bool enabled) {
        if (!enabled) return;
#ifdef _WIN32
        int previous = GetThreadPriority(GetCurrentThread());
        if (previous == THREAD_PRIORITY_ERROR_RETURN)
            throw std::runtime_error("cannot query owner priority");
        if (previous >= THREAD_PRIORITY_ABOVE_NORMAL) return;
        if (!SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_ABOVE_NORMAL))
            throw std::runtime_error("cannot set owner priority");
        saved_ = previous;
#else
        throw std::invalid_argument("above-normal EMS thread priority requires Windows");
#endif
    }
    ~OwnerPriority() {
#ifdef _WIN32
        if (saved_ != THREAD_PRIORITY_ERROR_RETURN) SetThreadPriority(GetCurrentThread(), saved_);
#endif
    }
    OwnerPriority(const OwnerPriority&) = delete;
    OwnerPriority& operator=(const OwnerPriority&) = delete;
};
}
