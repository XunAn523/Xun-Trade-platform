#pragma once
#include <stdexcept>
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
    explicit ScopedThreadPriority(bool enabled) {
        if (!enabled) return;
#ifdef _WIN32
        int previous = GetThreadPriority(GetCurrentThread());
        if (previous == THREAD_PRIORITY_ERROR_RETURN)
            throw std::runtime_error("cannot query thread priority");
        if (previous >= THREAD_PRIORITY_ABOVE_NORMAL) return;
        if (!SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_ABOVE_NORMAL))
            throw std::runtime_error("cannot set thread priority");
        saved_ = previous;
#else
        throw std::invalid_argument("above-normal thread priority requires Windows");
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
}
