#include "xuntrade/dual_channel_v2/waiter.hpp"
#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <thread>
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#endif

namespace xuntrade::v2 {
OmsWaiter::OmsWaiter(Mapping& m, std::uint64_t token) : m_(m), token_(token) {
    if (!token || m.header().owners[3].value.load(acquire) != token)
        throw std::invalid_argument("OMS waiter requires the current consumer owner");
#ifdef _WIN32
    timer_ = CreateWaitableTimerExW(nullptr, nullptr, 0x2, TIMER_ALL_ACCESS);
    unsigned mode = 1; // CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, Windows 10 1803+.
    if (!timer_) { timer_ = CreateWaitableTimerExW(nullptr, nullptr, 0, TIMER_ALL_ACCESS); mode = 2; }
    if (!timer_) throw std::runtime_error("OMS waitable timer creation failed");
#else
    unsigned mode = 3;
#endif
    m.header().oms_wait_mode.value.store(mode, release);
}
OmsWaiter::~OmsWaiter() {
#ifdef _WIN32
    if (timer_) CloseHandle(timer_);
#endif
}
bool OmsWaiter::pending() const noexcept {
    auto& h = m_.header();
    auto& q = h.rings[live];
    return q.head.value.load(acquire) != q.tail.value.load(acquire) ||
           h.durable.value.load(acquire) > h.oms_applied.value.load(acquire);
}
bool OmsWaiter::wait() {
    auto& h = m_.header();
    if (h.owners[3].value.load(acquire) != token_) throw std::runtime_error("OMS waiter lost ownership");
    auto interrupted = [&] { return (h.stop.value.load(acquire) | h.pause.value.load(acquire)) & 8; };
    if (interrupted()) return false;
    if (pending()) { idle_ = 0; return true; }
    // Brief spin on transition to idle; then progressively park, capped at a requested 1 ms.
    auto until = monotonic_ns() + (idle_ < 4 ? 10000 : 0);
    do {
        if (interrupted()) return false;
        if (pending()) { idle_ = 0; return true; }
    } while (monotonic_ns() < until);
    auto ns = std::min<std::uint64_t>(1000000, 50000ULL << std::min(idle_, 5u));
    idle_ = std::min(idle_ + 1, 6u);
#ifdef _WIN32
    LARGE_INTEGER due; due.QuadPart = -static_cast<LONGLONG>((ns + 99) / 100);
    if (!SetWaitableTimer(timer_, &due, 0, nullptr, nullptr, FALSE) ||
        WaitForSingleObject(timer_, INFINITE) != WAIT_OBJECT_0)
        throw std::runtime_error("OMS waitable timer failed");
#else
    std::this_thread::sleep_for(std::chrono::nanoseconds(ns));
#endif
    if (interrupted()) return false;
    if (pending()) { idle_ = 0; return true; }
    return false;
}
}
