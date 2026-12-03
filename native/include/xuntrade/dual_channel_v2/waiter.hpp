#pragma once
#include "transport.hpp"

namespace xuntrade::v2 {
// Consumer-side polling only: no producer wake syscalls or new locks on EMS/capture.
class OmsWaiter {
    Mapping& m_;
    std::uint64_t token_;
    unsigned idle_{};
    void* timer_{};
    bool pending() const noexcept;
public:
    OmsWaiter(Mapping&, std::uint64_t token);
    ~OmsWaiter();
    bool wait();
};
}
