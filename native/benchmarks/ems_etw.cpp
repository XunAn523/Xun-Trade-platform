// Offline ETW decoder for a short, single-group EMS run. Raw QPC ticks only.
// Filter out unrelated thread ids, stack data, routine addresses and process information.
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#include <evntrace.h>
#include <evntcons.h>
#include <array>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string_view>
#include <unordered_set>

namespace {
constexpr GUID threads{0x3d6fa8d1,0xfe05,0x11d0,{0x9d,0xda,0x00,0xc0,0x4f,0xd7,0xba,0x7c}};
constexpr GUID perf{0xce1dbfb4,0x137e,0x4da6,{0x87,0xb0,0x3f,0x59,0xaa,0x10,0x2c,0xbc}};
std::unordered_set<unsigned> tids;
std::array<unsigned, 256> counts{}, switches{};
long long first{}, last{};
unsigned invalid{};
void WINAPI event(PEVENT_RECORD r) {
    const auto& e = r->EventHeader;
    auto op = e.EventDescriptor.Opcode;
    auto end = e.TimeStamp.QuadPart;
    const auto cpu = static_cast<unsigned>(r->BufferContext.ProcessorNumber);
    if (!((e.ProviderId == threads && op == 36) || (e.ProviderId == perf && op >= 66 && op <= 69))) return;
    if (r->UserDataLength < 8) { ++invalid; return; }
    if (!first || end < first) first = end;
    if (end > last) last = end;
    ++counts[op];
    if (op == 36) {
        ++switches[cpu];
        std::array<unsigned, 2> ids{};
        std::memcpy(ids.data(), r->UserData, sizeof(ids));
        for (unsigned i = 0; i < 2; ++i)
            if (tids.contains(ids[i]))
                std::printf("%lld,%lld,%u,%u,%u,%d\n", end, end, cpu, op, ids[i], i ? -1 : 1);
    } else {
        long long start{};
        std::memcpy(&start, r->UserData, sizeof(start));
        if (start < 0 || start > end) { ++invalid; return; }
        std::printf("%lld,%lld,%u,%u,0,0\n", start, end, cpu, op);
    }
}
}
int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: ems_etw trace.etl tid [tid ...]\n"); return 2; }
    for (int i = 2; i < argc; ++i) {
        unsigned id{};
        const std::string_view arg(argv[i]);
        const auto end = arg.data() + arg.size();
        auto [p, err] = std::from_chars(arg.data(), end, id);
        if (err != std::errc{} || p != end || !id) return 2;
        tids.insert(id);
    }
    EVENT_TRACE_LOGFILEA log{};
    log.LogFileName = argv[1];
    log.ProcessTraceMode = PROCESS_TRACE_MODE_EVENT_RECORD | PROCESS_TRACE_MODE_RAW_TIMESTAMP;
    log.EventRecordCallback = event;
    auto trace = OpenTraceA(&log);
    if (trace == INVALID_PROCESSTRACE_HANDLE) {
        std::fprintf(stderr, "OpenTrace error %lu\n", GetLastError()); return 1;
    }
    std::puts("start,end,cpu,op,tid,direction");
    auto status = ProcessTrace(&trace, 1, nullptr, nullptr);
    CloseTrace(trace);
    const auto& h = log.LogfileHeader;
    std::fprintf(stderr, "status=%lu clock=%lu frequency=%lld events_lost=%lu buffers_lost=%lu invalid=%u "
                         "first=%lld last=%lld cswitch=%u threaded=%u isr=%u dpc=%u timer=%u\n",
                 status, h.ReservedFlags, h.PerfFreq.QuadPart, h.EventsLost, h.BuffersLost, invalid,
                 first, last, counts[36], counts[66], counts[67], counts[68], counts[69]);
    for (unsigned i = 0; i < switches.size(); ++i)
        if (switches[i]) std::fprintf(stderr, "switches_%u=%u ", i, switches[i]);
    std::fputc('\n', stderr);
    return status || h.EventsLost || h.BuffersLost || invalid || !counts[36] || !counts[67] ||
           h.ReservedFlags != 1 || std::fflush(stdout) || std::ferror(stdout) ? 1 : 0;
}
#endif
