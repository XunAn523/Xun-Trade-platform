// Offline ETW decoder for a short, single-group EMS run. Raw QPC ticks only.
// Filter out unrelated thread ids, stack data, routine addresses and process information.
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#include <evntrace.h>
#include <evntcons.h>
#include <array>
#include <charconv>
#include <climits>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace {
constexpr GUID threads{0x3d6fa8d1,0xfe05,0x11d0,{0x9d,0xda,0x00,0xc0,0x4f,0xd7,0xba,0x7c}};
constexpr GUID perf{0xce1dbfb4,0x137e,0x4da6,{0x87,0xb0,0x3f,0x59,0xaa,0x10,0x2c,0xbc}};
constexpr GUID images{0x2cb15d1d,0x5fc1,0x11d2,{0xab,0xe1,0x00,0xa0,0xc9,0x11,0xf5,0x18}};
constexpr unsigned load = 10, unload = 2, rundown_start = 3, rundown_end = 4;
using Address = std::uint64_t;
using Tick = long long;
struct Image {
    Address base, size;
    Tick time;
    unsigned op;
    std::string name;
};
struct Row {
    Tick start, end;
    Address routine;
    unsigned cpu, op, tid;
    int direction;
};
std::vector<Row> rows;
std::vector<Image> modules;

template<class T>
T field(const void* p, size_t offset) {
    T value{};
    std::memcpy(&value, static_cast<const unsigned char*>(p) + offset, sizeof(value));
    return value;
}

bool kernel(Address p) { return (p >> 48) == 0xffff; }

// Accept only a terminated UTF-16 path with an ASCII filename safe for CSV.
std::string filename(const void* data, size_t bytes) {
    constexpr size_t path = 56; // x64 Image_Load v2/v3
    size_t begin = path, end = path;
    for (; end + 2 <= bytes; end += 2) {
        auto c = field<char16_t>(data, end);
        if (!c) break;
        if (c == u'\\' || c == u'/') begin = end + 2;
    }
    if (end + 2 > bytes || end - begin <= 8 || end - begin > 256) return {};
    std::string name;
    for (; begin < end; begin += 2) {
        auto c = field<char16_t>(data, begin);
        if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
        if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' ||
              (!name.empty() && (c == '-' || c == '.')))) return {};
        name.push_back(static_cast<char>(c));
    }
    if (!(name.ends_with(".sys") || name.ends_with(".exe") || name.ends_with(".dll"))) return {};
    return name;
}

void observe(const EVENT_RECORD& r) {
    const auto& e = r.EventHeader;
    auto op = e.EventDescriptor.Opcode;
    if (op != load && op != unload && op != rundown_start && op != rundown_end) return;
    if (!(e.Flags & EVENT_HEADER_FLAG_64_BIT_HEADER) || r.UserDataLength < 16) return;
    auto base = field<Address>(r.UserData, 0);
    auto size = field<Address>(r.UserData, 8);
    if (!kernel(base) || !size || size > UINT64_MAX - base) return;
    auto version = e.EventDescriptor.Version;
    modules.push_back({base, size, e.TimeStamp.QuadPart, op,
                       version == 2 || version == 3 ? filename(r.UserData, r.UserDataLength) : ""});
}

// Short captures only. Discard ambiguous overlaps, reused ranges and repeat lifetimes.
// Rundown events describe a snapshot, not a load/unload at the snapshot timestamp.
struct Lifetime {
    const Image* image{};
    Tick from{}, to{LLONG_MAX};
    const char* label(Tick start, Tick end) const {
        return image && start > from && end < to ? image->name.c_str() : "unknown";
    }
};
Lifetime resolve(Address p, const std::vector<Image>& records) {
    Lifetime life;
    bool present_at_start{}, present_at_end{};
    if (!kernel(p)) return {};
    for (const auto& m : records) {
        if (p < m.base || p - m.base >= m.size) continue;
        if (m.time <= 0 || m.name.empty()) return {};
        if (life.image && (life.image->base != m.base || life.image->size != m.size ||
                           life.image->name != m.name)) return {};
        life.image = &m;
        if (m.op == load) {
            if (life.from) return {};
            life.from = m.time;
        } else if (m.op == unload) {
            if (life.to != LLONG_MAX) return {};
            life.to = m.time;
        } else if (m.op == rundown_start) present_at_start = true;
        else if (m.op == rundown_end) present_at_end = true;
    }
    if (life.from >= life.to || (life.from && present_at_start) ||
        (life.to != LLONG_MAX && present_at_end)) return {};
    return life;
}

void emit() {
    // The end-of-trace image rundown can arrive after the last timed interrupt.
    std::unordered_map<Address, Lifetime> cache;
    std::puts("start,end,cpu,op,tid,direction,module");
    for (const auto& r : rows) {
        const char* name = "unknown";
        if (r.routine) {
            auto [it, inserted] = cache.try_emplace(r.routine);
            if (inserted) it->second = resolve(r.routine, modules);
            name = it->second.label(r.start, r.end);
        }
        std::printf("%lld,%lld,%u,%u,%u,%d,%s\n", r.start, r.end, r.cpu, r.op, r.tid, r.direction, name);
    }
}

bool self_test() {
    constexpr Address base = 0xffff800000010000ULL;
    std::array<unsigned char, 192> data{};
    constexpr char16_t safe[] = u"\\SystemRoot\\drivers\\Demo.SYS";
    std::memcpy(data.data() + 56, safe, sizeof(safe));
    if (filename(data.data(), data.size()) != "demo.sys" ||
        !filename(data.data(), 56 + sizeof(safe) - 2).empty()) return false;
    constexpr char16_t unsafe[] = u"bad,file.sys";
    std::memcpy(data.data() + 56, unsafe, sizeof(unsafe));
    if (!filename(data.data(), data.size()).empty()) return false;
    std::vector<Image> test{{base, 128, 10, load, "demo.sys"}, {base, 128, 90, unload, "demo.sys"}};
    auto life = resolve(base + 127, test);
    if (std::string_view(life.label(11, 89)) != "demo.sys" ||
        std::string_view(life.label(10, 11)) != "unknown" ||
        std::string_view(life.label(80, 90)) != "unknown" ||
        resolve(base + 128, test).image || resolve(base - 1, test).image ||
        resolve(base, {}).image) return false;
    test.push_back({base + 8, 8, 20, load, "other.sys"});
    if (resolve(base + 8, test).image) return false;
    test = {{base, 128, 100, rundown_end, "demo.sys"}};
    if (std::string_view(resolve(base, test).label(1, 90)) != "demo.sys") return false;
    test.push_back({base, 128, 60, unload, "demo.sys"});
    return !resolve(base, test).image;
}

std::unordered_set<unsigned> tids;
std::array<unsigned, 256> counts{}, switches{};
long long first{}, last{};
unsigned invalid{};
void WINAPI event(PEVENT_RECORD r) try {
    const auto& e = r->EventHeader;
    auto op = e.EventDescriptor.Opcode;
    if (e.ProviderId == images) { observe(*r); return; }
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
                rows.push_back({end, end, 0, cpu, op, ids[i], i ? -1 : 1});
    } else {
        long long start{};
        std::memcpy(&start, r->UserData, sizeof(start));
        if (start < 0 || start > end) { ++invalid; return; }
        const bool supported = e.EventDescriptor.Version == 2 && (e.Flags & EVENT_HEADER_FLAG_64_BIT_HEADER)
                               && r->UserDataLength == (op == 67 ? 20 : 16);
        const auto routine = supported ? field<Address>(r->UserData, 8) : 0;
        rows.push_back({start, end, routine, cpu, op, 0, 0});
    }
} catch (...) { ++invalid; }
}
int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--self-test") return self_test() ? 0 : 1;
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
    auto status = ProcessTrace(&trace, 1, nullptr, nullptr);
    CloseTrace(trace);
    const auto& h = log.LogfileHeader;
    const bool valid = !status && !h.EventsLost && !h.BuffersLost && !invalid && counts[36] &&
                       counts[67] && h.ReservedFlags == 1;
    if (valid) emit();
    std::fprintf(stderr, "status=%lu clock=%lu frequency=%lld events_lost=%lu buffers_lost=%lu invalid=%u "
                         "first=%lld last=%lld cswitch=%u threaded=%u isr=%u dpc=%u timer=%u\n",
                 status, h.ReservedFlags, h.PerfFreq.QuadPart, h.EventsLost, h.BuffersLost, invalid,
                 first, last, counts[36], counts[66], counts[67], counts[68], counts[69]);
    for (unsigned i = 0; i < switches.size(); ++i)
        if (switches[i]) std::fprintf(stderr, "switches_%u=%u ", i, switches[i]);
    std::fputc('\n', stderr);
    return !valid || std::fflush(stdout) || std::ferror(stdout) ? 1 : 0;
}
#endif
