#include "xuntrade/dual_channel_v2/persistence.hpp"
#include <algorithm>
#include <cerrno>
#include <stdexcept>
#include <thread>
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <unistd.h>
#endif

namespace xuntrade::v2 {
Capture::Capture(Mapping& m, std::uint64_t token) : m_(m), token_(token) {
    m_.claim(1, token); m_.header().ready.value.fetch_or(2, release);
}
Capture::~Capture() { m_.header().ready.value.fetch_and(~2ULL, release); m_.unclaim(1, token_); }
bool Capture::step(unsigned stop_after) noexcept {
    auto& h = m_.header(); auto source = m_.ring(facts); auto dest = m_.ring(retained);
    auto* p = source.front(); if (!p || p->event_seq > h.published.value.load(acquire)) return false;
    if (p->event_seq <= h.captured.value.load(acquire)) { source.pop(); return true; }
    if (p->event_seq != h.captured.value.load(acquire) + 1) { h.fault.value.fetch_or(integrity, release); return false; }
    // WAL may not consume an unacknowledged retained copy. Thus this tail survives
    // a crash between the ring commit and captured watermark publication.
    auto* last = dest.last();
    if (!last || last->event_seq != p->event_seq) {
        if (!dest.push(*p)) return false;
    }
    if (stop_after == 1) return false;
    h.captured.value.store(p->event_seq, release);
    auto trace = m_.trace(1);
    trace.append(capture_commit, p->event_seq, trace.clock());
    if (stop_after == 2) return false;
    if (!m_.ring(live).push(*p)) h.oms_gap.value.store(p->event_seq, release);
    source.pop(); return true;
}
void Capture::run() noexcept {
    while (!(m_.header().stop.value.load(acquire) & 2)) step();
}

// This file's I/O code runs only in the WAL worker. No EMS/capture call reaches it.
class ColdFile {
#ifdef _WIN32
    HANDLE file_{INVALID_HANDLE_VALUE};
#else
    int file_{-1};
#endif
public:
    ColdFile(const std::filesystem::path& path, bool create, bool exclusive = false) {
#ifdef _WIN32
        file_ = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, exclusive ? 0 : FILE_SHARE_READ | FILE_SHARE_WRITE,
                            nullptr, exclusive ? OPEN_ALWAYS : (create ? CREATE_NEW : OPEN_EXISTING), FILE_ATTRIBUTE_NORMAL, nullptr);
        if (file_ == INVALID_HANDLE_VALUE) throw std::runtime_error("WAL file open failed");
#else
        file_ = ::open(path.c_str(), O_RDWR | (exclusive ? O_CREAT : (create ? O_CREAT | O_EXCL : 0)), 0600);
        if (file_ < 0) throw std::runtime_error("WAL file open failed");
        if (exclusive && flock(file_, LOCK_EX | LOCK_NB)) {
            ::close(file_); file_ = -1; throw std::runtime_error("WAL directory already owned");
        }
#endif
    }
    ~ColdFile() {
#ifdef _WIN32
        if (file_ != INVALID_HANDLE_VALUE) CloseHandle(file_);
#else
        if (file_ >= 0) ::close(file_);
#endif
    }
    void resize(std::uint64_t bytes) {
#ifdef _WIN32
        LARGE_INTEGER offset; offset.QuadPart = static_cast<LONGLONG>(bytes);
        if (!SetFilePointerEx(file_, offset, nullptr, FILE_BEGIN) || !SetEndOfFile(file_)) throw std::runtime_error("WAL allocation failed");
#else
        if (ftruncate(file_, static_cast<off_t>(bytes))) throw std::runtime_error("WAL allocation failed");
#endif
    }
    void write(std::uint64_t offset, const void* data, std::size_t bytes) {
        const auto* p = static_cast<const std::uint8_t*>(data);
        while (bytes) {
#ifdef _WIN32
            LARGE_INTEGER at; at.QuadPart = static_cast<LONGLONG>(offset); DWORD done{};
            if (!SetFilePointerEx(file_, at, nullptr, FILE_BEGIN) ||
                !WriteFile(file_, p, static_cast<DWORD>(bytes), &done, nullptr) || !done) throw std::runtime_error("WAL write failed");
#else
            auto done = pwrite(file_, p, bytes, static_cast<off_t>(offset));
            if (done < 0 && errno == EINTR) continue;
            if (done <= 0) throw std::runtime_error("WAL write failed");
#endif
            p += done; offset += done; bytes -= done;
        }
    }
    bool read(std::uint64_t offset, void* data, std::size_t bytes) {
        auto* p = static_cast<std::uint8_t*>(data);
        while (bytes) {
#ifdef _WIN32
            LARGE_INTEGER at; at.QuadPart = static_cast<LONGLONG>(offset); DWORD done{};
            if (!SetFilePointerEx(file_, at, nullptr, FILE_BEGIN) || !ReadFile(file_, p, static_cast<DWORD>(bytes), &done, nullptr) || !done) return false;
#else
            auto done = pread(file_, p, bytes, static_cast<off_t>(offset));
            if (done < 0 && errno == EINTR) continue;
            if (done <= 0) return false;
#endif
            p += done; offset += done; bytes -= done;
        }
        return true;
    }
    void flush() {
#ifdef _WIN32
        if (!FlushFileBuffers(file_)) throw std::runtime_error("WAL flush failed");
#else
        if (fsync(file_)) throw std::runtime_error("WAL flush failed");
#endif
    }
};
std::filesystem::path Wal::segment_path(std::uint64_t index) const {
    return root_ / ("segment-" + std::to_string(index) + ".v2wal");
}
Frame Wal::marker(std::uint64_t seq, std::uint64_t timestamp) const noexcept {
    Frame b{}; std::memcpy(b.data(), "XTDCWAL2", 8); put(b, 8, 2, 4); put(b, 12, 512, 4);
    put(b, 16, commit_counter_); put(b, 32, m_.header().settings.account);
    put(b, 40, m_.header().settings.generation); put(b, 48, m_.header().settings.epoch);
    put(b, 56, seq); put(b, 64, c_.segment_frames); put(b, 72, c_.max_segments); put(b, 80, timestamp);
    put(b, 508, crc32(b), 4); return b;
}
void Wal::prepare() {
    std::filesystem::create_directories(root_);
    lease_ = std::make_unique<ColdFile>(root_ / "writer.lock", false, true);
    auto path = root_ / "commit.v2";
    if (!std::filesystem::exists(path)) {
        for (const auto& entry : std::filesystem::directory_iterator(root_))
            if (entry.path().filename() != "writer.lock") throw std::runtime_error("partial WAL setup requires offline review");
        for (unsigned i = 0; i < c_.max_segments; ++i) {
            ColdFile f(segment_path(i), true); f.resize(std::uint64_t(c_.segment_frames) * frame_size); f.flush();
        }
        marker_ = std::make_unique<ColdFile>(path, true); marker_->resize(2 * frame_size);
        auto initial = marker(0, 0); marker_->write(0, initial.data(), initial.size()); marker_->flush();
#ifndef _WIN32
        int dir = ::open(root_.c_str(), O_RDONLY | O_DIRECTORY);
        if (dir < 0) throw std::runtime_error("WAL directory open failed");
        auto result = fsync(dir); ::close(dir);
        if (result) throw std::runtime_error("WAL directory flush failed");
#endif
    } else {
        marker_ = std::make_unique<ColdFile>(path, false);
        Frame best{}; bool found = false;
        for (unsigned slot = 0; slot < 2; ++slot) {
            Frame b{};
            if (!marker_->read(slot * frame_size, b.data(), b.size()) || std::memcmp(b.data(), "XTDCWAL2", 8) ||
                get(b, 8, 4) != 2 || get(b, 12, 4) != 512 || get(b, 508, 4) != crc32(b)) continue;
            if (!found || get(b, 16) > get(best, 16)) { best = b; found = true; }
        }
        if (!found || get(best, 32) != m_.header().settings.account || get(best, 40) != m_.header().settings.generation ||
            get(best, 48) != m_.header().settings.epoch || get(best, 64) != c_.segment_frames || get(best, 72) != c_.max_segments ||
            get(best, 56) != m_.header().durable.value.load(acquire))
            throw std::runtime_error("WAL recovery/identity requires offline review");
        commit_counter_ = get(best, 16);
        // Startup validation is cold and bounded by the configured disk budget.
        for (std::uint64_t seq = 1; seq <= get(best, 56); ++seq) {
            auto segment = (seq - 1) / c_.segment_frames;
            if (segment != open_segment_) { data_ = std::make_unique<ColdFile>(segment_path(segment), false); open_segment_ = segment; }
            Frame b; Event e;
            if (!data_->read(((seq - 1) % c_.segment_frames) * frame_size, b.data(), b.size()) || !decode(b, e) ||
                e.event_seq != seq || e.account != get(best, 32) || e.generation != get(best, 40) || e.epoch != get(best, 48))
                throw std::runtime_error("WAL committed prefix corrupted");
        }
    }
}
Wal::Wal(Mapping& m, std::filesystem::path path, WalSettings c, std::uint64_t token, bool diagnose)
    : m_(m), root_(std::move(path)), c_(c), diagnose_(diagnose && m.trace(2).enabled()), token_(token) {
    if (!c.batch_bytes || c.batch_bytes > 1048576 || c.batch_bytes % 512 || !c.batch_ns || c.batch_ns > 1000000000 ||
        !c.segment_frames || c.segment_frames > 1048576 || !c.max_segments || c.max_segments > 65536)
        throw std::invalid_argument("invalid WAL limits");
    batch_.resize(c.batch_bytes / frame_size);
    m_.claim(2, token_);
    try { prepare(); } catch (...) { m_.unclaim(2, token_); throw; }
    m_.header().ready.value.fetch_or(4, release);
}
Wal::~Wal() { m_.header().ready.value.fetch_and(~4ULL, release); m_.unclaim(2, token_); }
bool Wal::step(bool force, unsigned fault) {
    auto& h = m_.header(); auto queue = m_.ring(retained);
    if (h.fault.value.load(acquire) & (wal_failure | capacity_exhausted)) return false;
    auto durable = h.durable.value.load(acquire);
    while (queue.front() && queue.front()->event_seq <= durable) queue.pop(); // Ack-before-reclaim crash.
    auto* first = queue.front(); if (!first || first->event_seq > h.captured.value.load(acquire)) return false;
    try {
        if (first->event_seq != durable + 1) throw std::runtime_error("WAL sequence gap");
        auto segment = durable / c_.segment_frames;
        if (segment >= c_.max_segments) { h.fault.value.fetch_or(capacity_exhausted, release); return false; }
        auto limit = std::min<std::size_t>(batch_.size(), c_.segment_frames - durable % c_.segment_frames);
        std::size_t count = 0; std::uint64_t last_timestamp = 0;
        auto clock = [&]() noexcept { return diagnose_ ? monotonic_ns() : 0; };
        auto start = clock();
        auto cpu_start = diagnose_ ? thread_cpu_ns() : 0;
        auto begin_stage = [&]() noexcept {
            start = clock(); cpu_start = diagnose_ ? thread_cpu_ns() : 0;
        };
        for (; count < limit; ++count) {
            auto* e = queue.at(count);
            if (!e || e->event_seq > h.captured.value.load(acquire)) break;
            if (e->event_seq != durable + count + 1 || e->account != h.settings.account || e->generation != h.settings.generation || e->epoch != h.settings.epoch)
                throw std::runtime_error("WAL fact identity/sequence mismatch");
            batch_[count] = encode(*e); last_timestamp = e->timestamp_ns;
        }
        auto now = monotonic_ns(); if (!first_pending_) first_pending_ = now;
        if (!force && count < limit && now - first_pending_ < c_.batch_ns) return false;
        auto detail = [&](unsigned stage, std::uint64_t begin) noexcept {
            if (diagnose_) {
                auto end = monotonic_ns(); auto cpu_end = thread_cpu_ns();
                auto cpu = cpu_start == UINT64_MAX || cpu_end == UINT64_MAX || cpu_end < cpu_start
                    ? UINT64_MAX : cpu_end - cpu_start;
                m_.trace(2).append(stage, durable + count, end, begin, count);
                m_.trace(2).append(stage + 5, durable + count, end, cpu, count);
            }
        };
        detail(wal_encode, start); // Final encoding pass only; earlier pending passes are excluded.
        begin_stage();
        if (segment != open_segment_) { data_ = std::make_unique<ColdFile>(segment_path(segment), false); open_segment_ = segment; }
        if (fault == 1) throw std::runtime_error("injected write failure");
        data_->write((durable % c_.segment_frames) * frame_size, batch_.data(), count * frame_size);
        detail(wal_write, start);
        if (fault == 2) throw std::runtime_error("injected data flush failure");
        begin_stage();
        data_->flush();
        detail(wal_data_flush, start);
        begin_stage();
        ++commit_counter_; auto commit = marker(durable + count, last_timestamp);
        marker_->write((commit_counter_ % 2) * frame_size, commit.data(), commit.size());
        detail(wal_marker_write, start);
        if (fault == 3) throw std::runtime_error("injected commit flush failure");
        begin_stage();
        marker_->flush();
        detail(wal_marker_flush, start);
        if (fault == 4) throw std::runtime_error("injected crash after flush before RAM ack");
        h.durable_timestamp_ns.value.store(last_timestamp, release);
        h.durable.value.store(durable + count, release);
        auto trace = m_.trace(2);
        trace.append(durable_batch, durable + count, trace.clock(), durable + 1);
        for (std::size_t i = 0; i < count; ++i) queue.pop();
        first_pending_ = 0; return true;
    } catch (...) { h.fault.value.fetch_or(wal_failure, release); throw; }
}
void Wal::run() {
    while (!(m_.header().stop.value.load(acquire) & 4)) {
        if (m_.header().pause.value.load(acquire) & 4) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1)); continue;
        }
        if (!step()) std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
    while (step(true)) {}
}
}
