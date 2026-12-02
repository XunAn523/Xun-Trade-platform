#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>

namespace xuntrade {

struct JournalChannelConfig {
    std::uint32_t inflight = 256;
    std::uint32_t slot_bytes = 16384;
    std::uint32_t record_limit = 4096;
    std::uint64_t byte_limit = 4 * 1024 * 1024;
    std::uint64_t generation = 1;
};

enum class JournalOutcome : std::uint8_t { durable = 0, unknown = 1, not_written = 2 };

struct JournalRequest {
    std::uint64_t ticket;
    std::uint64_t generation;
    std::uint64_t journal;
    std::uint32_t records;
    // Valid only on the bound writer until complete(). Never a Python buffer.
    std::span<const std::byte> payload;
};

struct JournalCompletion {
    std::uint64_t ticket;
    std::uint64_t generation;
    std::uint64_t journal;
    std::uint64_t first_lsn;
    std::uint64_t last_lsn;
    JournalOutcome outcome;
};

struct JournalChannelStats {
    std::uint32_t inflight, records;
    std::uint64_t bytes;
    std::uint32_t preparing, queued, writing, completed;
    std::uint32_t peak_inflight, peak_records;
    std::uint64_t peak_bytes, arena_bytes;
    bool closing, writer_stopped, closed;
};

// Fixed owner -> writer -> owner. All payload storage is allocated at construction.
// No copy/move, role transfer, second producer, or automatic restart. Destruction
// requires all method calls and the external writer thread to have stopped.
class JournalChannel final {
public:
    explicit JournalChannel(JournalChannelConfig config);
    ~JournalChannel();
    JournalChannel(const JournalChannel&) = delete;
    JournalChannel& operator=(const JournalChannel&) = delete;

    // Owner methods. Failure to admit returns nullopt and changes no ownership.
    std::optional<std::uint64_t> try_submit(std::uint64_t generation, std::uint64_t journal,
                                           std::uint32_t records, std::span<const std::byte> payload);
    std::optional<JournalCompletion> peek_completion(std::uint64_t generation);
    void acknowledge(std::uint64_t generation, std::uint64_t ticket);
    bool wait_completion(std::uint64_t generation, std::chrono::milliseconds timeout);
    void request_close(std::uint64_t generation);
    bool finalize_close(std::uint64_t generation);
    JournalChannelStats stats(std::uint64_t generation) const;
    std::uint64_t next_ticket(std::uint64_t generation) const;

    // Writer binds once on its own thread. Take exactly one request at a time.
    void bind_writer(std::uint64_t generation);
    std::optional<JournalRequest> try_receive(std::uint64_t generation);
    bool complete(std::uint64_t generation, std::uint64_t ticket, JournalOutcome outcome,
                  std::uint64_t first_lsn = 0, std::uint64_t last_lsn = 0);
    bool wait_request(std::uint64_t generation, std::chrono::milliseconds timeout);
    bool writer_should_stop(std::uint64_t generation) const;
    void stop_writer(std::uint64_t generation);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace xuntrade
