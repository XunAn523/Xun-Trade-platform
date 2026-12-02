#include "xuntrade/journal_channel.hpp"

#include <array>
#include <atomic>
#include <cstring>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

using namespace xuntrade;
using namespace std::chrono_literals;
static_assert(__cplusplus == 202002L);

namespace {
void require(bool ok, const char* message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F&& action) {
    bool rejected = false;
    try { action(); } catch (const std::exception&) { rejected = true; }
    require(rejected, "invalid operation was accepted");
}
void credits(JournalChannel& channel, unsigned count) {
    const auto s = channel.stats(1);
    require(s.inflight == count, "inflight mismatch");
    require(s.preparing + s.queued + s.writing + s.completed == count, "phase conservation");
}

void limits() {
    for (const auto cfg : std::array<JournalChannelConfig, 7>{
        JournalChannelConfig{0, 8, 2, 16, 1}, {4097, 8, 2, 16, 1}, {1, 0, 2, 16, 1},
        {1, 8, 0, 16, 1}, {1, 8, 2, 0, 1}, {1, 8, 2, 16, 0}, {4096, 1048576, 1, 1, 1}})
        rejects([&] { JournalChannel c(cfg); });
    JournalChannel c({2, 8, 2, 12, 1});
    std::array<std::byte, 9> large{};
    require(!c.try_submit(1, 1, 1, large), "oversized slot accepted");
    require(!c.try_submit(1, 1, 3, std::span(large).first(4)), "oversized records accepted");
    rejects([&] { c.try_submit(0, 1, 1, std::span(large).first(4)); });
    rejects([&] { c.try_submit(1, 0, 1, std::span(large).first(4)); });
    rejects([&] { c.bind_writer(1); });
    credits(c, 0);
    c.request_close(1);
    require(c.finalize_close(1), "fresh close failed");
    rejects([&] { c.try_submit(1, 1, 1, std::span(large).first(4)); });
}

void ownership_and_paused_completion() {
    JournalChannel c({2, 8, 2, 16, 1});
    std::array<std::byte, 8> payload{};
    payload[0] = std::byte{42};
    auto first = c.try_submit(1, 7, 1, payload);
    payload[0] = std::byte{43};
    auto second = c.try_submit(1, 8, 1, payload);
    require(first == 1 && second == 2, "ticket order");
    require(!c.try_submit(1, 9, 1, payload), "full request queue admitted");
    credits(c, 2);
    std::atomic<bool> bound{false}, proceed{false}, written{false}, stop{false};
    std::exception_ptr error;
    std::jthread writer([&] {
        try {
            c.bind_writer(1);
            bound.store(true, std::memory_order_release);
            while (!proceed.load(std::memory_order_acquire)) std::this_thread::yield();
            for (unsigned i = 0; i != 2; ++i) {
                const auto r = c.try_receive(1);
                require(r && r->ticket == i + 1 && r->journal == i + 7, "request identity");
                require(r->payload.size() == 8 && r->payload[0] == std::byte(42 + i), "payload snapshot");
                rejects([&] { c.try_receive(1); });
                rejects([&] { c.complete(1, 99, JournalOutcome::durable, 1, 1); });
                rejects([&] { c.complete(1, r->ticket, JournalOutcome::durable, 0, 0); });
                require(c.complete(1, r->ticket, JournalOutcome::durable, 10 + i, 10 + i), "completion capacity");
                rejects([&] { c.complete(1, r->ticket, JournalOutcome::durable, 10 + i, 10 + i); });
            }
            written.store(true, std::memory_order_release);
            while (!stop.load(std::memory_order_acquire)) std::this_thread::yield();
            require(c.writer_should_stop(1), "writer cannot stop");
            c.stop_writer(1);
            rejects([&] { c.try_receive(1); });
        } catch (...) { error = std::current_exception(); written.store(true); bound.store(true); }
    });
    while (!bound.load(std::memory_order_acquire)) std::this_thread::yield();
    // Distinct third thread cannot steal either role, even with correct generation.
    std::jthread intruder([&] {
        rejects([&] { c.bind_writer(1); });
        rejects([&] { c.try_receive(1); });
        rejects([&] { c.try_submit(1, 1, 1, payload); });
    });
    intruder.join();
    proceed.store(true, std::memory_order_release);
    while (!written.load(std::memory_order_acquire)) std::this_thread::yield();
    credits(c, 2);
    require(c.stats(1).completed == 2, "completion queue not full");
    require(!c.try_submit(1, 9, 1, payload), "unconsumed completion released credit");
    auto result = c.peek_completion(1);
    require(result && result->journal == 7, "peek mismatch");
    credits(c, 2);
    rejects([&] { c.acknowledge(2, 1); });
    rejects([&] { c.acknowledge(1, 2); });
    c.acknowledge(1, 1);
    credits(c, 1);
    c.request_close(1);
    require(!c.finalize_close(1), "closed with pending completion");
    c.acknowledge(1, 2);
    stop.store(true, std::memory_order_release);
    writer.join();
    if (error) std::rethrow_exception(error);
    require(c.finalize_close(1), "drained close failed");
    auto s = c.stats(1);
    require(s.inflight == 0 && s.records == 0 && s.bytes == 0 && s.closed, "final credits");
}

void many_wraps(unsigned capacity, unsigned count) {
    JournalChannel c({capacity, 64, capacity * 2, capacity * 64, 1});
    std::exception_ptr error;
    std::atomic<bool> failed{false};
    std::jthread writer([&] {
        try {
            c.bind_writer(1);
            std::uint64_t expected = 1;
            for (;;) {
                auto r = c.try_receive(1);
                if (r) {
                    require(r->ticket == expected, "writer FIFO");
                    std::uint64_t value = 0;
                    std::memcpy(&value, r->payload.data(), sizeof(value));
                    require(value == expected && r->payload.size() == 64, "wrapped payload corrupted");
                    require(c.complete(1, expected, JournalOutcome::durable, expected * 2 - 1, expected * 2), "completion stalled");
                    ++expected;
                } else {
                    if (c.writer_should_stop(1)) break;
                    c.wait_request(1, 10ms);
                }
            }
            require(expected == count + 1, "writer lost request");
            c.stop_writer(1);
        } catch (...) { error = std::current_exception(); failed.store(true, std::memory_order_release); }
    });
    unsigned submitted = 0, completed = 0;
    while (completed != count) {
        require(!failed.load(std::memory_order_acquire), "writer failed during stress");
        if (submitted != count) {
            std::array<std::byte, 64> bytes{};
            const std::uint64_t value = submitted + 1;
            std::memcpy(bytes.data(), &value, sizeof(value));
            if (c.try_submit(1, 1, 2, bytes)) ++submitted;
        }
        if (auto result = c.peek_completion(1)) {
            require(result->ticket == completed + 1, "completion FIFO");
            c.acknowledge(1, result->ticket);
            ++completed;
        } else c.wait_completion(1, 1ms);
        auto s = c.stats(1);
        require(s.preparing + s.queued + s.writing + s.completed == s.inflight && s.inflight <= capacity, "stress credit conservation");
    }
    c.request_close(1);
    writer.join();
    if (error) std::rethrow_exception(error);
    require(c.finalize_close(1), "stress close failed");
    credits(c, 0);
}

void close_wakes_sleeping_writer() {
    JournalChannel c({1, 8, 1, 8, 1});
    std::atomic<bool> ready{false};
    std::exception_ptr error;
    std::jthread writer([&] {
        try {
            c.bind_writer(1);
            ready.store(true, std::memory_order_release);
            require(!c.wait_request(1, 5000ms), "empty close has request");
            c.stop_writer(1);
        } catch (...) { error = std::current_exception(); ready.store(true); }
    });
    while (!ready.load(std::memory_order_acquire)) std::this_thread::yield();
    const auto start = std::chrono::steady_clock::now();
    c.request_close(1);
    writer.join();
    if (error) std::rethrow_exception(error);
    require(std::chrono::steady_clock::now() - start < 2s, "close lost wakeup");
    require(c.finalize_close(1), "empty writer close failed");
}

void independent_credit_dimensions_and_failures() {
    for (bool by_records : {false, true}) {
        JournalChannel c({4, 8, by_records ? 1U : 4U, by_records ? 32U : 8U, 1});
        std::array<std::byte, 8> bytes{};
        require(c.try_submit(1, 1, 1, bytes) == 1, "first quota admission");
        require(!c.try_submit(1, 1, 1, bytes), "records/bytes not enforced independently");
        credits(c, 1);
        c.request_close(1);
        std::exception_ptr error;
        std::jthread writer([&] {
            try {
                c.bind_writer(1);
                auto r = c.try_receive(1);
                require(r && r->ticket == 1, "quota request lost");
                rejects([&] { c.stop_writer(1); });
                rejects([&] { c.complete(1, 1, JournalOutcome::unknown, 1, 1); });
                rejects([&] { c.complete(2, 1, JournalOutcome::unknown); });
                require(c.complete(1, 1, by_records ? JournalOutcome::unknown : JournalOutcome::not_written), "failed completion lost");
                c.stop_writer(1);
            } catch (...) { error = std::current_exception(); }
        });
        writer.join();
        if (error) std::rethrow_exception(error);
        auto result = c.peek_completion(1);
        require(result && result->outcome == (by_records ? JournalOutcome::unknown : JournalOutcome::not_written), "failure outcome changed");
        require(!c.finalize_close(1), "unknown result released before ack");
        c.acknowledge(1, 1);
        require(c.finalize_close(1), "failed completion close failed");
        require(c.stats(1).bytes == 0 && c.stats(1).records == 0, "failed completion quota leaked");
    }
}
}

int main() {
    try {
        limits();
        ownership_and_paused_completion();
        independent_credit_dimensions_and_failures();
        many_wraps(1, 20000);
        many_wraps(7, 50000);
        for (int i = 0; i < 100; ++i) close_wakes_sleeping_writer();
        std::cout << "S03 limits, ownership, credits, 70000 round trips, and 100 close races passed\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
