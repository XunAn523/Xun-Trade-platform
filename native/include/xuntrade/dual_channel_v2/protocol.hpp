#pragma once
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace xuntrade::v2 {
static_assert(__cplusplus == 202002L);
constexpr std::size_t frame_size = 512;
using Frame = std::array<std::uint8_t, frame_size>;
enum class Kind : std::uint32_t {
    new_order = 1, cancel = 2, grant = 3, fence = 4,
    intent = 10, sdk_accepted = 11, sdk_rejected = 12, unknown = 13,
    callback = 14, control = 15, refused = 16
};
enum class Status : std::uint32_t {
    received_in_memory = 0, working = 1, partial = 2, filled = 3,
    canceled = 4, rejected = 5
};
// POD in memory, explicitly encoded on disk. Never persist sizeof(Event).
struct Event {
    Kind kind{};
    std::uint32_t flags{}, side{}, status{};
    std::uint64_t account{}, generation{}, epoch{}, event_seq{}, producer{}, command_seq{},
        reference_seq{}, deadline_ns{}, timestamp_ns{}, sdk_seq{}, grant_seq{}, grant_id{}, lease_ns{};
    std::int64_t price{}, quantity{}, cumulative{}, hold{}, quota{};
    std::array<char, 32> symbol{};
    std::array<char, 64> native_id{};
    std::array<char, 96> reason{};
    std::uint64_t sdk_source{}, reference_producer{};
    std::int64_t executed_value{}, fees{};
    std::array<char, 64> trade_id{};
    std::int64_t vendor_code{};
    // All protocol fields (including fixed-array tails), never object padding.
    bool operator==(const Event&) const noexcept = default;
};
static_assert(std::is_trivially_copyable_v<Event>);
inline std::uint32_t crc32(const Frame& b) noexcept {
    std::uint32_t c = ~0u;
    for (std::size_t i = 0; i < 508; ++i) {
        c ^= b[i];
        for (int j = 0; j < 8; ++j) c = (c >> 1) ^ (0xedb88320u & (0u - (c & 1u)));
    }
    return ~c;
}
inline void put(Frame& b, std::size_t at, std::uint64_t n, std::size_t width = 8) noexcept {
    for (std::size_t i = 0; i < width; ++i) b[at + i] = static_cast<std::uint8_t>(n >> (8 * i));
}
inline std::uint64_t get(const Frame& b, std::size_t at, std::size_t width = 8) noexcept {
    std::uint64_t n = 0;
    for (std::size_t i = 0; i < width; ++i) n |= std::uint64_t(b[at + i]) << (8 * i);
    return n;
}
inline bool valid_kind(std::uint64_t k) noexcept { return (k >= 1 && k <= 4) || (k >= 10 && k <= 16); }
inline Frame encode(const Event& e) noexcept {
    Frame b{};
    std::memcpy(b.data(), "XTDCV2\0", 8);
    put(b, 8, 2, 4); put(b, 12, frame_size, 4);
    put(b, 16, static_cast<std::uint32_t>(e.kind), 4);
    put(b, 20, e.flags, 4); put(b, 24, e.side, 4); put(b, 28, e.status, 4);
    const std::uint64_t numbers[] = {e.account, e.generation, e.epoch, e.event_seq,
        e.producer, e.command_seq, e.reference_seq, e.deadline_ns, e.timestamp_ns,
        e.sdk_seq, e.grant_seq, e.grant_id, e.lease_ns};
    for (std::size_t i = 0; i < 13; ++i) put(b, 32 + 8 * i, numbers[i]);
    const std::int64_t signed_numbers[] = {e.price, e.quantity, e.cumulative, e.hold, e.quota};
    for (std::size_t i = 0; i < 5; ++i) put(b, 136 + 8 * i, std::bit_cast<std::uint64_t>(signed_numbers[i]));
    std::memcpy(b.data() + 176, e.symbol.data(), e.symbol.size());
    std::memcpy(b.data() + 208, e.native_id.data(), e.native_id.size());
    std::memcpy(b.data() + 272, e.reason.data(), e.reason.size());
    put(b, 368, e.sdk_source); put(b, 376, e.reference_producer);
    put(b, 384, std::bit_cast<std::uint64_t>(e.executed_value));
    put(b, 392, std::bit_cast<std::uint64_t>(e.fees));
    std::memcpy(b.data() + 400, e.trade_id.data(), e.trade_id.size());
    put(b, 464, std::bit_cast<std::uint64_t>(e.vendor_code));
    put(b, 508, crc32(b), 4);
    return b;
}
inline bool decode(const Frame& b, Event& e) noexcept {
    if (std::memcmp(b.data(), "XTDCV2\0", 8) || get(b, 8, 4) != 2 ||
        get(b, 12, 4) != frame_size || get(b, 508, 4) != crc32(b) || !valid_kind(get(b, 16, 4))) return false;
    for (std::size_t i = 472; i < 508; ++i) if (b[i]) return false;
    e = {};
    e.kind = static_cast<Kind>(get(b, 16, 4));
    e.flags = static_cast<std::uint32_t>(get(b, 20, 4));
    e.side = static_cast<std::uint32_t>(get(b, 24, 4));
    e.status = static_cast<std::uint32_t>(get(b, 28, 4));
    std::uint64_t* numbers[] = {&e.account, &e.generation, &e.epoch, &e.event_seq,
        &e.producer, &e.command_seq, &e.reference_seq, &e.deadline_ns, &e.timestamp_ns,
        &e.sdk_seq, &e.grant_seq, &e.grant_id, &e.lease_ns};
    for (std::size_t i = 0; i < 13; ++i) *numbers[i] = get(b, 32 + 8 * i);
    std::int64_t* signed_numbers[] = {&e.price, &e.quantity, &e.cumulative, &e.hold, &e.quota};
    for (std::size_t i = 0; i < 5; ++i) *signed_numbers[i] = std::bit_cast<std::int64_t>(get(b, 136 + 8 * i));
    std::memcpy(e.symbol.data(), b.data() + 176, e.symbol.size());
    std::memcpy(e.native_id.data(), b.data() + 208, e.native_id.size());
    std::memcpy(e.reason.data(), b.data() + 272, e.reason.size());
    e.sdk_source = get(b, 368); e.reference_producer = get(b, 376);
    e.executed_value = std::bit_cast<std::int64_t>(get(b, 384));
    e.fees = std::bit_cast<std::int64_t>(get(b, 392));
    std::memcpy(e.trade_id.data(), b.data() + 400, e.trade_id.size());
    e.vendor_code = std::bit_cast<std::int64_t>(get(b, 464));
    auto text_valid = [](const auto& text) {
        bool zero = false;
        for (char c : text) { if (!c) zero = true; else if (zero) return false; }
        return true;
    };
    if (!text_valid(e.symbol) || !text_valid(e.native_id) || !text_valid(e.reason) || !text_valid(e.trade_id)) return false;
    return e.account && e.generation && e.epoch;
}
}
