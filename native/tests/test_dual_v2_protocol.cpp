#include "xuntrade/dual_channel_v2/protocol.hpp"
#include <stdexcept>
using namespace xuntrade::v2;
int main() {
    Event e{}; e.kind = Kind::intent; e.account = 7; e.generation = 2; e.epoch = 3;
    e.price = -9223372036854775807LL; e.quantity = 100; e.command_seq = 42;
    e.reason.fill('R'); e.trade_id.fill('T'); e.native_id.fill('N');
    e.symbol.fill('S'); e.fees = 9; e.timestamp_ns = 123; e.vendor_code = -17;
    auto b = encode(e); Event decoded;
    if (!decode(b, decoded) || decoded != e)
        throw std::runtime_error("portable frame roundtrip");
    auto distinct = [&](Event changed) {
        if (changed == e || encode(changed) == b) throw std::runtime_error("callback field ignored");
    };
    auto changed = e; ++changed.fees; distinct(changed);
    changed = e; ++changed.timestamp_ns; distinct(changed);
    changed = e; ++changed.vendor_code; distinct(changed);
    changed = e; ++changed.trade_id.back(); distinct(changed);
    changed = e; ++changed.reason.back(); distinct(changed);
    for (std::size_t i = 0; i < b.size(); ++i) {
        auto bad = b; bad[i] ^= 1;
        if (decode(bad, decoded)) throw std::runtime_error("corruption accepted");
    }
    put(b, 8, 1, 4); put(b, 508, crc32(b), 4);
    if (decode(b, decoded)) throw std::runtime_error("v1 accepted");
}
