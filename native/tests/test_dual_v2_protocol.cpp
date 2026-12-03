#include "xuntrade/dual_channel_v2/protocol.hpp"
#include <stdexcept>
using namespace xuntrade::v2;
int main() {
    Event e{}; e.kind = Kind::intent; e.account = 7; e.generation = 2; e.epoch = 3;
    e.price = -9223372036854775807LL; e.quantity = 100; e.command_seq = 42;
    auto b = encode(e); Event decoded;
    if (!decode(b, decoded) || decoded.price != e.price || decoded.command_seq != 42)
        throw std::runtime_error("portable frame roundtrip");
    for (std::size_t i = 0; i < b.size(); ++i) {
        auto bad = b; bad[i] ^= 1;
        if (decode(bad, decoded)) throw std::runtime_error("corruption accepted");
    }
    put(b, 8, 1, 4); put(b, 508, crc32(b), 4);
    if (decode(b, decoded)) throw std::runtime_error("v1 accepted");
}
