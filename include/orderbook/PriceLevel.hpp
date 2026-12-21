#pragma once

#include "common/Types.hpp"

#include <cstdint>

namespace trading::orderbook {

struct alignas(32) PriceLevel {
    Price    price{0};
    Quantity totalQuantity{0};
    uint32_t orderCount{0};
};

struct alignas(32) OrderEntry {
    OrderId  orderId{0};
    Price    price{0};
    Quantity quantity{0};
    Side     side{Side::Bid};
    bool     active{false};
};

} // namespace trading::orderbook

