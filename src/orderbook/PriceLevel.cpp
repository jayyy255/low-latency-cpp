#include "orderbook/PriceLevel.hpp"

// Compile-time layout guarantees for cache-line friendliness.
static_assert(sizeof(trading::orderbook::PriceLevel) == 32, "PriceLevel should fit in half a cache line (32 bytes)");
static_assert(sizeof(trading::orderbook::OrderEntry) == 32, "OrderEntry should fit in half a cache line (32 bytes)");

