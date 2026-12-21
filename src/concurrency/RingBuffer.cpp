#include "concurrency/RingBuffer.hpp"
#include "network/Protocol.hpp"

// Explicit template instantiation for common event type so RingBuffer.cpp compiles cleanly into core library.
namespace trading::concurrency {
template class SPSCRingBuffer<net::MarketEvent>;
} // namespace trading::concurrency

