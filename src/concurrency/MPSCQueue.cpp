#include "concurrency/MPSCQueue.hpp"
#include "network/Protocol.hpp"

// Explicit instantiation to verify compilation inside trading_core.
namespace trading::concurrency {
template class MPSCQueue<net::MarketEvent>;
} // namespace trading::concurrency

