#include "OrderReceiver.hpp"

#include <cstdio>

namespace trading::exchange {

OrderReceiver::OrderReceiver(MatchingEngine& engine, monitoring::AsyncLogger* logger)
    : engine_(engine), logger_(logger) {}

bool OrderReceiver::start(const std::string& host, uint16_t port) {
    bool ok = server_.start(host, port);
    if (logger_) {
        char msg[160];
        if (ok) {
            std::snprintf(msg, sizeof(msg), "TCP OrderReceiver listening on %s:%u", host.c_str(), port);
            logger_->logInfo("OrderReceiver", "tcp_listen", msg);
        } else {
            std::snprintf(msg, sizeof(msg), "TCP OrderReceiver failed to bind %s:%u", host.c_str(), port);
            logger_->logError(ErrorCategory::Network, "OrderReceiver", "tcp_bind_failed", msg);
        }
    }
    return ok;
}

void OrderReceiver::stop() {
    server_.stop();
}

void OrderReceiver::run(std::atomic<bool>& runningFlag) {
    auto handler = [this](const net::OrderRequestPacket& req) {
        return engine_.processOrder(req);
    };

    while (runningFlag.load(std::memory_order_relaxed)) {
        server_.pollOnce(20, handler);
    }
}

} // namespace trading::exchange

