#pragma once

#include "MatchingEngine.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "network/TCPServer.hpp"

#include <atomic>
#include <cstdint>
#include <string>

namespace trading::exchange {

class OrderReceiver {
public:
    OrderReceiver(MatchingEngine& engine, monitoring::AsyncLogger* logger = nullptr);

    bool start(const std::string& host, uint16_t port);
    void stop();
    void run(std::atomic<bool>& runningFlag);

    const net::TCPServer& server() const noexcept { return server_; }

private:
    MatchingEngine&          engine_;
    monitoring::AsyncLogger* logger_;
    net::TCPServer           server_;
};

} // namespace trading::exchange

