#pragma once

#include "network/Protocol.hpp"

#include <atomic>
#include <cstdint>
#include <string>

namespace trading::net {

// Persistent TCP client with length-prefixed binary framing,
// connection failure detection, and automatic reconnection.
class TCPClient {
public:
    TCPClient();
    ~TCPClient();

    TCPClient(const TCPClient&) = delete;
    TCPClient& operator=(const TCPClient&) = delete;

    bool connectTo(const std::string& host, uint16_t port, int timeoutMs = 1000);
    bool reconnect(int maxAttempts = 5, int intervalMs = 100);
    void disconnect();

    bool isConnected() const noexcept { return sockFd_ >= 0; }

    bool sendOrder(const OrderRequestPacket& order);
    bool receiveExecutionReport(ExecutionReportPacket& report, int timeoutMs = 1000);

    uint64_t reconnectCount() const noexcept { return reconnectCount_.load(std::memory_order_relaxed); }
    uint64_t sendErrors() const noexcept { return sendErrors_.load(std::memory_order_relaxed); }
    uint64_t recvErrors() const noexcept { return recvErrors_.load(std::memory_order_relaxed); }

private:
    bool sendExact(const uint8_t* data, std::size_t len);
    bool recvExact(uint8_t* data, std::size_t len);

    int         sockFd_{-1};
    std::string host_;
    uint16_t    port_{0};

    std::atomic<uint64_t> reconnectCount_{0};
    std::atomic<uint64_t> sendErrors_{0};
    std::atomic<uint64_t> recvErrors_{0};
};

} // namespace trading::net

