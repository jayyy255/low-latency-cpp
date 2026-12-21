#pragma once

#include "network/Protocol.hpp"

#include <atomic>
#include <cstdint>
#include <functional>
#include <string>
#include <unordered_map>
#include <vector>

namespace trading::net {

// Epoll-based persistent TCP server with length-prefixed framing.
class TCPServer {
public:
    using OrderHandler = std::function<ExecutionReportPacket(const OrderRequestPacket&)>;

    TCPServer();
    ~TCPServer();

    TCPServer(const TCPServer&) = delete;
    TCPServer& operator=(const TCPServer&) = delete;

    bool start(const std::string& bindHost, uint16_t port);
    void stop();

    // Poll epoll once for up to timeoutMs milliseconds and dispatch complete framed messages
    int pollOnce(int timeoutMs, const OrderHandler& handler);

    uint64_t acceptedConnections() const noexcept { return acceptedConnections_.load(std::memory_order_relaxed); }
    uint64_t activeConnections() const noexcept { return clientBuffers_.size(); }
    uint64_t ordersReceived() const noexcept { return ordersReceived_.load(std::memory_order_relaxed); }
    uint64_t reportsSent() const noexcept { return reportsSent_.load(std::memory_order_relaxed); }
    uint64_t errorCount() const noexcept { return errorCount_.load(std::memory_order_relaxed); }
    bool     isRunning() const noexcept { return listenFd_ >= 0; }

private:
    struct ClientState {
        std::vector<uint8_t> readBuf;
        std::size_t          readOffset{0};
    };

    void acceptClients();
    void handleClientRead(int clientFd, const OrderHandler& handler);
    void closeClient(int clientFd);
    bool sendAll(int clientFd, const uint8_t* data, std::size_t len);

    int listenFd_{-1};
    int epollFd_{-1};

    std::unordered_map<int, ClientState> clientBuffers_;
    std::atomic<uint64_t> acceptedConnections_{0};
    std::atomic<uint64_t> ordersReceived_{0};
    std::atomic<uint64_t> reportsSent_{0};
    std::atomic<uint64_t> errorCount_{0};
};

} // namespace trading::net

