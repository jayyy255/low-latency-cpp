#pragma once

#include "network/Protocol.hpp"

#include <atomic>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace trading::net {

// Persistent TCP client with length-prefixed binary framing,
// connection failure detection, automatic reconnection, and
// both synchronous and non-blocking pipelined epoll I/O.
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
    bool hasEpoll() const noexcept { return epollFd_ >= 0; }

    // Wait via epoll_wait for readable data or disconnect; returns >0 ready, 0 timeout, -1 error/hangup
    int waitReadableMs(int timeoutMs);

    // Synchronous send/receive (preserved for legacy clients)
    bool sendOrder(const OrderRequestPacket& order);
    bool receiveExecutionReport(ExecutionReportPacket& report, int timeoutMs = 1000);

    // Non-blocking pipelined epoll API (EPOLLIN | EPOLLOUT)
    bool enableNonBlocking();
    void queueOrderFrame(const OrderRequestPacket& order);
    bool hasPendingWrites() const noexcept { return writeOffset_ < writeBuf_.size(); }
    // Flush queued outbound frames without blocking: returns 1 on progress/empty, 0 on EAGAIN, -1 on error
    int  flushWrites();
    // Drain all available inbound bytes and parse complete ExecutionReportPackets: returns count >= 0, or -1 on error/close
    int  drainExecutionReports(std::vector<ExecutionReportPacket>& out);
    // Single epoll_wait monitoring EPOLLIN (+ EPOLLOUT when hasPendingWrites() is true)
    int  pollNonBlocking(int timeoutMs, bool& readable, bool& writable);

    uint64_t reconnectCount() const noexcept { return reconnectCount_.load(std::memory_order_relaxed); }
    uint64_t sendErrors() const noexcept { return sendErrors_.load(std::memory_order_relaxed); }
    uint64_t recvErrors() const noexcept { return recvErrors_.load(std::memory_order_relaxed); }

private:
    bool sendExact(std::span<const uint8_t> data);
    bool recvExact(std::span<uint8_t> data);
    bool updateEpollInterest(bool wantWrite);

    int         sockFd_{-1};
    int         epollFd_{-1};
    bool        nonBlocking_{false};
    bool        epollHasOut_{false};
    std::string host_;
    uint16_t    port_{0};

    std::vector<uint8_t> writeBuf_;
    std::size_t          writeOffset_{0};
    std::vector<uint8_t> readBuf_;
    std::size_t          readOffset_{0};

    std::atomic<uint64_t> reconnectCount_{0};
    std::atomic<uint64_t> sendErrors_{0};
    std::atomic<uint64_t> recvErrors_{0};
};

} // namespace trading::net

