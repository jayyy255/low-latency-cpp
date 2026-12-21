#include "network/TCPClient.hpp"
#include "network/SocketUtils.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace trading::net {

namespace {
constexpr std::size_t FRAME_PREFIX_LEN = sizeof(uint32_t);
} // namespace

TCPClient::TCPClient() = default;

TCPClient::~TCPClient() {
    disconnect();
}

bool TCPClient::connectTo(const std::string& host, uint16_t port, int timeoutMs) {
    disconnect();
    host_ = host;
    port_ = port;

    sockFd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sockFd_ < 0) {
        return false;
    }

    setTcpNoDelay(sockFd_);
    setRecvTimeoutMs(sockFd_, timeoutMs);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        disconnect();
        return false;
    }

    if (::connect(sockFd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        disconnect();
        return false;
    }

    return true;
}

bool TCPClient::reconnect(int maxAttempts, int intervalMs) {
    disconnect();
    for (int attempt = 0; attempt < maxAttempts; ++attempt) {
        if (connectTo(host_, port_)) {
            reconnectCount_.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(intervalMs));
    }
    return false;
}

void TCPClient::disconnect() {
    if (sockFd_ >= 0) {
        ::close(sockFd_);
        sockFd_ = -1;
    }
}

bool TCPClient::sendExact(const uint8_t* data, std::size_t len) {
    if (sockFd_ < 0) return false;
    std::size_t total = 0;
    while (total < len) {
        ssize_t n = ::send(sockFd_, data + total, len - total, MSG_NOSIGNAL);
        if (n > 0) {
            total += static_cast<std::size_t>(n);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            sendErrors_.fetch_add(1, std::memory_order_relaxed);
            disconnect();
            return false;
        }
    }
    return true;
}

bool TCPClient::recvExact(uint8_t* data, std::size_t len) {
    if (sockFd_ < 0) return false;
    std::size_t total = 0;
    while (total < len) {
        ssize_t n = ::recv(sockFd_, data + total, len - total, 0);
        if (n > 0) {
            total += static_cast<std::size_t>(n);
        } else if (n == 0) {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            disconnect();
            return false;
        } else if (errno == EINTR) {
            continue;
        } else {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
    }
    return true;
}

bool TCPClient::sendOrder(const OrderRequestPacket& order) {
    OrderRequestPacket pkt = order;
    finalizeOrderRequestPacket(pkt);

    uint8_t frame[FRAME_PREFIX_LEN + sizeof(OrderRequestPacket)];
    uint32_t lenNet = htonl(static_cast<uint32_t>(sizeof(OrderRequestPacket)));
    std::memcpy(frame, &lenNet, FRAME_PREFIX_LEN);
    std::memcpy(frame + FRAME_PREFIX_LEN, &pkt, sizeof(OrderRequestPacket));
    return sendExact(frame, sizeof(frame));
}

bool TCPClient::receiveExecutionReport(ExecutionReportPacket& report, int timeoutMs) {
    if (sockFd_ < 0) return false;
    setRecvTimeoutMs(sockFd_, timeoutMs);

    uint32_t lenNet = 0;
    if (!recvExact(reinterpret_cast<uint8_t*>(&lenNet), FRAME_PREFIX_LEN)) {
        return false;
    }
    uint32_t frameLen = ntohl(lenNet);
    if (frameLen != sizeof(ExecutionReportPacket)) {
        recvErrors_.fetch_add(1, std::memory_order_relaxed);
        disconnect();
        return false;
    }
    if (!recvExact(reinterpret_cast<uint8_t*>(&report), sizeof(ExecutionReportPacket))) {
        return false;
    }

    if (report.header.magic != PROTOCOL_MAGIC ||
        report.header.version != PROTOCOL_VERSION ||
        report.header.msgType != static_cast<uint16_t>(MsgType::ExecutionReport)) {
        recvErrors_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    uint32_t expectedCsum = computeChecksum(
        reinterpret_cast<const uint8_t*>(&report) + sizeof(PacketHeader),
        report.header.payloadLen);
    if (expectedCsum != report.header.checksum) {
        recvErrors_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    return true;
}

} // namespace trading::net

