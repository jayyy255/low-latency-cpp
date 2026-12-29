#include "network/TCPClient.hpp"
#include "network/SocketUtils.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <sys/epoll.h>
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

    epollFd_ = ::epoll_create1(0);
    if (epollFd_ < 0) {
        disconnect();
        return false;
    }

    epoll_event ev{};
    ev.events  = EPOLLIN | EPOLLRDHUP | EPOLLERR;
    ev.data.fd = sockFd_;
    if (::epoll_ctl(epollFd_, EPOLL_CTL_ADD, sockFd_, &ev) < 0) {
        disconnect();
        return false;
    }

    return true;
}

bool TCPClient::reconnect(int maxAttempts, int intervalMs) {
    const bool restoreNonBlocking = nonBlocking_;
    disconnect();
    for (int attempt = 0; attempt < maxAttempts; ++attempt) {
        if (connectTo(host_, port_)) {
            if (restoreNonBlocking) {
                enableNonBlocking();
            }
            reconnectCount_.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(intervalMs));
    }
    return false;
}

void TCPClient::disconnect() {
    if (epollFd_ >= 0) {
        ::close(epollFd_);
        epollFd_ = -1;
    }
    if (sockFd_ >= 0) {
        ::close(sockFd_);
        sockFd_ = -1;
    }
    epollHasOut_ = false;
    writeBuf_.clear();
    writeOffset_ = 0;
    readBuf_.clear();
    readOffset_ = 0;
}

int TCPClient::waitReadableMs(int timeoutMs) {
    if (epollFd_ < 0 || sockFd_ < 0) return -1;

    epoll_event ev{};
    while (true) {
        int nfds = ::epoll_wait(epollFd_, &ev, 1, timeoutMs);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            return -1;
        }
        if (nfds == 0) {
            return 0; // Timeout
        }
        if ((ev.events & (EPOLLERR | EPOLLHUP)) && !(ev.events & EPOLLIN)) {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            disconnect();
            return -1;
        }
        return nfds;
    }
}

bool TCPClient::sendExact(std::span<const uint8_t> data) {
    if (sockFd_ < 0) return false;
    std::size_t total = 0;
    while (total < data.size()) {
        ssize_t n = ::send(sockFd_, data.data() + total, data.size() - total, MSG_NOSIGNAL);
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

bool TCPClient::recvExact(std::span<uint8_t> data) {
    if (sockFd_ < 0) return false;
    std::size_t total = 0;
    while (total < data.size()) {
        ssize_t n = ::recv(sockFd_, data.data() + total, data.size() - total, 0);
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
    return sendExact(std::span<const uint8_t>(frame));
}

bool TCPClient::receiveExecutionReport(ExecutionReportPacket& report, int timeoutMs) {
    if (sockFd_ < 0) return false;

    // Wait via epoll_wait before reading framed execution report
    if (waitReadableMs(timeoutMs) <= 0) {
        return false;
    }

    uint32_t lenNet = 0;
    if (!recvExact(std::span<uint8_t>(reinterpret_cast<uint8_t*>(&lenNet), FRAME_PREFIX_LEN))) {
        return false;
    }
    uint32_t frameLen = ntohl(lenNet);
    if (frameLen != sizeof(ExecutionReportPacket)) {
        recvErrors_.fetch_add(1, std::memory_order_relaxed);
        disconnect();
        return false;
    }
    if (!recvExact(std::span<uint8_t>(reinterpret_cast<uint8_t*>(&report), sizeof(ExecutionReportPacket)))) {
        return false;
    }

    if (report.header.magic != PROTOCOL_MAGIC ||
        report.header.version != PROTOCOL_VERSION ||
        report.header.msgType != static_cast<uint16_t>(MsgType::ExecutionReport)) {
        recvErrors_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    auto payloadSpan = std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>(&report) + sizeof(PacketHeader),
        report.header.payloadLen);
    if (computeChecksum(payloadSpan) != report.header.checksum) {
        recvErrors_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    return true;
}

bool TCPClient::enableNonBlocking() {
    if (sockFd_ < 0 || epollFd_ < 0) return false;
    if (!setNonBlocking(sockFd_)) return false;
    nonBlocking_ = true;
    if (writeBuf_.capacity() < 65536) writeBuf_.reserve(65536);
    if (readBuf_.capacity() < 65536)  readBuf_.reserve(65536);
    return true;
}

bool TCPClient::updateEpollInterest(bool wantWrite) {
    if (epollFd_ < 0 || sockFd_ < 0) return false;
    if (wantWrite == epollHasOut_) return true;

    epoll_event ev{};
    ev.events  = EPOLLIN | EPOLLRDHUP | EPOLLERR | (wantWrite ? EPOLLOUT : 0U);
    ev.data.fd = sockFd_;
    if (::epoll_ctl(epollFd_, EPOLL_CTL_MOD, sockFd_, &ev) < 0) {
        return false;
    }
    epollHasOut_ = wantWrite;
    return true;
}

void TCPClient::queueOrderFrame(const OrderRequestPacket& order) {
    OrderRequestPacket pkt = order;
    finalizeOrderRequestPacket(pkt);

    const std::size_t frameSize = FRAME_PREFIX_LEN + sizeof(OrderRequestPacket);
    const std::size_t oldSize   = writeBuf_.size();
    writeBuf_.resize(oldSize + frameSize);

    const uint32_t lenNet = htonl(static_cast<uint32_t>(sizeof(OrderRequestPacket)));
    std::memcpy(writeBuf_.data() + oldSize, &lenNet, FRAME_PREFIX_LEN);
    std::memcpy(writeBuf_.data() + oldSize + FRAME_PREFIX_LEN, &pkt, sizeof(OrderRequestPacket));
}

int TCPClient::flushWrites() {
    if (sockFd_ < 0) return -1;

    while (writeOffset_ < writeBuf_.size()) {
        const std::size_t remaining = writeBuf_.size() - writeOffset_;
        ssize_t n = ::send(sockFd_, writeBuf_.data() + writeOffset_, remaining, MSG_NOSIGNAL);
        if (n > 0) {
            writeOffset_ += static_cast<std::size_t>(n);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            if (writeOffset_ >= 32768) {
                writeBuf_.erase(writeBuf_.begin(),
                                writeBuf_.begin() + static_cast<std::ptrdiff_t>(writeOffset_));
                writeOffset_ = 0;
            }
            return 0;
        } else {
            sendErrors_.fetch_add(1, std::memory_order_relaxed);
            disconnect();
            return -1;
        }
    }

    writeBuf_.clear();
    writeOffset_ = 0;
    return 1;
}

int TCPClient::drainExecutionReports(std::vector<ExecutionReportPacket>& out) {
    if (sockFd_ < 0) return -1;

    uint8_t tmp[16384];
    while (true) {
        ssize_t n = ::recv(sockFd_, tmp, sizeof(tmp), 0);
        if (n > 0) {
            readBuf_.insert(readBuf_.end(), tmp, tmp + n);
        } else if (n == 0) {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            disconnect();
            return -1;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        } else if (errno == EINTR) {
            continue;
        } else {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            disconnect();
            return -1;
        }
    }

    int parsed = 0;
    while (readBuf_.size() - readOffset_ >= FRAME_PREFIX_LEN) {
        uint32_t lenNet = 0;
        std::memcpy(&lenNet, readBuf_.data() + readOffset_, FRAME_PREFIX_LEN);
        const uint32_t frameLen = ntohl(lenNet);
        if (frameLen != sizeof(ExecutionReportPacket)) {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            disconnect();
            return -1;
        }
        if (readBuf_.size() - readOffset_ < FRAME_PREFIX_LEN + frameLen) {
            break;
        }

        ExecutionReportPacket rep{};
        std::memcpy(&rep, readBuf_.data() + readOffset_ + FRAME_PREFIX_LEN, sizeof(ExecutionReportPacket));
        readOffset_ += FRAME_PREFIX_LEN + frameLen;

        if (rep.header.magic != PROTOCOL_MAGIC ||
            rep.header.version != PROTOCOL_VERSION ||
            rep.header.msgType != static_cast<uint16_t>(MsgType::ExecutionReport)) {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        auto payloadSpan = std::span<const uint8_t>(
            reinterpret_cast<const uint8_t*>(&rep) + sizeof(PacketHeader),
            rep.header.payloadLen);
        if (computeChecksum(payloadSpan) != rep.header.checksum) {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        out.push_back(rep);
        ++parsed;
    }

    if (readOffset_ == readBuf_.size()) {
        readBuf_.clear();
        readOffset_ = 0;
    } else if (readOffset_ >= 32768) {
        readBuf_.erase(readBuf_.begin(),
                       readBuf_.begin() + static_cast<std::ptrdiff_t>(readOffset_));
        readOffset_ = 0;
    }

    return parsed;
}

int TCPClient::pollNonBlocking(int timeoutMs, bool& readable, bool& writable) {
    readable = false;
    writable = false;
    if (epollFd_ < 0 || sockFd_ < 0) return -1;

    if (!updateEpollInterest(hasPendingWrites())) {
        return -1;
    }

    epoll_event ev{};
    while (true) {
        int nfds = ::epoll_wait(epollFd_, &ev, 1, timeoutMs);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            return -1;
        }
        if (nfds == 0) {
            return 0;
        }
        readable = (ev.events & EPOLLIN) != 0;
        writable = (ev.events & EPOLLOUT) != 0;
        if ((ev.events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) && !readable) {
            recvErrors_.fetch_add(1, std::memory_order_relaxed);
            disconnect();
            return -1;
        }
        return nfds;
    }
}

} // namespace trading::net
