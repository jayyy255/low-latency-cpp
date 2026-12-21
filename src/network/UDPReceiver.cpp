#include "network/UDPReceiver.hpp"
#include "network/SocketUtils.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <sys/socket.h>
#include <unistd.h>

namespace trading::net {

UDPReceiver::UDPReceiver() = default;

UDPReceiver::~UDPReceiver() {
    closeSocket();
}

bool UDPReceiver::bindTo(const std::string& bindIp, uint16_t port, int recvBufBytes, bool nonBlocking) {
    closeSocket();

    sockFd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (sockFd_ < 0) return false;

    setReuseAddrPort(sockFd_);
    setSocketRecvBuffer(sockFd_, recvBufBytes);
    if (nonBlocking) {
        setNonBlocking(sockFd_);
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (bindIp.empty() || bindIp == "0.0.0.0") {
        addr.sin_addr.s_addr = INADDR_ANY;
    } else if (::inet_pton(AF_INET, bindIp.c_str(), &addr.sin_addr) != 1) {
        closeSocket();
        return false;
    }

    if (::bind(sockFd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        closeSocket();
        return false;
    }

    return true;
}

void UDPReceiver::closeSocket() {
    if (sockFd_ >= 0) {
        ::close(sockFd_);
        sockFd_ = -1;
    }
}

bool UDPReceiver::setTimeoutMs(int timeoutMs) {
    if (sockFd_ < 0) return false;
    return setRecvTimeoutMs(sockFd_, timeoutMs);
}

ssize_t UDPReceiver::receive(uint8_t* buffer, std::size_t maxLen) {
    if (sockFd_ < 0) return -1;
    sockaddr_in src{};
    socklen_t srcLen = sizeof(src);
    ssize_t n = ::recvfrom(sockFd_, buffer, maxLen, 0, reinterpret_cast<sockaddr*>(&src), &srcLen);
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
            return 0;
        }
        return -1;
    }
    return n;
}

} // namespace trading::net

