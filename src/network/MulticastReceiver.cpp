#include "network/MulticastReceiver.hpp"
#include "network/SocketUtils.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <sys/socket.h>
#include <unistd.h>

namespace trading::net {

MulticastReceiver::MulticastReceiver() = default;

MulticastReceiver::~MulticastReceiver() {
    leave();
}

bool MulticastReceiver::join(const std::string& multicastGroup,
                             uint16_t port,
                             const std::string& interfaceIp,
                             int recvBufBytes,
                             bool nonBlocking) {
    leave();

    sockFd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (sockFd_ < 0) return false;

    setReuseAddrPort(sockFd_);
    setSocketRecvBuffer(sockFd_, recvBufBytes);
    if (nonBlocking) {
        setNonBlocking(sockFd_);
    }

    sockaddr_in bindAddr{};
    bindAddr.sin_family      = AF_INET;
    bindAddr.sin_port        = htons(port);
    bindAddr.sin_addr.s_addr = INADDR_ANY;

    if (::bind(sockFd_, reinterpret_cast<sockaddr*>(&bindAddr), sizeof(bindAddr)) < 0) {
        leave();
        return false;
    }

    ip_mreq mreq{};
    if (::inet_pton(AF_INET, multicastGroup.c_str(), &mreq.imr_multiaddr) != 1) {
        leave();
        return false;
    }
    if (interfaceIp.empty() || interfaceIp == "0.0.0.0") {
        mreq.imr_interface.s_addr = INADDR_ANY;
    } else if (::inet_pton(AF_INET, interfaceIp.c_str(), &mreq.imr_interface) != 1) {
        leave();
        return false;
    }

    if (::setsockopt(sockFd_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0) {
        leave();
        return false;
    }

    group_ = multicastGroup;
    iface_ = interfaceIp;
    return true;
}

void MulticastReceiver::leave() {
    if (sockFd_ >= 0) {
        if (!group_.empty()) {
            ip_mreq mreq{};
            ::inet_pton(AF_INET, group_.c_str(), &mreq.imr_multiaddr);
            if (iface_.empty() || iface_ == "0.0.0.0") {
                mreq.imr_interface.s_addr = INADDR_ANY;
            } else {
                ::inet_pton(AF_INET, iface_.c_str(), &mreq.imr_interface);
            }
            ::setsockopt(sockFd_, IPPROTO_IP, IP_DROP_MEMBERSHIP, &mreq, sizeof(mreq));
        }
        ::close(sockFd_);
        sockFd_ = -1;
    }
    group_.clear();
    iface_.clear();
}

bool MulticastReceiver::setTimeoutMs(int timeoutMs) {
    if (sockFd_ < 0) return false;
    return setRecvTimeoutMs(sockFd_, timeoutMs);
}

ssize_t MulticastReceiver::receive(uint8_t* buffer, std::size_t maxLen) {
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

