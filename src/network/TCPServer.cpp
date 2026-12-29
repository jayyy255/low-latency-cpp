#include "network/TCPServer.hpp"
#include "network/SocketUtils.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace trading::net {

namespace {
constexpr int MAX_EPOLL_EVENTS = 64;
constexpr std::size_t FRAME_PREFIX_LEN = sizeof(uint32_t);
} // namespace

TCPServer::TCPServer() = default;

TCPServer::~TCPServer() {
    stop();
}

bool TCPServer::start(const std::string& bindHost, uint16_t port) {
    stop();

    listenFd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listenFd_ < 0) {
        errorCount_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    setReuseAddrPort(listenFd_);
    setNonBlocking(listenFd_);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (bindHost.empty() || bindHost == "0.0.0.0") {
        addr.sin_addr.s_addr = INADDR_ANY;
    } else if (::inet_pton(AF_INET, bindHost.c_str(), &addr.sin_addr) != 1) {
        stop();
        errorCount_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    if (::bind(listenFd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        stop();
        errorCount_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    if (::listen(listenFd_, 128) < 0) {
        stop();
        errorCount_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    epollFd_ = ::epoll_create1(0);
    if (epollFd_ < 0) {
        stop();
        errorCount_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    epoll_event ev{};
    ev.events  = EPOLLIN;
    ev.data.fd = listenFd_;
    if (::epoll_ctl(epollFd_, EPOLL_CTL_ADD, listenFd_, &ev) < 0) {
        stop();
        errorCount_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    return true;
}

void TCPServer::stop() {
    for (auto& [fd, _] : clientBuffers_) {
        ::close(fd);
    }
    clientBuffers_.clear();

    if (epollFd_ >= 0) {
        ::close(epollFd_);
        epollFd_ = -1;
    }
    if (listenFd_ >= 0) {
        ::close(listenFd_);
        listenFd_ = -1;
    }
}

void TCPServer::acceptClients() {
    while (true) {
        sockaddr_in clientAddr{};
        socklen_t clientLen = sizeof(clientAddr);
        int cfd = ::accept(listenFd_, reinterpret_cast<sockaddr*>(&clientAddr), &clientLen);
        if (cfd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            errorCount_.fetch_add(1, std::memory_order_relaxed);
            break;
        }

        setNonBlocking(cfd);
        setTcpNoDelay(cfd);

        epoll_event ev{};
        ev.events  = EPOLLIN | EPOLLRDHUP | EPOLLERR;
        ev.data.fd = cfd;
        if (::epoll_ctl(epollFd_, EPOLL_CTL_ADD, cfd, &ev) < 0) {
            ::close(cfd);
            errorCount_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        ClientState st;
        st.readBuf.reserve(4096);
        clientBuffers_[cfd] = std::move(st);
        acceptedConnections_.fetch_add(1, std::memory_order_relaxed);
    }
}

bool TCPServer::sendAll(int clientFd, const uint8_t* data, std::size_t len) {
    std::size_t sentTotal = 0;
    while (sentTotal < len) {
        ssize_t n = ::send(clientFd, data + sentTotal, len - sentTotal, MSG_NOSIGNAL);
        if (n > 0) {
            sentTotal += static_cast<std::size_t>(n);
        } else if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;
        } else {
            errorCount_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
    }
    return true;
}

void TCPServer::closeClient(int clientFd) {
    ::epoll_ctl(epollFd_, EPOLL_CTL_DEL, clientFd, nullptr);
    ::close(clientFd);
    clientBuffers_.erase(clientFd);
}

void TCPServer::handleClientRead(int clientFd, const OrderHandler& handler) {
    auto it = clientBuffers_.find(clientFd);
    if (it == clientBuffers_.end()) return;

    auto& state = it->second;
    uint8_t tmp[4096];

    while (true) {
        ssize_t n = ::recv(clientFd, tmp, sizeof(tmp), 0);
        if (n > 0) {
            state.readBuf.insert(state.readBuf.end(), tmp, tmp + n);
        } else if (n == 0) {
            closeClient(clientFd);
            return;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            errorCount_.fetch_add(1, std::memory_order_relaxed);
            closeClient(clientFd);
            return;
        }
    }

    // Parse length-prefixed frames: [uint32_t frameLen][OrderRequestPacket]
    // Batch all replies for this read event into one sendAll() to minimize syscalls.
    std::vector<uint8_t> replyBatch;
    std::size_t offset = 0;
    while (state.readBuf.size() - offset >= FRAME_PREFIX_LEN) {
        uint32_t frameLenNet = 0;
        std::memcpy(&frameLenNet, state.readBuf.data() + offset, FRAME_PREFIX_LEN);
        uint32_t frameLen = ntohl(frameLenNet);

        if (frameLen != sizeof(OrderRequestPacket)) {
            errorCount_.fetch_add(1, std::memory_order_relaxed);
            closeClient(clientFd);
            return;
        }

        if (state.readBuf.size() - offset < FRAME_PREFIX_LEN + frameLen) {
            break; // Wait for more bytes
        }

        OrderRequestPacket req{};
        std::memcpy(&req, state.readBuf.data() + offset + FRAME_PREFIX_LEN, sizeof(OrderRequestPacket));
        offset += FRAME_PREFIX_LEN + frameLen;

        ordersReceived_.fetch_add(1, std::memory_order_relaxed);

        if (handler) {
            ExecutionReportPacket rep = handler(req);
            finalizeExecutionReportPacket(rep);

            const std::size_t frameSize = FRAME_PREFIX_LEN + sizeof(ExecutionReportPacket);
            const std::size_t pos       = replyBatch.size();
            replyBatch.resize(pos + frameSize);
            uint32_t outLenNet = htonl(static_cast<uint32_t>(sizeof(ExecutionReportPacket)));
            std::memcpy(replyBatch.data() + pos, &outLenNet, FRAME_PREFIX_LEN);
            std::memcpy(replyBatch.data() + pos + FRAME_PREFIX_LEN, &rep, sizeof(ExecutionReportPacket));
            reportsSent_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    if (!replyBatch.empty()) {
        if (!sendAll(clientFd, replyBatch.data(), replyBatch.size())) {
            closeClient(clientFd);
            return;
        }
    }

    if (offset > 0) {
        state.readBuf.erase(state.readBuf.begin(), state.readBuf.begin() + static_cast<std::ptrdiff_t>(offset));
    }
}

int TCPServer::pollOnce(int timeoutMs, const OrderHandler& handler) {
    if (epollFd_ < 0) return -1;

    epoll_event events[MAX_EPOLL_EVENTS];
    int nfds = ::epoll_wait(epollFd_, events, MAX_EPOLL_EVENTS, timeoutMs);
    if (nfds < 0) {
        if (errno == EINTR) return 0;
        errorCount_.fetch_add(1, std::memory_order_relaxed);
        return -1;
    }

    for (int i = 0; i < nfds; ++i) {
        int fd = events[i].data.fd;
        if (fd == listenFd_) {
            acceptClients();
        } else if (events[i].events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
            handleClientRead(fd, handler);
            if (clientBuffers_.count(fd)) {
                closeClient(fd);
            }
        } else if (events[i].events & EPOLLIN) {
            handleClientRead(fd, handler);
        }
    }

    return nfds;
}

} // namespace trading::net

