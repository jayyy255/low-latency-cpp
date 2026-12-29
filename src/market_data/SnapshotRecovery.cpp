#include "market_data/SnapshotRecovery.hpp"
#include "network/SocketUtils.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <span>
#include <sys/socket.h>
#include <unistd.h>

namespace trading::market_data {

namespace {

bool sendAllBytes(int fd, std::span<const uint8_t> data) {
    std::size_t total = 0;
    while (total < data.size()) {
        ssize_t n = ::send(fd, data.data() + total, data.size() - total, MSG_NOSIGNAL);
        if (n > 0) total += static_cast<std::size_t>(n);
        else if (n < 0 && errno == EINTR) continue;
        else return false;
    }
    return true;
}

bool recvAllBytes(int fd, std::span<uint8_t> data) {
    std::size_t total = 0;
    while (total < data.size()) {
        ssize_t n = ::recv(fd, data.data() + total, data.size() - total, 0);
        if (n > 0) total += static_cast<std::size_t>(n);
        else if (n < 0 && errno == EINTR) continue;
        else return false;
    }
    return true;
}

} // namespace

FullSnapshotResponse SnapshotRecoveryClient::fetchAllBooksSnapshot(const std::string& host,
                                                                   uint16_t port,
                                                                   uint64_t requestId,
                                                                   int timeoutMs) {
    FullSnapshotResponse resp{};

    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return resp;

    net::setTcpNoDelay(fd);
    net::setRecvTimeoutMs(fd, timeoutMs);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1 ||
        ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(fd);
        return resp;
    }

    SnapshotRequestPacket req{};
    req.header.magic      = net::PROTOCOL_MAGIC;
    req.header.version    = net::PROTOCOL_VERSION;
    req.header.msgType    = MSG_SNAPSHOT_REQUEST;
    req.header.payloadLen = sizeof(SnapshotRequestPacket) - sizeof(net::PacketHeader);
    req.requestId         = requestId;
    req.header.checksum   = net::computeChecksum(
        std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(&req) + sizeof(net::PacketHeader),
                                 req.header.payloadLen));

    if (!sendAllBytes(fd, std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(&req), sizeof(req)))) {
        ::close(fd);
        return resp;
    }

    SnapshotHeaderPacket hdr{};
    if (!recvAllBytes(fd, std::span<uint8_t>(reinterpret_cast<uint8_t*>(&hdr), sizeof(hdr)))) {
        ::close(fd);
        return resp;
    }

    if (hdr.header.magic != net::PROTOCOL_MAGIC ||
        hdr.header.msgType != MSG_SNAPSHOT_HEADER) {
        ::close(fd);
        return resp;
    }

    resp.snapshotSeq = hdr.snapshotSeq;
    resp.symbolCount = hdr.symbolCount;
    resp.entries.resize(hdr.entryCount);

    if (hdr.entryCount > 0) {
        auto bytesSpan = std::span<uint8_t>(
            reinterpret_cast<uint8_t*>(resp.entries.data()),
            resp.entries.size() * sizeof(SnapshotEntryPacket));
        if (!recvAllBytes(fd, bytesSpan)) {
            ::close(fd);
            return resp;
        }
    }

    ::close(fd);
    resp.ok = true;
    return resp;
}

} // namespace trading::market_data

