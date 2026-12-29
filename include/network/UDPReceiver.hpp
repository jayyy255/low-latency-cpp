#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

namespace trading::net {

// Unicast UDP socket receiver using Linux POSIX sockets (socket, bind, recvfrom).
class UDPReceiver {
public:
    UDPReceiver();
    ~UDPReceiver();

    UDPReceiver(const UDPReceiver&) = delete;
    UDPReceiver& operator=(const UDPReceiver&) = delete;

    bool bindTo(const std::string& bindIp, uint16_t port, int recvBufBytes = 4 * 1024 * 1024, bool nonBlocking = false);
    void closeSocket();

    // Returns number of bytes received, 0 on timeout/would-block, -1 on error.
    ssize_t receive(uint8_t* buffer, std::size_t maxLen);
    ssize_t receive(std::span<uint8_t> buffer) { return receive(buffer.data(), buffer.size()); }
    bool    setTimeoutMs(int timeoutMs);

    int  fd() const noexcept { return sockFd_; }
    bool isOpen() const noexcept { return sockFd_ >= 0; }

private:
    int sockFd_{-1};
};

} // namespace trading::net

