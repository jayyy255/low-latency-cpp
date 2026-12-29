#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

namespace trading::net {

// UDP Multicast receiver supporting multiple subscribers on the same host/port
// via SO_REUSEADDR + SO_REUSEPORT + IP_ADD_MEMBERSHIP.
class MulticastReceiver {
public:
    MulticastReceiver();
    ~MulticastReceiver();

    MulticastReceiver(const MulticastReceiver&) = delete;
    MulticastReceiver& operator=(const MulticastReceiver&) = delete;

    bool join(const std::string& multicastGroup,
              uint16_t port,
              const std::string& interfaceIp = "127.0.0.1",
              int recvBufBytes = 4 * 1024 * 1024,
              bool nonBlocking = false);
    void leave();

    ssize_t receive(uint8_t* buffer, std::size_t maxLen);
    ssize_t receive(std::span<uint8_t> buffer) { return receive(buffer.data(), buffer.size()); }
    bool    setTimeoutMs(int timeoutMs);

    int  fd() const noexcept { return sockFd_; }
    bool isOpen() const noexcept { return sockFd_ >= 0; }

private:
    int         sockFd_{-1};
    std::string group_;
    std::string iface_;
};

} // namespace trading::net

