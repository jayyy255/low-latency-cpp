#pragma once

#include "network/Protocol.hpp"

#include <cstddef>
#include <cstdint>

namespace trading::market_data {

enum class ParseError : uint8_t {
    None            = 0,
    TooSmall        = 1,
    BadMagic        = 2,
    BadVersion      = 3,
    BadMsgType      = 4,
    BadPayloadLen   = 5,
    BadChecksum     = 6,
    InvalidEnum     = 7
};

inline const char* parseErrorToString(ParseError err) noexcept {
    switch (err) {
        case ParseError::None:          return "None";
        case ParseError::TooSmall:      return "TooSmall";
        case ParseError::BadMagic:      return "BadMagic";
        case ParseError::BadVersion:    return "BadVersion";
        case ParseError::BadMsgType:    return "BadMsgType";
        case ParseError::BadPayloadLen: return "BadPayloadLen";
        case ParseError::BadChecksum:   return "BadChecksum";
        case ParseError::InvalidEnum:   return "InvalidEnum";
        default:                        return "Unknown";
    }
}

class PacketParser {
public:
    // Zero-copy decode & validate MarketDataPacket into MarketEvent.
    static ParseError parseMarketData(const uint8_t* buffer,
                                      std::size_t len,
                                      net::MarketEvent& outEvent,
                                      TimestampNs receiveTsNs) noexcept;

    static ParseError validateOrderRequest(const uint8_t* buffer,
                                           std::size_t len,
                                           net::OrderRequestPacket& outPkt) noexcept;

    static ParseError validateExecutionReport(const uint8_t* buffer,
                                              std::size_t len,
                                              net::ExecutionReportPacket& outPkt) noexcept;
};

} // namespace trading::market_data

