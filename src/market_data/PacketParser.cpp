#include "market_data/PacketParser.hpp"

#include <cstring>

namespace trading::market_data {

ParseError PacketParser::parseMarketData(std::span<const uint8_t> bytes,
                                         net::MarketEvent& outEvent,
                                         TimestampNs receiveTsNs) noexcept {
    if (bytes.size() < sizeof(net::MarketDataPacket)) {
        return ParseError::TooSmall;
    }

    net::MarketDataPacket pkt{};
    std::memcpy(&pkt, bytes.data(), sizeof(net::MarketDataPacket));

    if (pkt.header.magic != net::PROTOCOL_MAGIC) {
        return ParseError::BadMagic;
    }
    if (pkt.header.version != net::PROTOCOL_VERSION) {
        return ParseError::BadVersion;
    }
    if (pkt.header.msgType != static_cast<uint16_t>(net::MsgType::MarketDataEvent)) {
        return ParseError::BadMsgType;
    }
    constexpr uint32_t expectedPayload = sizeof(net::MarketDataPacket) - sizeof(net::PacketHeader);
    if (pkt.header.payloadLen != expectedPayload) {
        return ParseError::BadPayloadLen;
    }

    const uint32_t csum = net::computeChecksum(bytes.subspan(sizeof(net::PacketHeader), expectedPayload));
    if (csum != pkt.header.checksum) {
        return ParseError::BadChecksum;
    }

    if (pkt.side > 1 || pkt.eventType < 1 || pkt.eventType > 7) {
        return ParseError::InvalidEnum;
    }

    outEvent.sequenceNumber      = pkt.sequenceNumber;
    outEvent.exchangeTimestampNs = pkt.exchangeTimestampNs;
    outEvent.receiveTimestampNs  = receiveTsNs;
    outEvent.orderId             = pkt.orderId;
    outEvent.symbolId            = pkt.symbolId;
    outEvent.price               = pkt.price;
    outEvent.quantity            = pkt.quantity;
    outEvent.side                = static_cast<Side>(pkt.side);
    outEvent.eventType           = static_cast<EventType>(pkt.eventType);

    return ParseError::None;
}

ParseError PacketParser::validateOrderRequest(std::span<const uint8_t> bytes,
                                              net::OrderRequestPacket& outPkt) noexcept {
    if (bytes.size() < sizeof(net::OrderRequestPacket)) {
        return ParseError::TooSmall;
    }
    std::memcpy(&outPkt, bytes.data(), sizeof(net::OrderRequestPacket));
    if (outPkt.header.magic != net::PROTOCOL_MAGIC) return ParseError::BadMagic;
    if (outPkt.header.version != net::PROTOCOL_VERSION) return ParseError::BadVersion;
    if (outPkt.header.msgType != static_cast<uint16_t>(net::MsgType::OrderRequest)) return ParseError::BadMsgType;

    constexpr uint32_t expectedPayload = sizeof(net::OrderRequestPacket) - sizeof(net::PacketHeader);
    if (outPkt.header.payloadLen != expectedPayload) return ParseError::BadPayloadLen;

    const uint32_t csum = net::computeChecksum(bytes.subspan(sizeof(net::PacketHeader), expectedPayload));
    if (csum != outPkt.header.checksum) return ParseError::BadChecksum;
    if (outPkt.side > 1 || outPkt.action < 1 || outPkt.action > 3) return ParseError::InvalidEnum;

    return ParseError::None;
}

ParseError PacketParser::validateExecutionReport(std::span<const uint8_t> bytes,
                                                 net::ExecutionReportPacket& outPkt) noexcept {
    if (bytes.size() < sizeof(net::ExecutionReportPacket)) {
        return ParseError::TooSmall;
    }
    std::memcpy(&outPkt, bytes.data(), sizeof(net::ExecutionReportPacket));
    if (outPkt.header.magic != net::PROTOCOL_MAGIC) return ParseError::BadMagic;
    if (outPkt.header.version != net::PROTOCOL_VERSION) return ParseError::BadVersion;
    if (outPkt.header.msgType != static_cast<uint16_t>(net::MsgType::ExecutionReport)) return ParseError::BadMsgType;

    constexpr uint32_t expectedPayload = sizeof(net::ExecutionReportPacket) - sizeof(net::PacketHeader);
    if (outPkt.header.payloadLen != expectedPayload) return ParseError::BadPayloadLen;

    const uint32_t csum = net::computeChecksum(bytes.subspan(sizeof(net::PacketHeader), expectedPayload));
    if (csum != outPkt.header.checksum) return ParseError::BadChecksum;
    if (outPkt.side > 1 || outPkt.status < 1 || outPkt.status > 5) return ParseError::InvalidEnum;

    return ParseError::None;
}

ParseError PacketParser::parseMarketData(const uint8_t* buffer,
                                         std::size_t len,
                                         net::MarketEvent& outEvent,
                                         TimestampNs receiveTsNs) noexcept {
    if (!buffer) return ParseError::TooSmall;
    return parseMarketData(std::span<const uint8_t>(buffer, len), outEvent, receiveTsNs);
}

ParseError PacketParser::validateOrderRequest(const uint8_t* buffer,
                                              std::size_t len,
                                              net::OrderRequestPacket& outPkt) noexcept {
    if (!buffer) return ParseError::TooSmall;
    return validateOrderRequest(std::span<const uint8_t>(buffer, len), outPkt);
}

ParseError PacketParser::validateExecutionReport(const uint8_t* buffer,
                                                 std::size_t len,
                                                 net::ExecutionReportPacket& outPkt) noexcept {
    if (!buffer) return ParseError::TooSmall;
    return validateExecutionReport(std::span<const uint8_t>(buffer, len), outPkt);
}

} // namespace trading::market_data
