#pragma once

#include "common/Types.hpp"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

namespace trading::net {

inline constexpr uint32_t PROTOCOL_MAGIC   = 0x4B544B31U; // "KTK1"
inline constexpr uint16_t PROTOCOL_VERSION = 1;

enum class MsgType : uint16_t {
    MarketDataEvent = 1,
    OrderRequest    = 2,
    ExecutionReport = 3
};

// Fast 32-bit FNV-1a checksum over payload bytes for malformed packet detection
inline uint32_t computeChecksum(std::span<const uint8_t> bytes) noexcept {
    uint32_t hash = 2166136261U;
    for (uint8_t b : bytes) {
        hash ^= b;
        hash *= 16777619U;
    }
    return hash;
}

inline uint32_t computeChecksum(const void* data, std::size_t len) noexcept {
    return computeChecksum(std::span<const uint8_t>(static_cast<const uint8_t*>(data), len));
}

#pragma pack(push, 1)

struct PacketHeader {
    uint32_t magic;
    uint16_t version;
    uint16_t msgType;
    uint32_t payloadLen;
    uint32_t checksum;
};

struct MarketDataPacket {
    PacketHeader header;
    uint64_t     sequenceNumber;
    uint64_t     exchangeTimestampNs;
    uint64_t     orderId;
    uint32_t     symbolId;
    int64_t      price;
    uint32_t     quantity;
    uint8_t      side;       // Side
    uint8_t      eventType;  // EventType
    uint16_t     reserved;
};

struct OrderRequestPacket {
    PacketHeader header;
    uint64_t     clientOrderId;
    uint64_t     clientTimestampNs;
    uint32_t     symbolId;
    int64_t      price;
    uint32_t     quantity;
    uint8_t      side;       // Side
    uint8_t      action;     // 1=New, 2=Cancel, 3=Modify
    uint16_t     reserved;
};

struct ExecutionReportPacket {
    PacketHeader header;
    uint64_t     clientOrderId;
    uint64_t     exchangeOrderId;
    uint64_t     clientTimestampNs;
    uint64_t     exchangeTimestampNs;
    uint32_t     symbolId;
    int64_t      execPrice;
    uint32_t     filledQuantity;
    uint32_t     remainingQuantity;
    uint8_t      status;     // OrderStatus
    uint8_t      side;       // Side
    uint16_t     rejectCode;
};

#pragma pack(pop)

static_assert(sizeof(PacketHeader) == 16, "PacketHeader must be 16 bytes");
static_assert(sizeof(MarketDataPacket) == 60, "MarketDataPacket must be 60 bytes");
static_assert(sizeof(OrderRequestPacket) == 52, "OrderRequestPacket must be 52 bytes");
static_assert(sizeof(ExecutionReportPacket) == 72, "ExecutionReportPacket must be 72 bytes");

inline void finalizeMarketDataPacket(MarketDataPacket& pkt) noexcept {
    pkt.header.magic      = PROTOCOL_MAGIC;
    pkt.header.version    = PROTOCOL_VERSION;
    pkt.header.msgType    = static_cast<uint16_t>(MsgType::MarketDataEvent);
    pkt.header.payloadLen = sizeof(MarketDataPacket) - sizeof(PacketHeader);
    pkt.header.checksum   = computeChecksum(
        reinterpret_cast<const uint8_t*>(&pkt) + sizeof(PacketHeader),
        pkt.header.payloadLen);
}

inline void finalizeOrderRequestPacket(OrderRequestPacket& pkt) noexcept {
    pkt.header.magic      = PROTOCOL_MAGIC;
    pkt.header.version    = PROTOCOL_VERSION;
    pkt.header.msgType    = static_cast<uint16_t>(MsgType::OrderRequest);
    pkt.header.payloadLen = sizeof(OrderRequestPacket) - sizeof(PacketHeader);
    pkt.header.checksum   = computeChecksum(
        reinterpret_cast<const uint8_t*>(&pkt) + sizeof(PacketHeader),
        pkt.header.payloadLen);
}

inline void finalizeExecutionReportPacket(ExecutionReportPacket& pkt) noexcept {
    pkt.header.magic      = PROTOCOL_MAGIC;
    pkt.header.version    = PROTOCOL_VERSION;
    pkt.header.msgType    = static_cast<uint16_t>(MsgType::ExecutionReport);
    pkt.header.payloadLen = sizeof(ExecutionReportPacket) - sizeof(PacketHeader);
    pkt.header.checksum   = computeChecksum(
        reinterpret_cast<const uint8_t*>(&pkt) + sizeof(PacketHeader),
        pkt.header.payloadLen);
}

// Decoded event passed through the SPSC ring buffer (cache-line aligned)
struct alignas(CACHE_LINE_SIZE) MarketEvent {
    SeqNum      sequenceNumber{0};
    TimestampNs exchangeTimestampNs{0};
    TimestampNs receiveTimestampNs{0};
    OrderId     orderId{0};
    Price       price{0};
    SymbolId    symbolId{0};
    Quantity    quantity{0};
    Side        side{Side::Bid};
    EventType   eventType{EventType::NewOrder};
};

} // namespace trading::net
