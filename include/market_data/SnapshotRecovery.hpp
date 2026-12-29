#pragma once

#include "common/Types.hpp"
#include "network/Protocol.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace trading::market_data {

inline constexpr uint16_t MSG_SNAPSHOT_REQUEST = 10;
inline constexpr uint16_t MSG_SNAPSHOT_HEADER  = 11;

#pragma pack(push, 1)

struct SnapshotRequestPacket {
    net::PacketHeader header;
    uint64_t          requestId;
};

struct SnapshotHeaderPacket {
    net::PacketHeader header;
    uint64_t          snapshotSeq; // Multicast seq included in this snapshot
    uint32_t          entryCount;  // Number of SnapshotEntryPacket records following
    uint32_t          symbolCount;
};

struct SnapshotEntryPacket {
    uint32_t symbolId;
    int64_t  price;
    uint32_t totalQuantity;
    uint32_t orderCount;
    uint8_t  side; // Side
    uint8_t  reserved[3];
};

#pragma pack(pop)

struct FullSnapshotResponse {
    bool                             ok{false};
    SeqNum                           snapshotSeq{0};
    uint32_t                         symbolCount{0};
    std::vector<SnapshotEntryPacket> entries;
};

// TCP client used by the recovery mechanism to fetch fresh snapshots of ALL
// stock orderbooks when the reorder buffer limit is exceeded.
class SnapshotRecoveryClient {
public:
    static FullSnapshotResponse fetchAllBooksSnapshot(const std::string& host,
                                                      uint16_t port,
                                                      uint64_t requestId = 1,
                                                      int timeoutMs = 2000);
};

} // namespace trading::market_data

