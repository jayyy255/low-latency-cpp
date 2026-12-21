#include "test_framework.hpp"
#include "market_data/PacketParser.hpp"
#include "network/Protocol.hpp"

using namespace trading;
using namespace trading::net;
using namespace trading::market_data;

TEST_CASE(ValidMarketDataPacketRoundTrip) {
    MarketDataPacket pkt{};
    pkt.sequenceNumber      = 42;
    pkt.exchangeTimestampNs = 123456789ULL;
    pkt.orderId             = 999;
    pkt.symbolId            = 3;
    pkt.price               = 10525;
    pkt.quantity            = 250;
    pkt.side                = static_cast<uint8_t>(Side::Bid);
    pkt.eventType           = static_cast<uint8_t>(EventType::NewOrder);
    finalizeMarketDataPacket(pkt);

    MarketEvent ev{};
    auto err = PacketParser::parseMarketData(reinterpret_cast<const uint8_t*>(&pkt), sizeof(pkt), ev, 999999ULL);
    EXPECT_EQ(static_cast<int>(err), static_cast<int>(ParseError::None));
    EXPECT_EQ(ev.sequenceNumber, 42ULL);
    EXPECT_EQ(ev.orderId, 999ULL);
    EXPECT_EQ(ev.symbolId, 3U);
    EXPECT_EQ(ev.price, 10525);
    EXPECT_EQ(ev.quantity, 250U);
    EXPECT_EQ(static_cast<int>(ev.side), static_cast<int>(Side::Bid));
    EXPECT_EQ(static_cast<int>(ev.eventType), static_cast<int>(EventType::NewOrder));
    EXPECT_EQ(ev.receiveTimestampNs, 999999ULL);
}

TEST_CASE(MalformedPacketDetection) {
    MarketDataPacket pkt{};
    pkt.sequenceNumber = 1;
    pkt.side           = 0;
    pkt.eventType      = 1;
    finalizeMarketDataPacket(pkt);

    MarketEvent ev{};

    // Too small
    EXPECT_EQ(static_cast<int>(PacketParser::parseMarketData(reinterpret_cast<const uint8_t*>(&pkt), 10, ev, 0)),
              static_cast<int>(ParseError::TooSmall));

    // Bad magic
    auto badMagic = pkt;
    badMagic.header.magic = 0x11223344U;
    EXPECT_EQ(static_cast<int>(PacketParser::parseMarketData(reinterpret_cast<const uint8_t*>(&badMagic), sizeof(badMagic), ev, 0)),
              static_cast<int>(ParseError::BadMagic));

    // Bad checksum
    auto badCsum = pkt;
    badCsum.header.checksum ^= 0xFFU;
    EXPECT_EQ(static_cast<int>(PacketParser::parseMarketData(reinterpret_cast<const uint8_t*>(&badCsum), sizeof(badCsum), ev, 0)),
              static_cast<int>(ParseError::BadChecksum));

    // Payload tampering caught by checksum
    auto tampered = pkt;
    tampered.price = 999999;
    EXPECT_EQ(static_cast<int>(PacketParser::parseMarketData(reinterpret_cast<const uint8_t*>(&tampered), sizeof(tampered), ev, 0)),
              static_cast<int>(ParseError::BadChecksum));

    // Invalid enum (with valid checksum)
    auto badEnum = pkt;
    badEnum.side = 5;
    finalizeMarketDataPacket(badEnum);
    EXPECT_EQ(static_cast<int>(PacketParser::parseMarketData(reinterpret_cast<const uint8_t*>(&badEnum), sizeof(badEnum), ev, 0)),
              static_cast<int>(ParseError::InvalidEnum));
}

TEST_CASE(OrderRequestAndExecReportValidation) {
    OrderRequestPacket req{};
    req.clientOrderId = 7;
    req.symbolId      = 1;
    req.price         = 10050;
    req.quantity      = 50;
    req.side          = 0;
    req.action        = 1;
    finalizeOrderRequestPacket(req);

    OrderRequestPacket outReq{};
    EXPECT_EQ(static_cast<int>(PacketParser::validateOrderRequest(reinterpret_cast<const uint8_t*>(&req), sizeof(req), outReq)),
              static_cast<int>(ParseError::None));

    ExecutionReportPacket rep{};
    rep.clientOrderId   = 7;
    rep.exchangeOrderId = 100001;
    rep.status          = static_cast<uint8_t>(OrderStatus::Filled);
    rep.side            = 0;
    finalizeExecutionReportPacket(rep);

    ExecutionReportPacket outRep{};
    EXPECT_EQ(static_cast<int>(PacketParser::validateExecutionReport(reinterpret_cast<const uint8_t*>(&rep), sizeof(rep), outRep)),
              static_cast<int>(ParseError::None));
}

int main() {
    return trading::test::runAllTests();
}

