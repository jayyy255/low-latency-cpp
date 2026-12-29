cmake_minimum_required(VERSION 3.16)
project(low_latency_trading_infrastructure VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(ENABLE_ASAN "Build with AddressSanitizer + UBSan" OFF)
option(ENABLE_TSAN "Build with ThreadSanitizer" OFF)

find_package(Threads REQUIRED)

add_compile_options(-Wall -Wextra -Wpedantic)

if(CMAKE_BUILD_TYPE STREQUAL "Release")
    add_compile_options(-O3 -march=native -fno-omit-frame-pointer)
endif()

if(ENABLE_ASAN)
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=address,undefined)
elseif(ENABLE_TSAN)
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=thread)
endif()

# Core trading infrastructure library
add_library(trading_core STATIC
    src/common/Config.cpp
    src/network/TCPServer.cpp
    src/network/TCPClient.cpp
    src/network/UDPReceiver.cpp
    src/network/MulticastReceiver.cpp
    src/market_data/SequenceValidator.cpp
    src/market_data/PacketParser.cpp
    src/market_data/FeedHandler.cpp
    src/market_data/ReorderBuffer.cpp
    src/market_data/VenuePipeline.cpp
    src/market_data/SnapshotRecovery.cpp
    src/market_data/V2MarketHandler.cpp
    src/orderbook/PriceLevel.cpp
    src/orderbook/OrderBook.cpp
    src/order_entry/OrderSender.cpp
    src/concurrency/RingBuffer.cpp
    src/concurrency/MPSCQueue.cpp
    src/concurrency/ThreadManager.cpp
    src/monitoring/AsyncLogger.cpp
    src/monitoring/Metrics.cpp
)

target_include_directories(trading_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(trading_core PUBLIC Threads::Threads)

# Exchange simulator library
add_library(exchange_sim_lib STATIC
    exchange_simulator/MarketDataPublisher.cpp
    exchange_simulator/MatchingEngine.cpp
    exchange_simulator/OrderReceiver.cpp
)
target_include_directories(exchange_sim_lib PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/exchange_simulator
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(exchange_sim_lib PUBLIC trading_core)

# Main executables
add_executable(exchange_sim exchange_simulator/exchange_sim_main.cpp)
target_link_libraries(exchange_sim PRIVATE exchange_sim_lib)

add_executable(feed_subscriber src/apps/feed_subscriber_main.cpp)
target_link_libraries(feed_subscriber PRIVATE trading_core)

add_executable(order_gateway src/apps/order_gateway_main.cpp)
target_link_libraries(order_gateway PRIVATE trading_core)

# Version 1 Active Architecture Executables (preserved alongside original apps)
add_executable(v1_venue_sim exchange_simulator/v1_venue_sim_main.cpp)
target_link_libraries(v1_venue_sim PRIVATE trading_core)

add_executable(v1_market_data src/apps/v1_market_data_main.cpp)
target_link_libraries(v1_market_data PRIVATE trading_core)

add_executable(v1_order_entry src/apps/v1_order_entry_main.cpp)
target_link_libraries(v1_order_entry PRIVATE trading_core)

# Version 2 Revised Single-SPSC Multicast + Atomic SeqLock + Snapshot Recovery Executables
add_executable(v2_multicast_sim exchange_simulator/v2_multicast_sim_main.cpp)
target_link_libraries(v2_multicast_sim PRIVATE trading_core)

add_executable(v2_market_handler src/apps/v2_market_handler_main.cpp)
target_link_libraries(v2_market_handler PRIVATE trading_core)

# Unit & Integration Tests
enable_testing()

function(add_trading_test target_name src_file)
    add_executable(${target_name} ${src_file})
    target_link_libraries(${target_name} PRIVATE trading_core exchange_sim_lib)
    add_test(NAME ${target_name} COMMAND ${target_name})
endfunction()

add_trading_test(test_protocol_parser    tests/test_protocol_parser.cpp)
add_trading_test(test_sequence_validator tests/test_sequence_validator.cpp)
add_trading_test(test_orderbook          tests/test_orderbook.cpp)
add_trading_test(test_ring_buffer        tests/test_ring_buffer.cpp)
add_trading_test(test_object_pool        tests/test_object_pool.cpp)
add_trading_test(test_async_logger       tests/test_async_logger.cpp)
add_trading_test(test_integration        tests/test_integration.cpp)
add_trading_test(test_reorder_buffer     tests/test_reorder_buffer.cpp)
add_trading_test(test_mpsc_queue         tests/test_mpsc_queue.cpp)
add_trading_test(test_v1_integration     tests/test_v1_integration.cpp)
add_trading_test(test_v2_seqlock_recovery tests/test_v2_seqlock_recovery.cpp)

# Performance Benchmarks
function(add_trading_bench target_name src_file)
    add_executable(${target_name} ${src_file})
    target_link_libraries(${target_name} PRIVATE trading_core)
endfunction()

add_trading_bench(bench_ringbuffer_vs_mutex benchmarks/bench_ringbuffer_vs_mutex.cpp)
add_trading_bench(bench_orderbook           benchmarks/bench_orderbook.cpp)
add_trading_bench(bench_packet_parser       benchmarks/bench_packet_parser.cpp)
add_trading_bench(bench_e2e_pipeline        benchmarks/bench_e2e_pipeline.cpp)
add_trading_bench(bench_perf_profiler       benchmarks/bench_perf_profiler.cpp)
add_trading_bench(bench_v1_queues           benchmarks/bench_v1_queues.cpp)

