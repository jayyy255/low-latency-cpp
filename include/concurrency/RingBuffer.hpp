#pragma once

#include "common/Types.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <vector>

namespace trading::concurrency {

inline constexpr std::size_t nextPowerOfTwo(std::size_t n) noexcept {
    if (n <= 1) return 2;
    --n;
    n |= n >> 1;
    n |= n >> 2;
    n |= n >> 4;
    n |= n >> 8;
    n |= n >> 16;
    if constexpr (sizeof(std::size_t) == 8) {
        n |= n >> 32;
    }
    return n + 1;
}

// Lock-free Single-Producer Single-Consumer (SPSC) Ring Buffer.
// - Cache-line aligned head and tail indices eliminate false sharing.
// - Acquire-release memory ordering avoids full memory fences on x86_64.
// - Preallocated contiguous storage: zero dynamic allocation after construction.
// - Tracks overflow (dropped events) and peak occupancy.
template <typename T>
class SPSCRingBuffer {
public:
    explicit SPSCRingBuffer(std::size_t requestedCapacity)
        : capacity_(nextPowerOfTwo(requestedCapacity)),
          mask_(capacity_ - 1),
          buffer_(capacity_),
          head_(0),
          cachedTail_(0),
          tail_(0),
          cachedHead_(0),
          overflowCount_(0),
          peakOccupancy_(0) {}

    SPSCRingBuffer(const SPSCRingBuffer&) = delete;
    SPSCRingBuffer& operator=(const SPSCRingBuffer&) = delete;

    // Called by Producer thread only
    bool tryPush(const T& item) noexcept(std::is_nothrow_copy_assignable_v<T>) {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        const std::size_t nextTail = (tail + 1) & mask_;

        if (nextTail == cachedHead_) {
            cachedHead_ = head_.load(std::memory_order_acquire);
            if (nextTail == cachedHead_) {
                overflowCount_.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
        }

        buffer_[tail] = item;
        tail_.store(nextTail, std::memory_order_release);

        if ((nextTail & 0xFF) == 0) {
            const std::size_t approxHead = head_.load(std::memory_order_relaxed);
            const std::size_t occ = (nextTail - approxHead) & mask_;
            std::size_t peak = peakOccupancy_.load(std::memory_order_relaxed);
            if (occ > peak) {
                peakOccupancy_.store(occ, std::memory_order_relaxed);
            }
        }
        return true;
    }

    // Called by Consumer thread only
    bool tryPop(T& out) noexcept(std::is_nothrow_copy_assignable_v<T>) {
        const std::size_t head = head_.load(std::memory_order_relaxed);
        if (head == cachedTail_) {
            cachedTail_ = tail_.load(std::memory_order_acquire);
            if (head == cachedTail_) {
                return false;
            }
        }

        out = buffer_[head];
        head_.store((head + 1) & mask_, std::memory_order_release);
        return true;
    }

    std::size_t sizeApprox() const noexcept {
        const std::size_t t = tail_.load(std::memory_order_acquire);
        const std::size_t h = head_.load(std::memory_order_acquire);
        return (t - h) & mask_;
    }

    std::size_t capacity() const noexcept { return capacity_ - 1; }
    bool        emptyApprox() const noexcept { return sizeApprox() == 0; }
    uint64_t    overflowCount() const noexcept { return overflowCount_.load(std::memory_order_relaxed); }
    std::size_t peakOccupancy() const noexcept { return peakOccupancy_.load(std::memory_order_relaxed); }

    double utilizationPct() const noexcept {
        return capacity() == 0 ? 0.0 : (100.0 * static_cast<double>(sizeApprox()) / static_cast<double>(capacity()));
    }

    double peakUtilizationPct() const noexcept {
        return capacity() == 0 ? 0.0 : (100.0 * static_cast<double>(peakOccupancy()) / static_cast<double>(capacity()));
    }

private:
    const std::size_t capacity_;
    const std::size_t mask_;
    std::vector<T>    buffer_;

    // Separate cache lines to prevent false sharing between producer and consumer
    alignas(CACHE_LINE_SIZE) std::atomic<std::size_t> head_;
    std::size_t cachedTail_;

    alignas(CACHE_LINE_SIZE) std::atomic<std::size_t> tail_;
    std::size_t cachedHead_;

    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> overflowCount_;
    std::atomic<std::size_t> peakOccupancy_;
};

} // namespace trading::concurrency
