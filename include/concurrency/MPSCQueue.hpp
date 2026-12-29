#pragma once

#include "common/Types.hpp"
#include "concurrency/RingBuffer.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <vector>

namespace trading::concurrency {

// Bounded, preallocated, lock-free Multi-Producer Single-Consumer (MPSC) Queue.
// Based on Dmitry Vyukov's bounded MPMC/MPSC sequence-slot ring buffer:
// - Preallocated power-of-2 cell array (zero hot-path heap allocations).
// - Multiple producers claim slots atomically via CAS on enqueuePos_.
// - Single consumer pops lock-free via dequeuePos_ with acquire-release ordering.
// - Explicit queue-full detection (returns false, increments overflowCount_, no silent drops).
template <typename T>
class MPSCQueue {
public:
    explicit MPSCQueue(std::size_t requestedCapacity)
        : capacity_(nextPowerOfTwo(requestedCapacity)),
          mask_(capacity_ - 1),
          cells_(capacity_),
          enqueuePos_(0),
          dequeuePos_(0),
          overflowCount_(0),
          peakOccupancy_(0) {
        for (std::size_t i = 0; i < capacity_; ++i) {
            cells_[i].sequence.store(i, std::memory_order_relaxed);
        }
    }

    MPSCQueue(const MPSCQueue&) = delete;
    MPSCQueue& operator=(const MPSCQueue&) = delete;

    // Safe to call concurrently from multiple producer threads.
    bool tryPush(const T& item) noexcept(std::is_nothrow_copy_assignable_v<T>) {
        Cell* cell = nullptr;
        std::size_t pos = enqueuePos_.load(std::memory_order_relaxed);

        while (true) {
            cell = &cells_[pos & mask_];
            const std::size_t seq = cell->sequence.load(std::memory_order_acquire);
            const std::ptrdiff_t diff = static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(pos);

            if (diff == 0) {
                if (enqueuePos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                // Queue is full
                overflowCount_.fetch_add(1, std::memory_order_relaxed);
                return false;
            } else {
                pos = enqueuePos_.load(std::memory_order_relaxed);
            }
        }

        cell->data = item;
        cell->sequence.store(pos + 1, std::memory_order_release);

        if ((pos & 0xFF) == 0) {
            const std::size_t deq = dequeuePos_.load(std::memory_order_relaxed);
            if (pos + 1 >= deq) {
                const std::size_t occ = (pos + 1) - deq;
                std::size_t peak = peakOccupancy_.load(std::memory_order_relaxed);
                while (occ > peak && !peakOccupancy_.compare_exchange_weak(peak, occ, std::memory_order_relaxed)) {
                }
            }
        }
        return true;
    }

    // Called by the SINGLE consumer thread only.
    bool tryPop(T& out) noexcept(std::is_nothrow_copy_assignable_v<T>) {
        const std::size_t pos = dequeuePos_.load(std::memory_order_relaxed);
        Cell& cell = cells_[pos & mask_];
        const std::size_t seq = cell.sequence.load(std::memory_order_acquire);
        const std::ptrdiff_t diff = static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(pos + 1);

        if (diff < 0) {
            return false; // Empty (or producer still writing into this slot)
        }

        out = cell.data;
        cell.sequence.store(pos + mask_ + 1, std::memory_order_release);
        dequeuePos_.store(pos + 1, std::memory_order_relaxed);
        return true;
    }

    std::size_t capacity() const noexcept { return capacity_; }

    std::size_t sizeApprox() const noexcept {
        const std::size_t enq = enqueuePos_.load(std::memory_order_acquire);
        const std::size_t deq = dequeuePos_.load(std::memory_order_acquire);
        return enq >= deq ? (enq - deq) : 0;
    }

    bool        emptyApprox() const noexcept { return sizeApprox() == 0; }
    uint64_t    overflowCount() const noexcept { return overflowCount_.load(std::memory_order_relaxed); }
    std::size_t peakOccupancy() const noexcept { return peakOccupancy_.load(std::memory_order_relaxed); }

    double peakUtilizationPct() const noexcept {
        return capacity_ == 0 ? 0.0 : (100.0 * static_cast<double>(peakOccupancy()) / static_cast<double>(capacity_));
    }

private:
    struct alignas(CACHE_LINE_SIZE) Cell {
        std::atomic<std::size_t> sequence{0};
        T                        data{};
    };

    const std::size_t capacity_;
    const std::size_t mask_;
    std::vector<Cell> cells_;

    alignas(CACHE_LINE_SIZE) std::atomic<std::size_t> enqueuePos_;
    alignas(CACHE_LINE_SIZE) std::atomic<std::size_t> dequeuePos_;
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t>    overflowCount_;
    std::atomic<std::size_t>                          peakOccupancy_;
};

} // namespace trading::concurrency

