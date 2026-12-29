#pragma once

#include "common/Types.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

namespace trading {

// Fixed-capacity preallocated slab object pool.
// Zero dynamic heap allocations on acquire/release in the hot path.
// Uses an intrusive free-list over aligned contiguous storage for cache locality.
template <typename T>
class ObjectPool {
public:
    explicit ObjectPool(std::size_t capacity)
        : capacity_(capacity),
          storage_(capacity),
          freeHead_(0),
          inUse_(0),
          exhaustionCount_(0) {
        if (capacity_ == 0) {
            freeHead_ = INVALID_INDEX;
            return;
        }
        for (std::size_t i = 0; i + 1 < capacity_; ++i) {
            storage_[i].nextFree = i + 1;
        }
        storage_[capacity_ - 1].nextFree = INVALID_INDEX;
    }

    ~ObjectPool() = default;

    ObjectPool(const ObjectPool&) = delete;
    ObjectPool& operator=(const ObjectPool&) = delete;

    template <typename... Args>
    T* acquire(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args...>) {
        if (freeHead_ == INVALID_INDEX) {
            ++exhaustionCount_;
            return nullptr;
        }
        const std::size_t idx = freeHead_;
        freeHead_ = storage_[idx].nextFree;
        ++inUse_;
        void* mem = static_cast<void*>(storage_[idx].raw);
        return ::new (mem) T(std::forward<Args>(args)...);
    }

    void release(T* ptr) noexcept {
        if (!ptr) return;
        ptr->~T();
        const auto base = reinterpret_cast<std::uintptr_t>(storage_.data());
        const auto addr = reinterpret_cast<std::uintptr_t>(ptr);
        const std::size_t idx = (addr - base) / sizeof(Slot);
        storage_[idx].nextFree = freeHead_;
        freeHead_ = idx;
        --inUse_;
    }

    std::size_t capacity() const noexcept { return capacity_; }
    std::size_t inUse() const noexcept { return inUse_; }
    std::size_t available() const noexcept { return capacity_ - inUse_; }
    uint64_t    exhaustionCount() const noexcept { return exhaustionCount_; }
    double      utilizationPct() const noexcept {
        return capacity_ == 0 ? 0.0 : (100.0 * static_cast<double>(inUse_) / static_cast<double>(capacity_));
    }

    const void* baseAddress() const noexcept { return static_cast<const void*>(storage_.data()); }
    std::size_t slotStride() const noexcept { return sizeof(Slot); }
    std::size_t freeHeadIndex() const noexcept { return freeHead_; }

private:
    static constexpr std::size_t INVALID_INDEX = ~static_cast<std::size_t>(0);

    struct alignas(alignof(T) > alignof(std::size_t) ? alignof(T) : alignof(std::size_t)) Slot {
        union {
            alignas(T) unsigned char raw[sizeof(T)];
            std::size_t nextFree;
        };
    };

    std::size_t       capacity_;
    std::vector<Slot> storage_;
    std::size_t       freeHead_;
    std::size_t       inUse_;
    uint64_t          exhaustionCount_;
};

} // namespace trading

