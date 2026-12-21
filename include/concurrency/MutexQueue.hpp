#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>

namespace trading::concurrency {

// Baseline mutex-protected bounded queue for benchmarking against SPSCRingBuffer.
template <typename T>
class MutexQueue {
public:
    explicit MutexQueue(std::size_t capacity) : capacity_(capacity) {}

    bool tryPush(const T& item) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.size() >= capacity_) {
            ++overflowCount_;
            return false;
        }
        queue_.push_back(item);
        return true;
    }

    bool tryPop(T& out) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.empty()) {
            return false;
        }
        out = queue_.front();
        queue_.pop_front();
        return true;
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.size();
    }

    uint64_t overflowCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return overflowCount_;
    }

private:
    std::size_t        capacity_;
    mutable std::mutex mutex_;
    std::deque<T>      queue_;
    uint64_t           overflowCount_{0};
};

} // namespace trading::concurrency

