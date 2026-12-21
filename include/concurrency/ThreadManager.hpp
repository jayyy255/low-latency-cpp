#pragma once

#include <functional>
#include <string>
#include <thread>
#include <vector>

namespace trading::concurrency {

class ThreadManager {
public:
    ThreadManager() = default;
    ~ThreadManager();

    ThreadManager(const ThreadManager&) = delete;
    ThreadManager& operator=(const ThreadManager&) = delete;

    // Pin current thread to a specific CPU core (Linux pthread_setaffinity_np).
    static bool pinCurrentThreadToCpu(int cpuId) noexcept;

    // Set Linux thread name (up to 15 chars).
    static bool setCurrentThreadName(const std::string& name) noexcept;

    // Spawn a managed worker thread optionally pinned to cpuId (>= 0).
    void spawn(const std::string& name, int cpuId, std::function<void()> fn);

    void joinAll();
    std::size_t count() const noexcept { return threads_.size(); }

private:
    std::vector<std::thread> threads_;
};

} // namespace trading::concurrency

