#include "concurrency/ThreadManager.hpp"

#include <pthread.h>
#include <sched.h>

namespace trading::concurrency {

ThreadManager::~ThreadManager() {
    joinAll();
}

bool ThreadManager::pinCurrentThreadToCpu(int cpuId) noexcept {
    if (cpuId < 0) return false;
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(cpuId, &cpuset);
    return pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset) == 0;
}

bool ThreadManager::setCurrentThreadName(const std::string& name) noexcept {
    std::string truncated = name.substr(0, 15);
    return pthread_setname_np(pthread_self(), truncated.c_str()) == 0;
}

void ThreadManager::spawn(const std::string& name, int cpuId, std::function<void()> fn) {
    threads_.emplace_back([name, cpuId, f = std::move(fn)]() {
        setCurrentThreadName(name);
        if (cpuId >= 0) {
            pinCurrentThreadToCpu(cpuId);
        }
        f();
    });
}

void ThreadManager::joinAll() {
    for (auto& t : threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
    threads_.clear();
}

} // namespace trading::concurrency

