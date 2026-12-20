#include "reactor/thread_pool.hpp"

#include <utility>

namespace reactor {

ThreadPool::ThreadPool(unsigned count) {
    // If a thread cannot start, the jthreads already created are stopped and joined.
    threads.reserve(count);
    for (unsigned i = 0; i < count; ++i)
        threads.emplace_back([this](std::stop_token stop) { work(stop); });
}

ThreadPool::~ThreadPool() {
    {
        std::lock_guard guard(lock);
        jobs.clear();
    }
    for (auto& thread : threads)
        thread.request_stop();
    threads.clear();
}

void ThreadPool::submit(std::function<void()> job) {
    {
        std::lock_guard guard(lock);
        jobs.push_back(std::move(job));
        ++pending;
    }
    ready.notify_one();
}

bool ThreadPool::wait(std::chrono::seconds stall) {
    std::unique_lock guard(lock);
    // Woken only once the queue drains; after each quiet interval, check that jobs still finish.
    std::size_t seen = finished;
    while (!done.wait_for(guard, stall, [this] { return pending == 0; })) {
        if (finished == seen)
            return false;
        seen = finished;
    }
    if (error)
        std::rethrow_exception(std::exchange(error, nullptr));
    return true;
}

void ThreadPool::work(std::stop_token stop) {
    std::unique_lock guard(lock);
    // The stop_token overload wakes idle threads on request_stop() with no lost wake-up.
    while (ready.wait(guard, stop, [this] { return !jobs.empty(); })) {
        if (stop.stop_requested())
            return;
        auto job = std::move(jobs.front());
        jobs.pop_front();
        guard.unlock();

        std::exception_ptr failure;
        try {
            job();
        } catch (...) {
            failure = std::current_exception();
        }

        guard.lock();
        if (failure && !error)
            error = failure;
        ++finished;
        if (--pending == 0)
            done.notify_all();
    }
}

}
