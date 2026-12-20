#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <exception>
#include <functional>
#include <mutex>
#include <stop_token>
#include <thread>
#include <vector>

namespace reactor {

// Fixed set of threads draining one FIFO queue.
class ThreadPool {
public:
    explicit ThreadPool(unsigned count);
    // Discards jobs not yet started, then joins; a job already running is left to finish.
    ~ThreadPool();
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    void submit(std::function<void()> job);
    // Waits for all submitted jobs. Returns false if a whole `stall` interval passes with none
    // finishing, and rethrows the first exception a job threw.
    bool wait(std::chrono::seconds stall);

private:
    void work(std::stop_token stop);

    std::mutex lock;
    std::condition_variable_any ready;   // a job was queued or stop was requested
    std::condition_variable done;        // the last pending job finished
    std::deque<std::function<void()>> jobs;
    std::size_t pending = 0;             // queued plus running
    std::size_t finished = 0;
    std::exception_ptr error;
    std::vector<std::jthread> threads;   // last member: joined before the state above dies
};

}
