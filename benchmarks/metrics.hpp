#pragma once

#include "reactor/util.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <sys/types.h>

namespace reactor {

// Microseconds. Percentiles are nearest-rank, so each is an observed value.
struct Latency {
    double mean = 0, p50 = 0, p95 = 0, p99 = 0;
};

Latency summarize(std::span<const std::chrono::nanoseconds> times);

struct Memory {
    std::uint64_t rssKib = 0, pssKib = 0;
};

// Rss and Pss of a /proc/PID/smaps_rollup text; empty if either is missing.
std::optional<Memory> parseRollup(std::string_view text);
// Empty if the process has gone, is a zombie or may not be inspected.
std::optional<Memory> readRollup(pid_t pid);

// Peaks over the samples of one sampler. RSS and PSS peaks may come from different samples.
struct MemoryReport {
    std::uint64_t peakRssKib = 0, peakPssKib = 0, peakProcesses = 0, samples = 0;

    void merge(const MemoryReport& other) {
        peakRssKib = std::max(peakRssKib, other.peakRssKib);
        peakPssKib = std::max(peakPssKib, other.peakPssKib);
        peakProcesses = std::max(peakProcesses, other.peakProcesses);
        samples += other.samples;
    }
};

// Adds one sample of pid and its direct children, leaving out `skip`. Nothing is counted if pid
// itself cannot be read; a child that vanishes is simply left out.
void sampleTree(pid_t pid, pid_t skip, MemoryReport& report);

// Runs reactor_sampler against the calling process until stop().
class MemorySampler {
public:
    MemorySampler() = default;
    MemorySampler(const MemorySampler&) = delete;
    MemorySampler& operator=(const MemorySampler&) = delete;
    ~MemorySampler();   // kills and reaps a sampler that was not stopped

    // Returns once the first sample has been taken.
    std::expected<void, std::string> start(const std::string& path, unsigned intervalMs);
    std::expected<MemoryReport, std::string> stop();

private:
    bool receive(void* data, std::size_t len);
    void reap();
    void kill();   // no-op without a running sampler

    pid_t pid = -1;
    Fd control;   // shutting it down tells the sampler to report and exit
    Fd results;
};

}
