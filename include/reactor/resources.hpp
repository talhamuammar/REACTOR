#pragma once

// Resource detection and the worker selection policy of the adaptive pool.
#include "reactor/workload.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

namespace reactor {

// Assumed cost of a worker apart from its task data. Deliberately above what was sampled.
constexpr std::uint64_t workerOverhead = 1 << 20;
// Part of the system's available memory that the adaptive pool leaves alone.
constexpr std::uint64_t memoryReserve = 128 << 20;

// CPUs this process may run on (its affinity mask), which can be fewer than the machine has.
unsigned availableCpus();

// MemAvailable of /proc/meminfo in bytes: what can be allocated without swapping. Empty if it
// cannot be read. It is not a cgroup limit.
std::optional<std::uint64_t> availableMemory();

// Estimated bytes one shared-memory worker needs for the largest task of the batch: overhead,
// plus the task's mapping (Memory) or its shared input and slot header (Data). Not exact.
std::uint64_t workerEstimate(std::span<const Task> tasks);

// How many workers memory allows. `budget` caps the estimated total of all workers. `available`
// is current MemAvailable, which already excludes what the `active` workers have touched, so it
// only limits how many more may be added, or how many must go when it drops below the reserve.
std::uint64_t memoryWorkers(std::uint64_t budget, std::uint64_t estimate, std::uint64_t available,
                            unsigned active);

// One worker per pending or running task, at least one, within every limit. 0 only if a limit
// is 0, which means no worker may be started.
unsigned selectWorkers(unsigned cpus, unsigned maximum, std::uint64_t memory, std::size_t demand);

}
