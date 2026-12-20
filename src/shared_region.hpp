#pragma once

// The shared memory of the shm pool: one slot per worker in a single memfd mapping.
#include "process_util.hpp"
#include "reactor/task_context.hpp"
#include "reactor/util.hpp"
#include "reactor/workload.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <new>
#include <span>
#include <string>
#include <sys/mman.h>
#include <unistd.h>

namespace reactor {

// Slot header. The input payload follows on the next page. It holds no pointers, so it would
// remain valid even if a process mapped the region at another address.
struct Slot {
    // ResetFailed: the task finished (result is valid) but the worker could not reset its state
    // and has stopped taking tasks.
    enum State : std::uint32_t { Idle, Ready, Done, ResetFailed };

    // A release store publishes the writes before it to the process whose acquire load sees it.
    // The eventfds only do the sleeping and waking.
    std::atomic<std::uint32_t> state{Idle};
    Task task{};
    std::uint32_t attempt = 0;   // 0 for the first run of the task, 1 for its first retry
    std::uint64_t result = 0;
    // Adaptive workers only: their reset figures so far, written before each Done or ResetFailed
    // is published, and the reason for a failure.
    ResetStats stats;
    // The reclaim figures of the same worker. A worker also reclaims while idle, after its last
    // Done, so these are atomics that it updates at any time; stats holds the rest.
    std::atomic<std::uint64_t> reclaims{0}, advised{0}, failures{0}, touched{0};
    char reason[96] = {};
};
// A lock-based atomic would keep its lock in one process and not work between two.
static_assert(std::atomic<std::uint32_t>::is_always_lock_free);

// Created before fork(), so every worker inherits the mapping. Unmapped on scope exit.
class SharedRegion {
public:
    SharedRegion() = default;
    SharedRegion(const SharedRegion&) = delete;
    SharedRegion& operator=(const SharedRegion&) = delete;
    ~SharedRegion() {
        if (base != nullptr)
            ::munmap(base, bytes);
    }

    // capacity is the largest input payload in bytes; it may be 0.
    std::expected<void, std::string> create(std::size_t slots, std::size_t capacity) {
        auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
        if (slots == 0 || slots > maxSlots || capacity > maxPayloadKib * 1024)
            return std::unexpected("invalid shared region size");
        header = page;
        stride = header + (capacity + page - 1) / page * page;
        std::size_t total = slots * stride;   // cannot overflow within the limits above

        // The mapping keeps the memory alive, so the descriptor is closed on return.
        Fd file(::memfd_create("reactor-slots", MFD_CLOEXEC));
        if (file.get() < 0)
            return std::unexpected(sysError("memfd_create"));
        if (::ftruncate(file.get(), static_cast<off_t>(total)) != 0)
            return std::unexpected(sysError("ftruncate"));
        // MAP_SHARED: writes are seen by every process holding the mapping, not copied on write.
        void* mem = ::mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, file.get(), 0);
        if (mem == MAP_FAILED)
            return std::unexpected(sysError("mmap"));
        base = static_cast<std::byte*>(mem);
        bytes = total;
        for (std::size_t i = 0; i < slots; ++i)
            ::new (base + i * stride) Slot;
        return {};
    }

    Slot& slot(std::size_t i) const {
        return *std::launder(reinterpret_cast<Slot*>(base + i * stride));
    }
    // Slot i's input, `len` bytes of it; len must not exceed the capacity.
    std::span<std::uint64_t> payload(std::size_t i, std::size_t len) const {
        auto* words = reinterpret_cast<std::uint64_t*>(base + i * stride + header);
        return {words, len / sizeof(std::uint64_t)};
    }

    // Frees the memory behind slot i's input, which unmapping a worker alone does not do for
    // shared memory. MADV_REMOVE punches a hole in the memfd; a later write gets zeroed pages.
    // Only for a slot whose worker is gone. Failure just leaves the pages resident.
    void release(std::size_t i) const {
        if (stride > header)
            ::madvise(base + i * stride + header, stride - header, MADV_REMOVE);
    }

private:
    static constexpr std::size_t maxSlots = 4096;

    std::byte* base = nullptr;
    std::size_t bytes = 0, header = 0, stride = 0;
};

}
