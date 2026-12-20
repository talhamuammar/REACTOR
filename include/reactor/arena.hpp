#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>
#include <vector>

namespace reactor {

// Capacity is virtual address space mapped, not resident memory: a page costs RAM only once a
// task has written to it, and keeps costing it after reset() until reclaim() or destruction.
// `touched` is an estimate of those pages: every byte handed out is assumed to have been written.
struct ArenaStats {
    std::uint64_t capacity = 0;   // bytes mapped
    std::uint64_t used = 0;       // handed out since the last reset, padding included
    std::uint64_t last = 0;       // `used` of the task before the last reset
    std::uint64_t peak = 0;       // largest `used` seen
    std::uint64_t touched = 0;    // estimated resident bytes (page-rounded high-water marks)
    std::uint64_t allocs = 0;     // successful allocations
    std::uint64_t mappings = 0;   // mmap() calls; allocs - mappings were served by reused memory
    std::uint64_t reclaims = 0;   // madvise() calls that succeeded
    std::uint64_t advised = 0;    // bytes those calls covered; not necessarily bytes freed
    std::uint64_t failures = 0;   // madvise() calls that failed
};

// Bump-pointer allocator over private anonymous mappings, for the temporary memory of one task.
// reset() only moves the allocation position back: the mappings stay for the next task, and the
// old contents are NOT cleared, so a task must write memory before it reads it.
class Arena {
public:
    static constexpr std::size_t defaultLimit = std::size_t{16} << 30;

    // limit caps the total mapped bytes. Nothing is mapped until the first allocation.
    explicit Arena(std::size_t cap = defaultLimit) : limit(cap) {}
    Arena(const Arena&) = delete;
    Arena& operator=(const Arena&) = delete;
    ~Arena();

    // bytes > 0; align a power of two up to the page size. The memory is not initialized.
    // Fails for a bad request, when the limit would be exceeded or when mmap() fails.
    std::expected<std::byte*, std::string> alloc(std::size_t bytes, std::size_t align = 16);
    void reset();

    // Gives back the pages of memory that is not in use, keeping `keep` bytes of the warmest
    // pages (the start of the first chunks) resident for the next task. Uses madvise(
    // MADV_DONTNEED) on private anonymous pages: the mapping and its addresses stay valid and
    // the next access gets a zeroed page. Returns the bytes advised. On failure the range stays
    // as it was (counted as resident) and the error is returned.
    std::expected<std::uint64_t, std::string> reclaim(std::size_t keep = 0);
    const ArenaStats& stats() const { return counts; }

private:
    struct Chunk {
        std::byte* base;
        std::size_t size, used, touched;   // touched: high-water mark of used since reclaim
    };

    std::vector<Chunk> chunks;
    std::size_t cur = 0;   // first chunk that may still have room
    std::size_t limit;
    ArenaStats counts;
};

}
