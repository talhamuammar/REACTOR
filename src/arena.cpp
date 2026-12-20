#include "reactor/arena.hpp"

#include "process_util.hpp"

#include <algorithm>
#include <sys/mman.h>

namespace reactor {
namespace {

constexpr std::size_t minChunk = std::size_t{1} << 20;

}

Arena::~Arena() {
    for (const Chunk& chunk : chunks)
        ::munmap(chunk.base, chunk.size);
}

std::expected<std::byte*, std::string> Arena::alloc(std::size_t bytes, std::size_t align) {
    auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    if (bytes == 0 || bytes > limit || align == 0 || (align & (align - 1)) != 0 || align > page)
        return std::unexpected("invalid arena allocation");

    // Mappings are page aligned, so aligning the offset aligns the address. Chunks are tried in
    // order; one too small for this request keeps its tail unused until the next reset.
    std::size_t i = cur;
    std::size_t at = 0;
    for (; i < chunks.size(); ++i) {
        at = (chunks[i].used + align - 1) & ~(align - 1);
        if (at <= chunks[i].size && bytes <= chunks[i].size - at)
            break;
    }
    if (i == chunks.size()) {
        std::size_t need = (bytes + page - 1) / page * page;
        if (need > limit - counts.capacity)
            return std::unexpected("arena limit exceeded");
        std::size_t size = std::min(std::max(need, minChunk), limit - counts.capacity);
        chunks.reserve(chunks.size() + 1);   // so a failure after mmap() cannot leak the mapping
        void* mem = ::mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS,
                           -1, 0);
        if (mem == MAP_FAILED)
            return std::unexpected(sysError("mmap"));
        chunks.push_back({static_cast<std::byte*>(mem), size, 0, 0});
        counts.capacity += size;
        ++counts.mappings;
        at = 0;
    }

    Chunk& chunk = chunks[i];
    counts.used += at + bytes - chunk.used;
    counts.peak = std::max(counts.peak, counts.used);
    ++counts.allocs;
    chunk.used = at + bytes;
    if (chunk.used > chunk.touched) {
        counts.touched += chunk.used - chunk.touched;
        chunk.touched = chunk.used;
    }
    cur = i;
    return chunk.base + at;
}

void Arena::reset() {
    counts.last = counts.used;
    for (Chunk& chunk : chunks)
        chunk.used = 0;
    cur = 0;
    counts.used = 0;
}

std::expected<std::uint64_t, std::string> Arena::reclaim(std::size_t keep) {
    auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    auto up = [&](std::size_t n) { return (n + page - 1) / page * page; };
    std::size_t keepLeft = up(keep);
    std::uint64_t total = 0;
    for (Chunk& chunk : chunks) {
        // Pages [from, top) were touched and hold nothing in use. The page containing the end of
        // the used part stays, so a live allocation is never cut.
        std::size_t top = std::min(up(chunk.touched), chunk.size);
        std::size_t kept = std::min(top, keepLeft);
        keepLeft -= kept;
        std::size_t from = std::max(kept, up(chunk.used));
        if (from >= top)
            continue;   // already reclaimed or nothing beyond the kept part
        if (::madvise(chunk.base + from, top - from, MADV_DONTNEED) != 0) {
            ++counts.failures;
            return std::unexpected(sysError("madvise"));
        }
        counts.touched -= chunk.touched - std::min(chunk.touched, from);
        chunk.touched = std::min(chunk.touched, from);
        total += top - from;
    }
    if (total > 0) {
        ++counts.reclaims;
        counts.advised += total;
    }
    return total;
}

}
