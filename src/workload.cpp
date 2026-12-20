#include "reactor/workload.hpp"

#include "reactor/task_context.hpp"

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstddef>
#include <cstring>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>
#include <vector>

namespace reactor {
namespace {

constexpr std::uint64_t fnvOffset = 0xcbf29ce484222325;
constexpr std::uint64_t fnvPrime = 0x100000001b3;
constexpr std::uint64_t maxStateKib = 1 << 20;

// splitmix64 step: cheap, well mixed, and with no shortcut the compiler can apply to a chain.
std::uint64_t mix(std::uint64_t x) {
    x += 0x9e3779b97f4a7c15;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9;
    x = (x ^ (x >> 27)) * 0x94d049bb133111eb;
    return x ^ (x >> 31);
}

// FNV-1a over a small record on the stack, once per requested record.
std::uint64_t light(std::uint64_t key, std::uint64_t records) {
    unsigned char record[64];
    std::uint64_t hash = fnvOffset;
    for (std::uint64_t r = 0; r < records; ++r) {
        for (std::size_t i = 0; i < sizeof(record); ++i)
            record[i] = static_cast<unsigned char>(key + r + i);
        for (unsigned char byte : record)
            hash = (hash ^ byte) * fnvPrime;
    }
    return hash;
}

std::uint64_t compute(std::uint64_t key, std::uint64_t iterations) {
    for (std::uint64_t i = 0; i < iterations; ++i)
        key = mix(key + i);
    return key;
}

// Private anonymous mapping, unmapped on scope exit.
struct Region {
    std::size_t bytes;
    void* mem;

    explicit Region(std::size_t n)
        : bytes(n),
          mem(::mmap(nullptr, n, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0)) {
        if (mem == MAP_FAILED)
            throw std::system_error(errno, std::generic_category(), "mmap");
    }
    Region(const Region&) = delete;
    Region& operator=(const Region&) = delete;
    ~Region() { ::munmap(mem, bytes); }
};

// Without a context, maps a fresh region per task instead of using malloc, which would hand
// already-faulted pages to later tasks in one process and so make the models do unequal work.
// With one, the region comes from the worker's arena, whose pages later tasks reuse.
std::uint64_t memory(std::uint64_t key, std::uint64_t kib, TaskContext* ctx) {
    std::optional<Region> own;
    std::uint64_t* words;
    std::size_t count;
    if (ctx) {
        auto bytes = static_cast<std::size_t>(kib * 1024);
        auto mem = ctx->arena.alloc(bytes, 64);
        if (!mem)
            throw std::runtime_error(mem.error());
        words = reinterpret_cast<std::uint64_t*>(*mem);
        count = bytes / sizeof(std::uint64_t);
    } else {
        own.emplace(static_cast<std::size_t>(kib * 1024));
        words = static_cast<std::uint64_t*>(own->mem);
        count = own->bytes / sizeof(std::uint64_t);
    }

    // Writing every word faults in every page; the second pass reads it all back.
    for (std::size_t i = 0; i < count; ++i)
        words[i] = key + i * fnvPrime;
    std::uint64_t hash = fnvOffset;
    for (std::size_t i = 0; i < count; ++i)
        hash = (hash ^ words[i]) * fnvPrime;
    return hash;
}

// Descriptors open on the memfds that State tasks create.
unsigned stateFds() {
    unsigned found = 0;
    std::error_code ec;
    for (std::filesystem::directory_iterator it("/proc/self/fd", ec), end; !ec && it != end;
         it.increment(ec)) {
        std::error_code linkError;
        auto target = std::filesystem::read_symlink(it->path(), linkError);
        if (!linkError && target.native().starts_with("/memfd:reactor-state"))
            ++found;
    }
    return found;
}

std::uint64_t state(const Task& task, std::uint64_t key, TaskContext* ctx) {
    // First look for what an earlier task in this process left behind, then leave the same marks.
    std::uint64_t left = 0;
    Arena local;
    Arena& arena = ctx ? ctx->arena : local;
    if (arena.stats().used != 0)
        left |= leftArena;
    sigset_t usr2, before;
    ::sigemptyset(&usr2);
    ::sigaddset(&usr2, SIGUSR2);
    ::sigprocmask(SIG_BLOCK, &usr2, &before);
    if (::sigismember(&before, SIGUSR2))
        left |= leftSigmask;
    if (::umask(0) == 0)
        left |= leftUmask;
    char dir[16] = {};
    if (::getcwd(dir, sizeof(dir)) && std::strcmp(dir, "/proc") == 0)
        left |= leftCwd;
    if (::chdir("/proc") != 0)
        throw std::system_error(errno, std::generic_category(), "chdir");
    left |= std::min(stateFds(), 255u) << leftFdsShift;

    if (task.size == 0 || task.size > maxStateKib)
        throw std::length_error("state task size");
    auto bytes = static_cast<std::size_t>(task.size * 1024);
    auto mem = arena.alloc(bytes, 64);
    if (!mem)
        throw std::runtime_error(mem.error());
    auto* words = reinterpret_cast<std::uint64_t*>(*mem);
    std::size_t count = bytes / sizeof(std::uint64_t);
    for (std::size_t i = 0; i < count; ++i)
        words[i] = key + i * fnvPrime;
    std::uint64_t hash = processInput({words, count});

    int fd = ::memfd_create("reactor-state", MFD_CLOEXEC);
    if (fd < 0)
        throw std::system_error(errno, std::generic_category(), "memfd_create");
    if (ctx)
        ctx->track(fd);
    if (ctx && task.seed == resetFaultSeed)
        ::close(fd);
    return (hash & ~stateMask) | left;
}

// Data in a model without a transfer: the same input and processing, in private memory.
std::uint64_t data(const Task& task) {
    std::vector<std::uint64_t> input(payloadBytes(task) / sizeof(std::uint64_t));
    fillInput(task, input);
    return processInput(input);
}

}

std::size_t payloadBytes(const Task& task) {
    if (task.kind != Kind::Data)
        return 0;
    if (task.size > maxPayloadKib)
        throw std::length_error("payload too large");
    return static_cast<std::size_t>(task.size * 1024);
}

void fillInput(const Task& task, std::span<std::uint64_t> input) {
    std::uint64_t key = mix(task.seed ^ mix(task.id));
    for (std::size_t i = 0; i < input.size(); ++i)
        input[i] = key + i * fnvPrime;
}

std::uint64_t processInput(std::span<const std::uint64_t> input) {
    std::uint64_t hash = fnvOffset;
    for (std::uint64_t word : input)
        hash = (hash ^ word) * fnvPrime;
    return hash;
}

std::uint64_t runTask(const Task& task, TaskContext* ctx) {
    std::uint64_t key = mix(task.seed ^ mix(task.id));
    switch (task.kind) {
    case Kind::Light: return light(key, task.size);
    case Kind::Compute: return compute(key, task.size);
    case Kind::Memory: return memory(key, task.size, ctx);
    case Kind::Data: return data(task);
    case Kind::State: return state(task, key, ctx);
    }
    return 0;
}

std::uint64_t checksum(std::span<const std::uint64_t> results) {
    std::uint64_t sum = fnvOffset;
    for (std::uint64_t result : results)
        sum = mix(sum ^ result);
    return sum;
}

}
