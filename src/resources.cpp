#include "reactor/resources.hpp"
#include "reactor/util.hpp"

#include <algorithm>
#include <fcntl.h>
#include <sched.h>
#include <string>
#include <string_view>

namespace reactor {

unsigned availableCpus() {
    cpu_set_t set;
    if (::sched_getaffinity(0, sizeof(set), &set) != 0)
        return 1;
    return static_cast<unsigned>(std::max(CPU_COUNT(&set), 1));
}

std::optional<std::uint64_t> availableMemory() {
    Fd file(::open("/proc/meminfo", O_RDONLY | O_CLOEXEC));
    if (file.get() < 0)
        return std::nullopt;
    char buf[4096];   // MemAvailable is the third line
    ssize_t n = readFull(file.get(), buf, sizeof(buf));
    std::string_view text(buf, n > 0 ? static_cast<std::size_t>(n) : 0);

    constexpr std::string_view name = "MemAvailable:";
    std::size_t at = text.find(name);
    if (at == std::string_view::npos)
        return std::nullopt;
    at = text.find_first_not_of(' ', at + name.size());
    if (at == std::string_view::npos)
        return std::nullopt;
    auto kib = parseNum(text.substr(at, text.find(' ', at) - at));
    if (!kib)
        return std::nullopt;
    return *kib * 1024;
}

std::uint64_t workerEstimate(std::span<const Task> tasks) {
    constexpr std::uint64_t page = 4096;
    std::uint64_t data = 0;
    for (const auto& task : tasks) {
        if (task.kind == Kind::Memory)
            data = std::max(data, task.size * 1024);
        else if (task.kind == Kind::Data)
            data = std::max<std::uint64_t>(data, payloadBytes(task) + page);
    }
    return workerOverhead + data;
}

std::uint64_t memoryWorkers(std::uint64_t budget, std::uint64_t estimate, std::uint64_t available,
                            unsigned active) {
    std::uint64_t current = active;
    if (available >= memoryReserve)
        current += (available - memoryReserve) / estimate;
    else {
        std::uint64_t excess = (memoryReserve - available + estimate - 1) / estimate;
        current -= std::min(current, excess);
    }
    return std::min(budget / estimate, current);
}

unsigned selectWorkers(unsigned cpus, unsigned maximum, std::uint64_t memory, std::size_t demand) {
    std::uint64_t limit = std::min<std::uint64_t>({cpus, maximum, memory});
    return static_cast<unsigned>(
        std::min<std::uint64_t>(limit, std::max<std::size_t>(demand, 1)));
}

}
