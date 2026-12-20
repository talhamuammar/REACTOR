#include "metrics.hpp"

#include <cerrno>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace reactor {
namespace {

// Contents of a small /proc file; empty if it cannot be read.
std::string readProc(const std::string& path) {
    Fd file(::open(path.c_str(), O_RDONLY | O_CLOEXEC));
    if (file.get() < 0)
        return {};
    std::string text(8192, '\0');
    ssize_t n = readFull(file.get(), text.data(), text.size());
    text.resize(n > 0 ? static_cast<std::size_t>(n) : 0);
    return text;
}

// The value of a "Name:   123 kB" line.
std::optional<std::uint64_t> field(std::string_view text, std::string_view name) {
    std::size_t at = text.find(name);
    while (at != std::string_view::npos && at != 0 && text[at - 1] != '\n')
        at = text.find(name, at + 1);
    if (at == std::string_view::npos)
        return std::nullopt;
    at = text.find_first_not_of(' ', at + name.size());
    if (at == std::string_view::npos)
        return std::nullopt;
    return parseNum(text.substr(at, text.find(' ', at) - at));
}

}

Latency summarize(std::span<const std::chrono::nanoseconds> times) {
    if (times.empty())
        return {};
    std::vector<std::chrono::nanoseconds> sorted(times.begin(), times.end());
    std::ranges::sort(sorted);
    auto us = [](std::chrono::nanoseconds t) { return static_cast<double>(t.count()) / 1e3; };

    double total = 0;
    for (auto time : sorted)
        total += us(time);
    // Nearest rank: the smallest value with at least percent% of the values at or below it.
    auto at = [&](std::size_t percent) {
        return us(sorted[(sorted.size() * percent + 99) / 100 - 1]);
    };
    return {total / static_cast<double>(sorted.size()), at(50), at(95), at(99)};
}

std::optional<Memory> parseRollup(std::string_view text) {
    auto rss = field(text, "Rss:");
    auto pss = field(text, "Pss:");
    if (!rss || !pss)
        return std::nullopt;
    return Memory{*rss, *pss};
}

std::optional<Memory> readRollup(pid_t pid) {
    return parseRollup(readProc("/proc/" + std::to_string(pid) + "/smaps_rollup"));
}

void sampleTree(pid_t pid, pid_t skip, MemoryReport& report) {
    auto total = readRollup(pid);
    if (!total)
        return;
    std::uint64_t processes = 1;

    // Lists processes forked by pid's main thread; threads are not listed, so none count twice.
    std::string id = std::to_string(pid);
    std::string children = readProc("/proc/" + id + "/task/" + id + "/children");
    std::string_view rest = children;
    while (!rest.empty()) {
        std::size_t end = rest.find(' ');
        auto child = parseNum(rest.substr(0, end));
        rest.remove_prefix(end == std::string_view::npos ? rest.size() : end + 1);
        if (!child || static_cast<pid_t>(*child) == skip)
            continue;
        if (auto mem = readRollup(static_cast<pid_t>(*child))) {
            total->rssKib += mem->rssKib;
            total->pssKib += mem->pssKib;
            ++processes;
        }
    }
    report.merge({total->rssKib, total->pssKib, processes, 1});
}

MemorySampler::~MemorySampler() {
    kill();
}

void MemorySampler::kill() {
    if (pid > 0) {
        ::kill(pid, SIGKILL);
        reap();
    }
}

void MemorySampler::reap() {
    int status;
    while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
    pid = -1;
}

// Reads a whole message, giving up if the sampler stays silent.
bool MemorySampler::receive(void* data, std::size_t len) {
    pollfd ready{results.get(), POLLIN, 0};
    int n;
    do {
        n = ::poll(&ready, 1, 10'000);
    } while (n < 0 && errno == EINTR);
    // The sampler writes each message with one small, atomic pipe write.
    return n > 0 && readFull(results.get(), data, len) == static_cast<ssize_t>(len);
}

std::expected<void, std::string> MemorySampler::start(const std::string& path,
                                                      unsigned intervalMs) {
    int in[2], out[2];
    // A socket for control: shutdown() reaches the sampler even though forked tasks that have not
    // called exec hold copies of this descriptor, where closing a pipe would not.
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, in) != 0)
        return std::unexpected(std::string("socketpair: ") + std::strerror(errno));
    Fd childIn(in[0]);
    control = Fd(in[1]);
    if (::pipe2(out, O_CLOEXEC) != 0)
        return std::unexpected(std::string("pipe2: ") + std::strerror(errno));
    results = Fd(out[0]);
    Fd childOut(out[1]);

    std::string args[] = {path, std::to_string(::getpid()), std::to_string(intervalMs),
                          std::to_string(childIn.get()), std::to_string(childOut.get())};
    char* argv[] = {args[0].data(), args[1].data(), args[2].data(), args[3].data(),
                    args[4].data(), nullptr};
    pid = ::fork();
    if (pid < 0)
        return std::unexpected(std::string("fork: ") + std::strerror(errno));
    if (pid == 0) {
        // Keep the sampler's two pipe ends across exec.
        if (::fcntl(childIn.get(), F_SETFD, 0) == 0 && ::fcntl(childOut.get(), F_SETFD, 0) == 0)
            ::execv(argv[0], argv);
        ::_exit(127);
    }
    childOut.reset();   // so that a dead sampler reads as end of file

    char byte;
    if (!receive(&byte, 1)) {
        kill();
        return std::unexpected("memory sampler failed to start: " + path);
    }
    return {};
}

std::expected<MemoryReport, std::string> MemorySampler::stop() {
    ::shutdown(control.get(), SHUT_WR);
    control.reset();
    MemoryReport report;
    bool ok = pid > 0 && receive(&report, sizeof(report));
    if (!ok)
        return std::unexpected("memory sampler gave no report");
    reap();   // it exits right after writing
    return report;
}

}
