// reactor_reclaim_demo: shows adaptive memory reclamation on one persistent worker. The same
// variable-demand tasks run under each policy: a burst of large memory tasks, small tasks, an idle
// period, and a second burst. The worker records its own resident set (Rss) just before each task,
// so the figures show the memory before and after reclamation. Exits 1 if the adaptive run does
// not behave as documented.
#include "metrics.hpp"
#include "reactor/executor.hpp"
#include "reactor/telemetry.hpp"
#include "reactor/workload.hpp"

#include <array>
#include <cstdint>
#include <cstdio>
#include <string>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>
#include <vector>

namespace {

using namespace std::chrono_literals;
using reactor::Config;
using reactor::Kind;
using reactor::Model;
using reactor::Reclaim;

constexpr std::uint64_t large = 16 << 10, small = 256;   // KiB
constexpr std::size_t count = 23;
// Task ids at which the hook's reading is a checkpoint.
constexpr std::size_t afterBurst = 6, afterSmall = 14, afterIdle = 15, afterSecond = 22;

struct Shared {
    pid_t pid[count];
    std::uint64_t rssKib[count];
};
Shared* seen;   // shared with the worker, which records its state before each task

void record(std::uint64_t id) {
    auto rss = reactor::readRollup(::getpid());
    seen->pid[id] = ::getpid();
    seen->rssKib[id] = rss ? rss->rssKib : 0;
}

std::vector<reactor::Task> makeTasks(std::vector<std::chrono::milliseconds>& arrivals) {
    std::vector<reactor::Task> tasks;
    auto add = [&](std::size_t n, std::uint64_t kib, std::chrono::milliseconds at) {
        for (; n > 0; --n) {
            tasks.push_back({Kind::Memory, tasks.size(), 7, kib});
            arrivals.push_back(at);
        }
    };
    add(6, large, 0ms);      // ids 0-5: first burst
    add(9, small, 0ms);      // ids 6-14: reduced demand
    add(1, small, 600ms);    // id 15: first task after the idle period
    add(6, large, 650ms);    // ids 16-21: second burst
    add(1, small, 650ms);    // id 22: shows memory after the second burst
    return tasks;
}

struct Result {
    Reclaim policy;
    reactor::Run run;
    std::uint64_t rss[4];   // after burst, after small tasks, after idle, after second burst
    std::uint64_t cpuMs, faults;
    bool samePid;
};

std::expected<Result, std::string> run(Reclaim policy, const std::vector<reactor::Task>& tasks,
                                       const std::vector<std::chrono::milliseconds>& arrivals,
                                       bool trace) {
    static const char* names[] = {"retain", "immediate", "adaptive"};
    reactor::telemetry::label(names[static_cast<int>(policy)]);
    Config config;
    config.model = Model::Adaptive;
    config.workers = 1;   // one worker keeps retirement out of the picture
    config.timeout = 30s;
    config.hook = record;
    config.arrivals = arrivals;
    config.reclaim = policy;
    config.reclaimTrace = trace;
    rusage before{}, after{};
    ::getrusage(RUSAGE_CHILDREN, &before);
    auto done = reactor::execute(tasks, config);
    ::getrusage(RUSAGE_CHILDREN, &after);   // the worker has been reaped by now
    if (!done)
        return std::unexpected(done.error());
    auto ms = [](const timeval& t) { return t.tv_sec * 1000 + t.tv_usec / 1000; };
    Result out{policy, std::move(*done), {}, 0, 0, true};
    for (std::size_t i = 0; i < 4; ++i)
        out.rss[i] = seen->rssKib[std::array{afterBurst, afterSmall, afterIdle, afterSecond}[i]];
    out.cpuMs = static_cast<std::uint64_t>(ms(after.ru_utime) + ms(after.ru_stime) -
                                           ms(before.ru_utime) - ms(before.ru_stime));
    out.faults = static_cast<std::uint64_t>(after.ru_minflt - before.ru_minflt);
    for (std::size_t i = 1; i < count; ++i)
        out.samePid = out.samePid && seen->pid[i] == seen->pid[0];
    return out;
}

}

int main(int argc, char** argv) {
    if (!reactor::telemetry::enableFromArgs(argc, argv))
        return 2;
    void* mem = ::mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (mem == MAP_FAILED)
        return 1;
    seen = static_cast<Shared*>(mem);
    std::vector<std::chrono::milliseconds> arrivals;
    auto tasks = makeTasks(arrivals);

    // The task phases, for a reader of the telemetry: name:first-last:KiB.
    reactor::telemetry::event("plan", "\"phases\":\"large burst:0-5:%lu;small tasks:6-14:%lu;"
                              "after idle:15-15:%lu;second burst:16-21:%lu;last small:22-22:%lu\","
                              "\"idle_ms\":600", large, small, small, large, small);
    reactor::telemetry::label("fresh");
    Config fresh;
    fresh.model = Model::Fork;   // the reference: every task in a new process
    fresh.timeout = 30s;
    auto reference = reactor::execute(tasks, fresh);
    if (!reference)
        return std::fprintf(stderr, "error: %s\n", reference.error().c_str()), 1;

    std::printf("one persistent worker; 6 x 16 MiB, 9 x 256 KiB, 600 ms idle, 6 x 16 MiB, 1 x "
                "256 KiB\nRss is read by the worker itself just before a task (KiB)\n\n");
    std::printf("%-10s %11s %11s %11s %11s %9s %11s %9s %8s %6s\n", "policy", "after burst",
                "after small", "after idle", "after 2nd", "madvise", "advised KiB", "min.flt",
                "cpu ms", "same");
    const char* names[] = {"retain", "immediate", "adaptive"};
    std::vector<Result> results;
    for (Reclaim policy : {Reclaim::Retain, Reclaim::Immediate, Reclaim::Adaptive}) {
        bool trace = policy == Reclaim::Adaptive;
        if (trace)
            std::fprintf(stderr, "adaptive decision trace:\n");
        auto got = run(policy, tasks, arrivals, trace);
        if (!got)
            return std::fprintf(stderr, "error: %s\n", got.error().c_str()), 1;
        const auto& a = got->run.reset->arena;
        std::printf("%-10s %11lu %11lu %11lu %11lu %9lu %11lu %9lu %8lu %6s\n",
                    names[static_cast<int>(policy)], got->rss[0], got->rss[1], got->rss[2],
                    got->rss[3], a.reclaims, a.advised >> 10, got->faults, got->cpuMs,
                    got->run.results == reference->results ? "yes" : "NO");
        results.push_back(std::move(*got));
    }

    const Result& retain = results[0];
    const Result& adaptive = results[2];
    bool correct = true, alive = true;
    for (const auto& r : results) {
        correct = correct && r.run.results == reference->results;
        alive = alive && r.samePid && r.run.children == 1;
    }
    bool drops = adaptive.rss[2] * 2 < adaptive.rss[0] && retain.rss[2] * 2 > retain.rss[0];
    bool reused = adaptive.rss[3] > adaptive.rss[2];   // the second burst used the pages again
    std::printf("\nsame worker for all tasks, one process created: %s\n", alive ? "yes" : "NO");
    std::printf("results equal to fresh processes (fork model): %s\n", correct ? "yes" : "NO");
    std::printf("adaptive Rss after idle is below half of retain's: %s (%lu vs %lu KiB)\n",
                drops ? "yes" : "NO", adaptive.rss[2], retain.rss[2]);
    std::printf("reclaimed pages were used again by the second burst: %s\n",
                reused ? "yes" : "NO");
    std::printf("Rss is the resident set including the small shared slot; advised bytes are what "
                "madvise() was asked to drop, not a measure of freed memory.\n");
    return correct && alive && drops && reused && adaptive.run.reset->arena.failures == 0 ? 0 : 1;
}
