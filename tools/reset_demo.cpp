// reactor_demo: shows worker state reset. The same State tasks run on one persistent worker,
// first without a reset (shm model) and then with one (adaptive model), and on fresh processes
// (fork model) as the reference. Exits 1 if the adaptive run does not behave as documented.
#include "reactor/executor.hpp"
#include "reactor/telemetry.hpp"
#include "reactor/workload.hpp"

#include <cstdint>
#include <cstdio>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

namespace {

using reactor::Config;
using reactor::Kind;
using reactor::Model;

constexpr std::size_t count = 5;
pid_t* ranBy;   // shared with the workers: the process that ran each task

void recordPid(std::uint64_t id) {
    ranBy[id] = ::getpid();
}

std::vector<reactor::Task> stateTasks() {
    std::vector<reactor::Task> tasks;
    for (std::uint64_t id = 0; id < count; ++id)
        tasks.push_back({Kind::State, id, 7, 64});
    return tasks;
}

std::expected<reactor::Run, std::string> run(Model model, std::span<const reactor::Task> tasks,
                                             const char* label) {
    reactor::telemetry::label(label);
    Config config;
    config.model = model;
    config.workers = 1;
    config.timeout = std::chrono::seconds(20);
    config.workerPath = reactor::siblingPath("reactor_worker");
    config.hook = recordPid;
    return reactor::execute(tasks, config);
}

// One row per task: the worker, and what the task found left over from the one before.
void show(const char* title, const reactor::Run& r) {
    std::printf("\n%s\n  task  pid      umask cwd sigmask arena leaked-fds  result high bits\n",
                title);
    for (std::size_t i = 0; i < count; ++i) {
        std::uint64_t v = r.results[i];
        std::printf("  %-5zu %-8d %-5s %-3s %-7s %-5s %-11lu  %012lx\n", i, ranBy[i],
                    v & reactor::leftUmask ? "left" : "ok", v & reactor::leftCwd ? "left" : "ok",
                    v & reactor::leftSigmask ? "left" : "ok",
                    v & reactor::leftArena ? "left" : "ok",
                    (v & reactor::stateMask) >> reactor::leftFdsShift, v >> 16);
    }
}

}

int main(int argc, char** argv) {
    if (!reactor::telemetry::enableFromArgs(argc, argv))
        return 2;
    void* mem = ::mmap(nullptr, sizeof(pid_t) * count, PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (mem == MAP_FAILED)
        return 1;
    ranBy = static_cast<pid_t*>(mem);
    ::umask(022);   // the state the tasks should be put back to
    auto tasks = stateTasks();

    auto fresh = run(Model::Fork, tasks, "fresh");
    auto plain = fresh ? run(Model::Shm, tasks, "noreset") : fresh;
    if (!plain)
        return std::fprintf(stderr, "error: %s\n", plain.error().c_str()), 1;
    show("shm pool, 1 worker, no reset (the task state accumulates)", *plain);
    auto reset = run(Model::Adaptive, tasks, "reset");
    if (!reset)
        return std::fprintf(stderr, "error: %s\n", reset.error().c_str()), 1;
    show("adaptive pool, 1 worker, reset after every task", *reset);

    bool samePid = true, clean = reset->results == fresh->results;
    for (std::size_t i = 1; i < count; ++i)
        samePid = samePid && ranBy[i] == ranBy[0];
    const auto& s = *reset->reset;
    std::printf("\nsame worker for all %zu tasks: %s\n", count, samePid ? "yes" : "NO");
    std::printf("results equal to fresh processes (fork model): %s\n", clean ? "yes" : "NO");
    std::printf("resets %lu, failures %lu; arena: %lu allocations, %lu mapping(s), peak %lu KiB,\n"
                "  %lu KiB of address space mapped (resident memory is only the touched pages)\n",
                s.resets, s.failures, s.arena.allocs, s.arena.mappings, s.arena.peak >> 10,
                s.arena.capacity >> 10);
    return samePid && clean && s.resets == count && s.failures == 0 ? 0 : 1;
}
