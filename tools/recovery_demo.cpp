// reactor_recovery_demo: shows fault isolation and recovery in the adaptive pool. The same tasks
// run four times: without a fault (the reference), with one worker crashing during a task, with
// one worker hanging past the task timeout, and with a task that fails on every attempt. The
// failures are real: the worker process dies from SIGSEGV or is killed by its alarm. Exits 1 if
// a run does not behave as documented.
#include "reactor/executor.hpp"
#include "reactor/telemetry.hpp"
#include "reactor/workload.hpp"

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <sys/wait.h>
#include <vector>

namespace {

using reactor::Config;
using reactor::Fault;
using reactor::Kind;
using reactor::Model;

constexpr std::uint64_t count = 48, victim = 17;

int problems = 0;

void expect(bool ok, const char* what) {
    std::printf("  [%s] %s\n", ok ? "ok" : "FAILED", what);
    problems += !ok;
}

// A reaped child is gone for good, so ECHILD means that no worker or zombie is left.
bool noChildren() {
    return ::waitpid(-1, nullptr, WNOHANG) == -1 && errno == ECHILD;
}

Config config(Fault mode, unsigned times) {
    Config c;
    c.model = Model::Adaptive;
    c.workers = 4;
    c.timeout = std::chrono::seconds(1);   // the hang demonstration waits this long
    c.recover = true;
    c.retries = 2;
    c.fault = {mode, victim, times};
    return c;
}

}

int main(int argc, char** argv) {
    if (!reactor::telemetry::enableFromArgs(argc, argv))
        return 2;
    std::vector<reactor::Task> tasks;
    for (std::uint64_t id = 0; id < count; ++id)
        tasks.push_back({Kind::Compute, id, 7, 200'000});

    std::printf("1. reference: %lu tasks, 4 adaptive workers, no fault\n", count);
    reactor::telemetry::label("reference");
    auto ref = reactor::execute(tasks, config(Fault::None, 0));
    if (!ref)
        return std::fprintf(stderr, "error: %s\n", ref.error().c_str()), 1;
    std::uint64_t sum = reactor::checksum(ref->results);
    std::printf("  checksum %016lx, %zu processes\n", sum, ref->children);

    struct Case {
        const char* title;
        Fault mode;
    } cases[] = {{"2. worker crashes (SIGSEGV) during task 17, once", Fault::Crash},
                 {"3. worker hangs in task 17 past the 1 s timeout, once", Fault::Hang}};
    for (const auto& [title, mode] : cases) {
        std::printf("\n%s\n", title);
        reactor::telemetry::label(mode == Fault::Crash ? "crash" : "hang");
        auto run = reactor::execute(tasks, config(mode, 1));
        if (!run)
            return std::fprintf(stderr, "error: %s\n", run.error().c_str()), 1;
        const auto& r = *run->recovery;
        for (const auto& line : r.trace)
            std::printf("  %s\n", line.c_str());
        std::printf("  checksum %016lx, %zu processes, %zu tasks completed\n",
                    reactor::checksum(run->results), run->children, r.completed);
        expect(reactor::checksum(run->results) == sum, "checksum equals the reference");
        expect(r.completed == count, "each task result accepted exactly once");
        expect(r.failures() == 1 && r.retried == 1 && r.recovered == 1,
               "one failure, one retry, one recovered task");
        expect(r.crashes == (mode == Fault::Crash) && r.timeouts == (mode == Fault::Hang),
               "classified as a crash or a timeout");
        expect(noChildren(), "no worker or zombie left");
    }

    std::printf("\n4. task 17 crashes on every attempt, retry limit 2\n");
    reactor::telemetry::label("exhausted");
    auto run = reactor::execute(tasks, config(Fault::Crash, 100));
    if (!run)
        std::printf("  run ended with: %s\n", run.error().c_str());
    expect(!run.has_value(), "the run fails instead of retrying forever");
    expect(!run && run.error().find("retry limit 2") != std::string::npos,
           "the error names the task and the limit");
    expect(noChildren(), "no worker or zombie left");

    std::printf("\n%s\n", problems == 0 ? "recovery demonstration passed" : "FAILED");
    return problems == 0 ? 0 : 1;
}
