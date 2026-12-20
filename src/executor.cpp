#include "reactor/executor.hpp"
#include "reactor/telemetry.hpp"
#include "reactor/thread_pool.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>

namespace reactor {
namespace {

using Clock = std::chrono::steady_clock;

// What an in-process task needs. Jobs capture only a reference and an index, which fits in
// std::function without a heap allocation per task.
struct Batch {
    std::span<const Task> tasks;
    const Config& config;
    Run& run;
    Clock::time_point submitted;

    // Each task writes only its own slots, so threads need no lock here.
    void runOne(std::size_t i) {
        if (config.hook)
            config.hook(tasks[i].id);
        run.results[i] = runTask(tasks[i]);
        if (config.latency)
            run.latency[i] = Clock::now() - submitted;
    }
};

}

namespace {

constexpr const char* modelNames[] = {"sequential", "fork", "exec", "pool", "shm", "adaptive",
                                      "threads"};

std::expected<Run, std::string> executeModel(std::span<const Task> tasks, const Config& config) {
    if (config.model != Model::Sequential && config.workers == 0)
        return std::unexpected("workers must be at least 1");
    if (config.recover && config.model != Model::Adaptive)
        return std::unexpected("recovery needs the adaptive model");
    if (config.fault.mode != Fault::None && config.model != Model::Shm &&
        config.model != Model::Adaptive)
        return std::unexpected("fault injection needs the shm or adaptive model");
    bool pooled = config.model == Model::Pool || config.model == Model::Shm ||
                  config.model == Model::Adaptive;
    if (!pooled && !config.arrivals.empty())
        return std::unexpected("arrivals need a pool model");

    // State tasks change process-wide settings, so they need a process of their own.
    if (!pooled && config.model != Model::Fork && config.model != Model::Exec &&
        std::ranges::any_of(tasks, [](const Task& t) { return t.kind == Kind::State; }))
        return std::unexpected("state tasks need a process model");

    try {
        if (config.model == Model::Fork || config.model == Model::Exec)
            return executeProcesses(tasks, config);
        if (pooled)
            return executePool(tasks, config);

        auto submitted = Clock::now();
        Run run;
        run.results.resize(tasks.size());
        if (config.latency)
            run.latency.resize(tasks.size());
        Batch batch{tasks, config, run, submitted};

        if (config.model == Model::Sequential) {
            for (std::size_t i = 0; i < tasks.size(); ++i)
                batch.runOne(i);
        } else {
            // The pool is built and torn down here so its startup cost is measured.
            // wait() synchronizes with the workers before the results are read.
            ThreadPool pool(config.workers);
            for (std::size_t i = 0; i < tasks.size(); ++i)
                pool.submit([&batch, i] { batch.runOne(i); });
            if (!pool.wait(config.timeout))
                return std::unexpected("thread pool timed out");
        }
        return run;
    } catch (const std::exception& e) {
        return std::unexpected(e.what());
    }
}

}

// With telemetry on, announces the run and its outcome; otherwise a plain call.
std::expected<Run, std::string> execute(std::span<const Task> tasks, const Config& config) {
    if (!telemetry::enabled())
        return executeModel(tasks, config);
    auto begin = Clock::now();
    telemetry::event("run_start", "\"label\":\"%s\",\"model\":\"%s\",\"tasks\":%zu,"
                     "\"workers\":%u,\"recover\":%d", telemetry::currentLabel(),
                     modelNames[static_cast<std::size_t>(config.model)], tasks.size(),
                     config.workers, config.recover);
    auto run = executeModel(tasks, config);
    double ms = std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
    if (run)
        telemetry::event("run_end", "\"ok\":true,\"ms\":%.3f,\"completed\":%zu,"
                         "\"children\":%zu,\"checksum\":\"%016lx\",\"dropped\":%lu", ms,
                         run->results.size(), run->children, checksum(run->results),
                         telemetry::dropped());
    else
        telemetry::event("run_end", "\"ok\":false,\"ms\":%.3f,\"error\":\"%s\",\"dropped\":%lu",
                         ms, telemetry::quote(run.error()).c_str(), telemetry::dropped());
    return run;
}

}
