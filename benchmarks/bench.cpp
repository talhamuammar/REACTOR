// reactor_bench: times the execution models on one workload.
#include "metrics.hpp"
#include "reactor/executor.hpp"
#include "reactor/resources.hpp"
#include "reactor/telemetry.hpp"
#include "reactor/util.hpp"

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <expected>
#include <iterator>
#include <optional>
#include <string>
#include <string_view>
#include <sys/resource.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

using reactor::Kind;
using reactor::Model;

constexpr const char* modelNames[] = {"sequential", "fork", "exec", "pool", "shm", "adaptive",
                                      "threads"};
constexpr const char* reclaimNames[] = {"retain", "immediate", "adaptive"};
constexpr const char* kindNames[] = {"light", "compute", "memory", "data"};
constexpr std::uint64_t defaultSizes[] = {1, 1'000'000, 4096, 64};
// Per workload: largest task size, and largest tasks * size per run.
constexpr std::uint64_t maxSizes[] = {10'000'000, 1'000'000'000, 1 << 20, reactor::maxPayloadKib};
constexpr std::uint64_t maxWork[] = {1'000'000'000, 100'000'000'000, 256 << 20, 16 << 20};

constexpr const char* usage =
    "usage: reactor_bench [options]\n"
    "  --model M      sequential|fork|exec|pool|shm|adaptive|threads|all (default all)\n"
    "  --workload W   light|compute|memory|data (default light)\n"
    "  --tasks N      1..100000 (default 100)\n"
    "  --workers N    threads, pool processes or live children, 1..256\n"
    "                 (default: available CPUs)\n"
    "  --max-workers N\n"
    "                 adaptive only: most workers it may select, 1..256 (default: available\n"
    "                 CPUs; it never exceeds them). --workers does not apply to adaptive\n"
    "  --memory-budget N\n"
    "                 adaptive only: cap in MiB on the estimated memory of all workers.\n"
    "                 Used by the policy; not an operating system limit\n"
    "  --stages L     pool, shm or adaptive: task batches as COUNT@MS,... for example\n"
    "                 4@0,200@500 (4 tasks at the start, 200 more after 500 ms). Replaces\n"
    "                 --tasks; times rise, at most 60000 ms\n"
    "  --reclaim P    adaptive only: retain|immediate|adaptive (default adaptive). What a worker\n"
    "                 does with arena pages its tasks no longer use: keep them,\n"
    "                 return them after every task, or decide from demand, idle\n"
    "                 time and memory\n"
    "  --reclaim-idle N\n"
    "                 adaptive only: ms of idleness before the adaptive policy reclaims,\n"
    "                 1..60000 (default 100)\n"
    "  --recover      adaptive only: survive failed workers. A crashed, hung or broken worker is\n"
    "                 killed and reaped, its unfinished task is run again on another worker, and\n"
    "                 a replacement starts if demand needs one. Tasks must be safe to repeat\n"
    "  --retries N    adaptive with --recover: most retries of one task, 0..10 (default 2); then\n"
    "                 the run fails\n"
    "  --fault F      adaptive: inject a real failure, F = crash|hang:TASK[:TIMES] (default TIMES\n"
    "                 1: the retry succeeds; a number n fails the first n attempts; 'always'\n"
    "                 never succeeds). hang needs a short --timeout. For demonstration and tests only\n"
    "  --sizes L      memory workload: task sizes as COUNT@KIB,... for example 20@8192,60@256\n"
    "                 (20 tasks of 8 MiB, then 60 of 256 KiB). Replaces --tasks and --size;\n"
    "                 with --stages the task counts must match\n"
    "  --trace        adaptive: print each change of the worker count and, from the workers,\n"
    "                 each reclaim decision to stderr (not with --csv)\n"
    "  --size N       light: 64-byte records, compute: iterations, memory and data: KiB\n"
    "                 of working memory or of input per task\n"
    "  --reps N       measured repetitions, 1..1000 (default 5)\n"
    "  --warmup N     unreported runs before them, 0..100 (default 1)\n"
    "  --timeout N    seconds per child or pool task, 1..3600 (default 60)\n"
    "  --seed N       workload seed (default 1)\n"
    "  --csv          one CSV row per repetition\n"
    "  --telemetry-fd N\n"
    "                 send live JSON events to socket N (see telemetry.hpp); for the live\n"
    "                 dashboard. Adds overhead; normal output is unchanged\n"
    "Instrumentation (adds overhead; do not compare its timings with plain runs):\n"
    "  --latency      per-task latency from batch submission: mean, p50, p95, p99\n"
    "  --memory       sampled peak RSS and PSS of the coordinator and its children\n"
    "  --sample-ms N  pause between memory samples, 1..1000 (default 1)\n";

struct Options {
    std::optional<Model> model;   // empty means all
    Kind kind = Kind::Light;
    std::uint64_t tasks = 100, workers = 0, size = 0, reps = 5, warmup = 1, timeout = 60,
                  seed = 1, sampleMs = 0, maxWorkers = 0, budgetMib = 0, reclaimIdle = 100,
                  telemetryFd = 0;
    reactor::Reclaim reclaim = reactor::Reclaim::Adaptive;
    reactor::FaultPlan fault;
    std::uint64_t retries = 2;
    bool recover = false;
    bool gaveReclaim = false;
    std::vector<std::chrono::milliseconds> arrivals;   // empty unless --stages
    std::vector<std::uint64_t> sizes;                  // empty unless --sizes: KiB per task
    bool csv = false, latency = false, memory = false, trace = false;
};

template <std::size_t N>
std::optional<std::size_t> indexOf(const char* const (&names)[N], std::string_view name) {
    for (std::size_t i = 0; i < N; ++i)
        if (name == names[i])
            return i;
    return std::nullopt;
}

// "COUNT@MS,..." to one arrival time per task.
std::optional<std::vector<std::chrono::milliseconds>> parseStages(std::string_view text) {
    std::vector<std::chrono::milliseconds> arrivals;
    std::uint64_t last = 0;
    for (;;) {
        std::size_t comma = text.find(',');
        std::string_view stage = text.substr(0, comma);
        std::size_t at = stage.find('@');
        if (at == std::string_view::npos)
            return std::nullopt;
        auto count = reactor::parseNum(stage.substr(0, at));
        auto ms = reactor::parseNum(stage.substr(at + 1));
        if (!count || !ms || *count == 0 || *count > 100'000 - arrivals.size() || *ms < last ||
            *ms > 60'000)
            return std::nullopt;
        arrivals.insert(arrivals.end(), *count, std::chrono::milliseconds(*ms));
        last = *ms;
        if (comma == std::string_view::npos)
            return arrivals;
        text.remove_prefix(comma + 1);
    }
}

// "crash|hang:TASK[:TIMES]" to a fault plan; TIMES is a number or "always".
std::optional<reactor::FaultPlan> parseFault(std::string_view text) {
    reactor::FaultPlan plan;
    std::size_t colon = text.find(':');
    std::string_view mode = text.substr(0, colon);
    if (mode == "crash")
        plan.mode = reactor::Fault::Crash;
    else if (mode == "hang")
        plan.mode = reactor::Fault::Hang;
    if (plan.mode == reactor::Fault::None || colon == std::string_view::npos)
        return std::nullopt;
    text.remove_prefix(colon + 1);
    colon = text.find(':');
    auto task = reactor::parseNum(text.substr(0, colon));
    if (!task)
        return std::nullopt;
    plan.task = *task;
    if (colon != std::string_view::npos) {
        std::string_view times = text.substr(colon + 1);
        auto count = reactor::parseNum(times);
        if (times != "always" && (!count || *count == 0 || *count > 1000))
            return std::nullopt;
        plan.times = times == "always" ? 1000 : static_cast<unsigned>(*count);
    }
    return plan;
}

// "COUNT@KIB,..." to one size per task.
std::optional<std::vector<std::uint64_t>> parseSizes(std::string_view text) {
    std::vector<std::uint64_t> sizes;
    for (;;) {
        std::size_t comma = text.find(',');
        std::string_view part = text.substr(0, comma);
        std::size_t at = part.find('@');
        if (at == std::string_view::npos)
            return std::nullopt;
        auto count = reactor::parseNum(part.substr(0, at));
        auto kib = reactor::parseNum(part.substr(at + 1));
        if (!count || !kib || *count == 0 || *count > 100'000 - sizes.size() || *kib == 0 ||
            *kib > maxSizes[2])
            return std::nullopt;
        sizes.insert(sizes.end(), *count, *kib);
        if (comma == std::string_view::npos)
            return sizes;
        text.remove_prefix(comma + 1);
    }
}

std::expected<Options, std::string> parse(int argc, char** argv) {
    Options opt;
    opt.workers = std::min(reactor::availableCpus(), 256U);
    bool gaveTasks = false, gaveWorkers = false;
    struct Number {
        std::string_view name;
        std::uint64_t* value;
        std::uint64_t min, max;
    };
    const Number numbers[] = {
        {"--tasks", &opt.tasks, 1, 100'000},  {"--workers", &opt.workers, 1, 256},
        {"--size", &opt.size, 1, 1'000'000'000}, {"--reps", &opt.reps, 1, 1000},
        {"--warmup", &opt.warmup, 0, 100},    {"--timeout", &opt.timeout, 1, 3600},
        {"--seed", &opt.seed, 0, UINT64_MAX}, {"--sample-ms", &opt.sampleMs, 1, 1000},
        {"--max-workers", &opt.maxWorkers, 1, 256},
        {"--memory-budget", &opt.budgetMib, 1, 1 << 20},
        {"--reclaim-idle", &opt.reclaimIdle, 1, 60'000},
        {"--retries", &opt.retries, 0, 10},
        {"--telemetry-fd", &opt.telemetryFd, 3, 4095}};

    for (int i = 1; i < argc; ++i) {
        std::string_view name = argv[i];
        bool* flag = name == "--csv"       ? &opt.csv
                     : name == "--recover" ? &opt.recover
                     : name == "--latency" ? &opt.latency
                     : name == "--memory"  ? &opt.memory
                     : name == "--trace"   ? &opt.trace
                                           : nullptr;
        if (flag) {
            *flag = true;
            continue;
        }
        if (i + 1 == argc)
            return std::unexpected("unknown option or missing value: " + std::string(name));
        std::string_view value = argv[++i];
        std::string invalid = "invalid " + std::string(name) + ": " + std::string(value);

        if (name == "--model") {
            auto found = indexOf(modelNames, value);
            if (!found && value != "all")
                return std::unexpected(invalid);
            opt.model.reset();
            if (found)
                opt.model = static_cast<Model>(*found);
        } else if (name == "--workload") {
            auto found = indexOf(kindNames, value);
            if (!found)
                return std::unexpected(invalid);
            opt.kind = static_cast<Kind>(*found);
        } else if (name == "--reclaim") {
            using reactor::Reclaim;
            opt.gaveReclaim = true;
            if (value == "retain")
                opt.reclaim = Reclaim::Retain;
            else if (value == "immediate")
                opt.reclaim = Reclaim::Immediate;
            else if (value == "adaptive")
                opt.reclaim = Reclaim::Adaptive;
            else
                return std::unexpected(invalid);
        } else if (name == "--fault") {
            auto found = parseFault(value);
            if (!found)
                return std::unexpected(invalid);
            opt.fault = *found;
        } else if (name == "--sizes") {
            auto found = parseSizes(value);
            if (!found)
                return std::unexpected(invalid);
            opt.sizes = std::move(*found);
        } else if (name == "--stages") {
            auto found = parseStages(value);
            if (!found)
                return std::unexpected(invalid);
            opt.arrivals = std::move(*found);
        } else {
            gaveTasks |= name == "--tasks";
            gaveWorkers |= name == "--workers";
            auto* number = std::ranges::find(numbers, name, &Number::name);
            if (number == std::end(numbers))
                return std::unexpected("unknown option: " + std::string(name));
            auto parsed = reactor::parseNum(value);
            if (!parsed || *parsed < number->min || *parsed > number->max)
                return std::unexpected(invalid);
            *number->value = *parsed;
        }
    }

    if (opt.sampleMs != 0 && !opt.memory)
        return std::unexpected("--sample-ms requires --memory");
    if (opt.sampleMs == 0)
        opt.sampleMs = 1;

    bool adaptive = opt.model == Model::Adaptive;
    if ((opt.maxWorkers || opt.budgetMib || opt.trace) && opt.model && !adaptive)
        return std::unexpected("--max-workers, --memory-budget and --trace require adaptive");
    if ((opt.gaveReclaim || opt.reclaimIdle != 100) && opt.model != Model::Adaptive)
        return std::unexpected("--reclaim and --reclaim-idle require --model adaptive");
    bool gaveRetries = opt.retries != 2;
    if ((opt.recover || gaveRetries || opt.fault.mode != reactor::Fault::None) && !adaptive)
        return std::unexpected("--recover, --retries and --fault require --model adaptive");
    if (gaveRetries && !opt.recover)
        return std::unexpected("--retries requires --recover");
    if (adaptive && gaveWorkers)
        return std::unexpected("adaptive selects its workers; use --max-workers to cap them");
    if (opt.maxWorkers == 0)
        opt.maxWorkers = std::min(reactor::availableCpus(), 256U);
    if (!opt.arrivals.empty()) {
        if (opt.model != Model::Pool && opt.model != Model::Shm && !adaptive)
            return std::unexpected("--stages requires --model pool, shm or adaptive");
        if (gaveTasks)
            return std::unexpected("--stages replaces --tasks");
        opt.tasks = opt.arrivals.size();
    }
    if (!opt.sizes.empty()) {
        if (opt.kind != Kind::Memory)
            return std::unexpected("--sizes requires --workload memory");
        if (gaveTasks || opt.size != 0)
            return std::unexpected("--sizes replaces --tasks and --size");
        if (!opt.arrivals.empty() && opt.arrivals.size() != opt.sizes.size())
            return std::unexpected("--sizes and --stages must describe the same number of tasks");
        opt.tasks = opt.sizes.size();
        opt.size = *std::ranges::max_element(opt.sizes);
        std::uint64_t total = 0;
        for (std::uint64_t kib : opt.sizes)
            total += kib;
        if (total > maxWork[2])
            return std::unexpected("--sizes total is unreasonably large");
    }

    if (opt.fault.mode != reactor::Fault::None && opt.fault.task >= opt.tasks)
        return std::unexpected("--fault names a task that does not exist");

    auto kind = static_cast<std::size_t>(opt.kind);
    if (opt.size == 0)
        opt.size = defaultSizes[kind];
    if (opt.size > maxSizes[kind])
        return std::unexpected("--size too large for this workload");
    if (opt.sizes.empty() && opt.tasks * opt.size > maxWork[kind])
        return std::unexpected("--tasks times --size is unreasonably large");
    if (opt.kind == Kind::Memory || opt.kind == Kind::Data) {
        auto pages = static_cast<std::uint64_t>(::sysconf(_SC_PHYS_PAGES));
        auto totalKib = pages * static_cast<std::uint64_t>(::sysconf(_SC_PAGESIZE)) / 1024;
        // The adaptive policy keeps itself within available memory.
        if (!adaptive && opt.workers * opt.size > totalKib / 2)
            return std::unexpected("--workers times --size exceeds half of physical memory");
    }
    return opt;
}

// CPU times in milliseconds, then counters.
struct Usage {
    double user = 0, sys = 0;
    long minor = 0, major = 0, voluntary = 0, involuntary = 0;
};

Usage usageOf(int who) {
    rusage r{};
    ::getrusage(who, &r);
    auto ms = [](const timeval& t) {
        return static_cast<double>(t.tv_sec) * 1e3 + static_cast<double>(t.tv_usec) / 1e3;
    };
    return {ms(r.ru_utime), ms(r.ru_stime), r.ru_minflt, r.ru_majflt, r.ru_nvcsw, r.ru_nivcsw};
}

// RUSAGE_SELF and RUSAGE_CHILDREN are cumulative, so one run is the difference of two readings.
Usage operator-(const Usage& a, const Usage& b) {
    return {a.user - b.user,   a.sys - b.sys,
            a.minor - b.minor, a.major - b.major,
            a.voluntary - b.voluntary, a.involuntary - b.involuntary};
}

struct Sample {
    double wall = 0;   // ms
    Usage self, child;
    std::size_t completed = 0, children = 0;
    std::uint64_t sum = 0, socketBytes = 0, sharedBytes = 0;
    std::optional<reactor::Latency> latency;
    std::optional<reactor::MemoryReport> memory;
    std::optional<reactor::Scaling> scaling;
    std::optional<reactor::ResetStats> reset;
    std::optional<reactor::Recovery> recovery;
};

std::expected<Sample, std::string> measure(const std::vector<reactor::Task>& tasks,
                                           const reactor::Config& config, const Options& opt) {
    // Started before and stopped after the readings below, so it is not part of them.
    std::optional<reactor::MemorySampler> sampler;
    if (opt.memory) {
        sampler.emplace();
        auto started = sampler->start(reactor::siblingPath("reactor_sampler"),
                                      static_cast<unsigned>(opt.sampleMs));
        if (!started)
            return std::unexpected(started.error());
    }

    Usage self = usageOf(RUSAGE_SELF);
    Usage child = usageOf(RUSAGE_CHILDREN);   // covers reaped children only
    auto start = std::chrono::steady_clock::now();
    auto run = reactor::execute(tasks, config);
    std::chrono::duration<double, std::milli> wall = std::chrono::steady_clock::now() - start;
    if (!run)
        return std::unexpected(run.error());

    Sample sample{wall.count(),
                  usageOf(RUSAGE_SELF) - self,
                  usageOf(RUSAGE_CHILDREN) - child,
                  run->results.size(),
                  run->children,
                  reactor::checksum(run->results),
                  run->socketBytes,
                  run->sharedBytes,
                  {},
                  {},
                  std::move(run->scaling),
                  std::move(run->reset),
                  std::move(run->recovery)};
    if (opt.latency)
        sample.latency = reactor::summarize(run->latency);
    if (sampler) {
        auto report = sampler->stop();
        if (!report)
            return std::unexpected(report.error());
        sample.memory = *report;
    }
    return sample;
}

const char* instrumentation(const Options& opt) {
    if (opt.latency && opt.memory)
        return "latency+memory";
    return opt.latency ? "latency" : opt.memory ? "memory" : "none";
}

void printCsv(const Options& opt, const char* model, std::uint64_t workers, std::uint64_t rep,
              const Sample& s) {
    std::printf("%s,%s,%lu,%lu,%lu,%lu,%.3f,%.1f,%zu", model,
                kindNames[static_cast<std::size_t>(opt.kind)], opt.tasks, workers, opt.size, rep,
                s.wall, static_cast<double>(s.completed) * 1e3 / s.wall, s.completed);
    std::printf(",%.3f,%.3f,%.3f,%.3f", s.self.user, s.self.sys, s.child.user, s.child.sys);
    std::printf(",%ld,%ld,%ld,%ld", s.self.minor, s.self.major, s.child.minor, s.child.major);
    std::printf(",%ld,%ld,%ld,%ld", s.self.voluntary, s.self.involuntary, s.child.voluntary,
                s.child.involuntary);
    std::printf(",%zu,%016lx,%s", s.children, s.sum, instrumentation(opt));
    // Columns that were not measured stay empty.
    if (s.latency)
        std::printf(",%.2f,%.2f,%.2f,%.2f", s.latency->mean, s.latency->p50, s.latency->p95,
                    s.latency->p99);
    else
        std::printf(",,,,");
    if (s.memory)
        std::printf(",%lu,%lu,%lu,%lu,%lu", s.memory->peakRssKib, s.memory->peakPssKib,
                    s.memory->peakProcesses, opt.sampleMs, s.memory->samples);
    else
        std::printf(",,,,,");
    std::printf(",%lu,%lu", s.socketBytes, s.sharedBytes);
    if (const auto& a = s.scaling)
        std::printf(",%u,%lu,%lu,%lu,%u,%u,%u,%u,%zu,%.2f", a->cpus, a->availableBytes >> 10,
                    a->budgetBytes >> 10, a->workerBytes >> 10, a->initial, a->peak, a->retired,
                    a->final, a->adjustments.size(), a->meanWorkers);
    else
        std::printf(",,,,,,,,,,");
    if (const auto& r = s.reset)
        std::printf(",%lu,%lu,%lu,%lu,%lu,%lu,%s,%lu,%lu,%lu,%lu", r->resets, r->failures,
                    r->arena.capacity >> 10, r->arena.peak >> 10, r->arena.allocs,
                    r->arena.mappings, reclaimNames[static_cast<std::size_t>(opt.reclaim)],
                    r->arena.reclaims, r->arena.advised >> 10, r->arena.failures,
                    r->arena.touched >> 10);
    else
        std::printf(",,,,,,,,,,,");
    if (const auto& r = s.recovery)
        std::printf(",%d,%u,%u,%u,%u,%u,%u,%u,%u,%.3f,%.3f\n", opt.recover, r->failures(),
                    r->crashes, r->timeouts, r->ipc, r->resets, r->retried, r->recovered,
                    r->replacements, r->meanMs, r->maxMs);
    else
        std::printf(",,,,,,,,,,,\n");
}

// Shows the repetition with the median wall time, with all of its counters.
void printSummary(const Options& opt, const char* model, std::uint64_t workers,
                  std::vector<Sample>& samples) {
    std::ranges::sort(samples, {}, &Sample::wall);
    const Sample& s = samples[samples.size() / 2];
    std::printf("\n%s (%s %lu)\n", model, s.scaling ? "max workers" : "workers", workers);
    std::printf("  wall ms     median %.3f  min %.3f  max %.3f\n", s.wall, samples.front().wall,
                samples.back().wall);
    std::printf("  tasks       %zu completed, %.1f/s, %zu processes created\n", s.completed,
                static_cast<double>(s.completed) * 1e3 / s.wall, s.children);
    for (auto [who, u] : {std::pair{"coordinator", s.self}, std::pair{"children", s.child}})
        std::printf("  %-11s user %.2f ms, sys %.2f ms, faults %ld minor %ld major, "
                    "switches %ld vol %ld invol\n",
                    who, u.user, u.sys, u.minor, u.major, u.voluntary, u.involuntary);
    std::printf("  checksum    %016lx\n", s.sum);
    if (const auto& a = s.scaling) {
        std::printf("  resources   %u CPUs, %lu MiB available, budget %lu KiB, "
                    "estimate %lu KiB per worker\n",
                    a->cpus, a->availableBytes >> 20, a->budgetBytes >> 10, a->workerBytes >> 10);
        std::printf("  scaling     initial %u, peak %u, mean %.2f, final %u; %zu created, "
                    "%u retired, %zu adjustments\n",
                    a->initial, a->peak, a->meanWorkers, a->final, s.children, a->retired,
                    a->adjustments.size());
        if (opt.trace)
            for (const auto& step : a->adjustments)
                std::printf("    %8.1f ms  %u -> %u  %s (demand %zu)\n", step.ms, step.from,
                            step.to, step.reason, step.demand);
    }
    if (const auto& r = s.reset) {
        std::printf("  state reset %lu resets, %lu failures; arena: %lu allocations, %lu mappings,\n"
                    "              peak %lu KiB per worker, %lu KiB virtual capacity in total "
                    "(not resident)\n",
                    r->resets, r->failures, r->arena.allocs, r->arena.mappings,
                    r->arena.peak >> 10, r->arena.capacity >> 10);
        std::printf("  reclaim     %s: %lu madvise calls, %lu KiB advised (not necessarily freed), "
                    "%lu failures;\n"
                    "              ~%lu KiB of arena estimated resident at the end\n",
                    reclaimNames[static_cast<std::size_t>(opt.reclaim)], r->arena.reclaims,
                    r->arena.advised >> 10, r->arena.failures, r->arena.touched >> 10);
    }
    if (const auto& r = s.recovery; r && (opt.recover || r->failures() > 0)) {
        std::printf("  recovery    %s: %u worker failures (%u crashes, %u timeouts, %u ipc, "
                    "%u failed resets); %zu tasks completed\n"
                    "              %u tasks retried, %u recovered, %u replacement workers; "
                    "failure to completion mean %.2f ms, max %.2f ms\n",
                    opt.recover ? "on" : "off", r->failures(), r->crashes, r->timeouts, r->ipc,
                    r->resets, r->completed, r->retried, r->recovered, r->replacements, r->meanMs,
                    r->maxMs);
        if (opt.trace)
            for (const auto& line : r->trace)
                std::printf("    %s\n", line.c_str());
    }
    if (s.socketBytes + s.sharedBytes > 0) {
        double mib = static_cast<double>(s.socketBytes + s.sharedBytes) / (1 << 20);
        std::printf("  payload     %.1f MiB %s, %.1f MiB/s\n", mib,
                    s.socketBytes > 0 ? "through sockets" : "in shared memory",
                    mib * 1e3 / s.wall);
    }
    if (s.latency)
        std::printf("  latency us  mean %.2f, p50 %.2f, p95 %.2f, p99 %.2f\n", s.latency->mean,
                    s.latency->p50, s.latency->p95, s.latency->p99);
    if (!s.memory)
        return;
    // Memory is the highest value seen in any repetition, not that of the median one.
    reactor::MemoryReport peak;
    for (const auto& sample : samples)
        peak.merge(*sample.memory);
    std::printf("  memory      sampled peak RSS %lu KiB, PSS %lu KiB, %lu processes; "
                "%lu samples, %lu ms interval\n",
                peak.peakRssKib, peak.peakPssKib, peak.peakProcesses, peak.samples, opt.sampleMs);
}

}

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        std::fputs(usage, stdout);
        return 0;
    }
    auto opt = parse(argc, argv);
    if (!opt) {
        std::fprintf(stderr, "error: %s\n%s", opt.error().c_str(), usage);
        return 2;
    }
    // An inherited SIG_IGN would make the kernel reap children before waitpid() sees them.
    std::signal(SIGCHLD, SIG_DFL);

    // Before any fork(), so every worker inherits the telemetry socket.
    if (opt->telemetryFd && !reactor::telemetry::enable(static_cast<int>(opt->telemetryFd))) {
        std::fputs("error: --telemetry-fd needs a connected SOCK_SEQPACKET socket\n", stderr);
        return 2;
    }
    std::vector<reactor::Task> tasks;
    for (std::uint64_t id = 0; id < opt->tasks; ++id)
        tasks.push_back({opt->kind, id, opt->seed, opt->sizes.empty() ? opt->size : opt->sizes[id]});

    reactor::Config config;
    config.timeout = std::chrono::seconds(opt->timeout);
    config.workerPath = reactor::siblingPath("reactor_worker");
    config.latency = opt->latency;
    config.arrivals = opt->arrivals;
    config.memoryBudget = opt->budgetMib << 20;
    config.reclaim = opt->reclaim;
    config.reclaimIdle = std::chrono::milliseconds(opt->reclaimIdle);
    config.reclaimTrace = opt->trace;
    config.recover = opt->recover;
    config.retries = static_cast<unsigned>(opt->retries);
    config.fault = opt->fault;

    if (opt->csv)
        std::puts("model,workload,tasks,workers,size,rep,wall_ms,tasks_per_s,completed,"
                  "self_user_ms,self_sys_ms,child_user_ms,child_sys_ms,self_minflt,self_majflt,"
                  "child_minflt,child_majflt,self_vcsw,self_ivcsw,child_vcsw,child_ivcsw,"
                  "processes,checksum,instrumentation,lat_mean_us,lat_p50_us,lat_p95_us,"
                  "lat_p99_us,peak_rss_kib,peak_pss_kib,peak_processes,sample_ms,samples,"
                  "socket_payload_bytes,shm_payload_bytes,cpus,mem_available_kib,budget_kib,"
                  "worker_estimate_kib,initial_workers,peak_workers,retired_workers,"
                  "final_workers,adjustments,mean_workers,resets,reset_failures,arena_virtual_kib,"
                  "arena_peak_kib,arena_allocs,arena_mappings,reclaim_policy,reclaims,advised_kib,"
                  "reclaim_failures,arena_touched_kib,recover,worker_failures,crashes,timeouts,"
                  "ipc_failures,reset_failed_workers,tasks_retried,tasks_recovered,"
                  "replacement_workers,recovery_mean_ms,recovery_max_ms");
    else
        std::printf("workload %s, tasks %lu, size %lu, warmup %lu, reps %lu\n",
                    kindNames[static_cast<std::size_t>(opt->kind)], opt->tasks, opt->size,
                    opt->warmup, opt->reps);
    if (!opt->csv && (opt->latency || opt->memory))
        std::printf("instrumented: %s; timings are not comparable with plain runs\n",
                    instrumentation(*opt));

    // Threads run last, so no earlier model forks from a coordinator that has used threads.
    std::optional<std::uint64_t> expected;
    for (std::size_t m = 0; m < std::size(modelNames); ++m) {
        config.model = static_cast<Model>(m);
        if (opt->model && *opt->model != config.model)
            continue;
        std::uint64_t workers = config.model == Model::Sequential ? 1
                                : config.model == Model::Adaptive ? opt->maxWorkers
                                                                  : opt->workers;
        config.workers = static_cast<unsigned>(workers);

        std::vector<Sample> samples;
        for (std::uint64_t i = 0; i < opt->warmup + opt->reps; ++i) {
            auto sample = measure(tasks, config, *opt);
            if (!sample) {
                std::fprintf(stderr, "error: %s: %s\n", modelNames[m], sample.error().c_str());
                return 1;
            }
            if (expected && *expected != sample->sum) {
                std::fprintf(stderr, "error: %s: checksum mismatch\n", modelNames[m]);
                return 1;
            }
            expected = sample->sum;
            if (i < opt->warmup)
                continue;
            if (opt->csv)
                printCsv(*opt, modelNames[m], workers, i - opt->warmup, *sample);
            samples.push_back(*sample);
        }
        if (!opt->csv)
            printSummary(*opt, modelNames[m], workers, samples);
    }
    return 0;
}
