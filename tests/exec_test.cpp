// Execution model correctness tests. Usage: reactor_test <group>
#include "metrics.hpp"
#include "reactor/executor.hpp"
#include "reactor/arena.hpp"
#include "reactor/reclaim.hpp"
#include "reactor/resources.hpp"
#include "reactor/task_context.hpp"
#include "reactor/thread_pool.hpp"
#include "reactor/util.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <new>
#include <optional>
#include <sched.h>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <utility>
#include <unistd.h>
#include <vector>

#define CHECK(cond) check((cond), #cond, __LINE__)

namespace {

using namespace std::chrono_literals;
using reactor::Config;
using reactor::Kind;
using reactor::Model;

constexpr Model pools[] = {Model::Pool, Model::Shm};
constexpr Model models[] = {Model::Sequential, Model::Fork, Model::Exec, Model::Pool,
                            Model::Shm, Model::Adaptive, Model::Threads};

void check(bool ok, const char* what, int line) {
    if (ok)
        return;
    std::fprintf(stderr, "line %d: check failed: %s\n", line, what);
    std::exit(1);
}

std::vector<reactor::Task> makeTasks(Kind kind, std::uint64_t count, std::uint64_t size) {
    std::vector<reactor::Task> tasks;
    for (std::uint64_t id = 0; id < count; ++id)
        tasks.push_back({kind, id, 7, size});
    return tasks;
}

Config makeConfig(Model model, unsigned workers = 3) {
    Config config;
    config.model = model;
    config.workers = workers;
    config.timeout = 20s;
    config.workerPath = reactor::siblingPath("reactor_worker");
    return config;
}

auto entries(const char* dir) {
    return std::distance(std::filesystem::directory_iterator(dir), {});
}

// Threads alive once a first one has come and gone; a sanitizer runtime may add its own then.
// join() can return before /proc drops the entry, so wait for that thread's own entry to go.
auto threadBaseline() {
    pid_t tid = 0;
    std::jthread([&] { tid = ::gettid(); }).join();
    auto path = "/proc/self/task/" + std::to_string(tid);
    for (int i = 0; i < 1000 && ::access(path.c_str(), F_OK) == 0; ++i)
        ::usleep(1000);
    return entries("/proc/self/task");
}

// A joined thread can linger in /proc for a moment, so allow it up to a second to vanish.
bool threadsReturnTo(std::ptrdiff_t count) {
    for (int i = 0; i < 1000 && entries("/proc/self/task") != count; ++i)
        ::usleep(1000);
    return entries("/proc/self/task") == count;
}

// No unreaped or running child is left.
bool noChildren() {
    return ::waitpid(-1, nullptr, WNOHANG) == -1 && errno == ECHILD;
}

void testWorkload() {
    for (Kind kind : {Kind::Light, Kind::Compute, Kind::Memory, Kind::Data}) {
        reactor::Task task{kind, 3, 7, 64};
        std::uint64_t result = reactor::runTask(task);
        CHECK(result == reactor::runTask(task));
        CHECK(result != reactor::runTask({kind, 4, 7, 64}));
        CHECK(result != reactor::runTask({kind, 3, 8, 64}));
        CHECK(result != reactor::runTask({kind, 3, 7, 65}));
    }
}

void testModels() {
    for (Kind kind : {Kind::Light, Kind::Compute, Kind::Memory, Kind::Data})
        for (std::uint64_t count : {1U, 17U}) {
            auto tasks = makeTasks(kind, count, 256);
            std::vector<std::uint64_t> expected;
            for (const auto& task : tasks)
                expected.push_back(reactor::runTask(task));

            for (Model model : models) {
                auto run = reactor::execute(tasks, makeConfig(model));
                CHECK(run.has_value());
                CHECK(run->results == expected);
                bool processes = model == Model::Fork || model == Model::Exec;
                std::size_t created = processes ? count : 0;
                bool pooled = model == Model::Pool || model == Model::Shm;
                if (model == Model::Adaptive)
                    created = std::min<std::size_t>({count, 3, reactor::availableCpus()});
                CHECK(run->children == (pooled ? 3 : created));
            }
        }
}

// Shared with forked children, so overlap is observed from inside the tasks themselves.
struct Gauge {
    std::atomic<int> active;
    std::atomic<int> peak;
};
Gauge* gauge;

void overlapHook(std::uint64_t) {
    int now = ++gauge->active;
    int seen = gauge->peak;
    while (now > seen && !gauge->peak.compare_exchange_weak(seen, now)) {}
    ::usleep(30'000);
    --gauge->active;
}

void testLimit() {
    void* mem = ::mmap(nullptr, sizeof(Gauge), PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    CHECK(mem != MAP_FAILED);
    gauge = new (mem) Gauge{};
    auto tasks = makeTasks(Kind::Light, 12, 1);

    for (Model model : models)
        for (unsigned workers : {1U, 3U}) {
            gauge->peak = 0;
            Config config = makeConfig(model, workers);
            config.hook = overlapHook;
            CHECK(reactor::execute(tasks, config).has_value());
            int limit = model == Model::Sequential ? 1 : static_cast<int>(workers);
            // The upper bound is the contract; above 1 also shows real concurrency.
            CHECK(gauge->peak <= limit);
            CHECK(limit == 1 || gauge->peak > 1);
        }
    ::munmap(mem, sizeof(Gauge));
}

void crashHook(std::uint64_t id) {
    if (id == 2)
        ::raise(SIGKILL);
}

void exitHook(std::uint64_t id) {
    if (id == 2)
        ::_exit(5);
}

void quitHook(std::uint64_t id) {
    if (id == 2)
        ::_exit(0);
}

// Child 0 hangs while its siblings finish, so cleanup also has live children to deal with.
void hangHook(std::uint64_t id) {
    if (id == 0)
        ::pause();
}

void expectFailure(const Config& config, std::string_view message) {
    auto tasks = makeTasks(Kind::Light, 8, 1);
    auto run = reactor::execute(tasks, config);
    CHECK(!run.has_value());
    if (run.error().find(message) == std::string::npos)
        std::fprintf(stderr, "unexpected error: %s\n", run.error().c_str());
    CHECK(run.error().find(message) != std::string::npos);
    CHECK(noChildren());
}

void testFailures() {
    auto fds = entries("/proc/self/fd");
    for (Model model : {Model::Fork, Model::Exec, Model::Pool, Model::Shm, Model::Adaptive}) {
        Config config = makeConfig(model);
        config.hook = crashHook;
        expectFailure(config, "signal 9");
        config.hook = exitHook;
        expectFailure(config, "status 5");
        config.hook = quitHook;   // a clean exit that skips the result is still a failure
        bool perTask = model == Model::Fork || model == Model::Exec;
        expectFailure(config, perTask ? "incomplete result" : "status 0");
        config.hook = hangHook;
        config.timeout = 1s;
        expectFailure(config, "timed out");
    }

    Config config = makeConfig(Model::Exec);
    config.workerPath = "/nonexistent/reactor_worker";
    expectFailure(config, "exec: No such file");
    config.workerPath = "/bin/false";
    expectFailure(config, "status 1");
    config.workerPath = "/bin/true";
    expectFailure(config, "incomplete result");

    expectFailure(makeConfig(Model::Fork, 0), "workers");
    expectFailure(makeConfig(Model::Pool, 0), "workers");
    expectFailure(makeConfig(Model::Shm, 0), "workers");
    expectFailure(makeConfig(Model::Adaptive, 0), "workers");
    CHECK(entries("/proc/self/fd") == fds);

    // A task that cannot map its memory fails the run in every model.
    for (Model model : models) {
        auto tasks = makeTasks(Kind::Memory, 2, 1ULL << 50);
        CHECK(!reactor::execute(tasks, makeConfig(model)).has_value());
        CHECK(noChildren());
    }
}

// The process that ran each task, written by the workers into shared memory.
pid_t* ranBy;

void pidHook(std::uint64_t id) {
    ranBy[id] = ::getpid();
}

// Task 1 kills the other worker after it has finished task 0 and is waiting for work.
void killIdleHook(std::uint64_t id) {
    pidHook(id);
    if (id == 1) {
        ::usleep(200'000);
        ::kill(ranBy[0], SIGKILL);
        ::usleep(200'000);
    }
}

void testRecycle() {
    constexpr std::size_t count = 1000;
    void* mem = ::mmap(nullptr, count * sizeof(pid_t), PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    CHECK(mem != MAP_FAILED);
    ranBy = static_cast<pid_t*>(mem);
    auto fds = entries("/proc/self/fd");
    auto tasks = makeTasks(Kind::Light, count, 1);
    auto expected = reactor::execute(tasks, makeConfig(Model::Sequential));
    CHECK(expected.has_value());

    for (Model model : pools) {
        for (unsigned workers : {1U, 4U}) {
            Config config = makeConfig(model, workers);
            config.hook = pidHook;
            auto run = reactor::execute(tasks, config);
            CHECK(run.has_value() && run->results == expected->results);
            CHECK(run->children == workers);
            // Every task ran in one of exactly `workers` processes, none of them this one.
            std::set<pid_t> pids(ranBy, ranBy + count);
            CHECK(pids.size() == workers && !pids.contains(::getpid()));
            CHECK(noChildren());
        }

        auto none = reactor::execute({}, makeConfig(model, 2));
        CHECK(none.has_value() && none->results.empty());
        CHECK(noChildren());

        Config config = makeConfig(model, 2);
        config.hook = killIdleHook;
        auto run = reactor::execute(std::span(tasks).first(2), config);
        CHECK(!run.has_value() && run.error().find("signal 9") != std::string::npos);
        CHECK(noChildren());
    }
    CHECK(entries("/proc/self/fd") == fds);
    ::munmap(mem, count * sizeof(pid_t));
}

// Whether any slot region is still mapped here.
bool slotsMapped() {
    std::ifstream maps("/proc/self/maps");
    std::string line;
    while (std::getline(maps, line))
        if (line.find("memfd:reactor-slots") != std::string::npos)
            return true;
    return false;
}

void mappedHook(std::uint64_t) {
    if (!slotsMapped())
        ::_exit(9);
}

// Payload transfer through both pool models.
void testIpc() {
    auto fds = entries("/proc/self/fd");
    // Mixed sizes, so a slot holds a short input after a long one. Far larger than a socket buffer
    // at the top end. 3 workers give separate slots; 1 reuses one slot throughout.
    std::vector<reactor::Task> tasks;
    std::uint64_t bytes = 0;
    for (std::uint64_t id = 0; id < 24; ++id) {
        constexpr std::uint64_t sizes[] = {4096, 4, 1024, 64};
        tasks.push_back({Kind::Data, id, 7, sizes[id % 4]});
        bytes += sizes[id % 4] * 1024;
    }
    auto expected = reactor::execute(tasks, makeConfig(Model::Sequential));
    CHECK(expected.has_value());

    for (Model model : pools)
        for (unsigned workers : {1U, 3U}) {
            Config config = makeConfig(model, workers);
            if (model == Model::Shm)
                config.hook = mappedHook;   // workers really do have the region
            auto run = reactor::execute(tasks, config);
            CHECK(run.has_value() && run->results == expected->results);
            CHECK(run->socketBytes == (model == Model::Pool ? bytes : 0));
            CHECK(run->sharedBytes == (model == Model::Shm ? bytes : 0));
            CHECK(noChildren() && !slotsMapped());

            // A worker dying with large payloads in flight fails the run cleanly.
            config.hook = crashHook;
            auto failed = reactor::execute(tasks, config);
            CHECK(!failed.has_value() && failed.error().find("signal 9") != std::string::npos);
            CHECK(noChildren() && !slotsMapped());
        }

    reactor::Task big{Kind::Data, 0, 7, reactor::maxPayloadKib + 1};
    for (Model model : models) {
        CHECK(!reactor::execute(std::span(&big, 1), makeConfig(model)).has_value());
        CHECK(noChildren() && !slotsMapped());
    }
    CHECK(entries("/proc/self/fd") == fds);
}

void testPool() {
    auto threads = threadBaseline();
    std::atomic<int> count = 0;
    {
        reactor::ThreadPool pool(4);
        for (int i = 0; i < 100; ++i)
            pool.submit([&] { ++count; });
        CHECK(pool.wait(10s));
        CHECK(count == 100);

        // An exception reaches the waiter once, and the pool stays usable.
        pool.submit([] { throw std::runtime_error("job failed"); });
        bool caught = false;
        try {
            pool.wait(10s);
        } catch (const std::runtime_error&) {
            caught = true;
        }
        CHECK(caught);
        pool.submit([&] { ++count; });
        CHECK(pool.wait(10s));
        CHECK(count == 101);

        // A job that outlasts the stall interval makes wait() give up; progress does not.
        for (int i = 0; i < 15; ++i)
            pool.submit([] { ::usleep(400'000); });
        CHECK(pool.wait(1s));
        pool.submit([] { ::usleep(2'500'000); });
        CHECK(!pool.wait(1s));
        CHECK(pool.wait(10s));
    }

    // Shutdown with idle threads, and with work still queued.
    { reactor::ThreadPool idle(8); }
    std::atomic<int> ran = 0;
    {
        reactor::ThreadPool busy(1);
        for (int i = 0; i < 1000; ++i)
            busy.submit([&] {
                ::usleep(1000);
                ++ran;
            });
    }
    CHECK(ran < 1000);
    CHECK(threadsReturnTo(threads));
}

// Resident pages of [mem, mem + bytes), by mincore().
std::size_t resident(const void* mem, std::size_t bytes) {
    auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    std::vector<unsigned char> vec((bytes + page - 1) / page);
    CHECK(::mincore(const_cast<void*>(mem), bytes, vec.data()) == 0);
    std::size_t pages = 0;
    for (unsigned char v : vec)
        pages += v & 1;
    return pages;
}

void fill(std::byte* mem, std::size_t bytes, unsigned char value) {
    std::memset(mem, value, bytes);
}

bool all(const std::byte* mem, std::size_t bytes, unsigned char value) {
    for (std::size_t i = 0; i < bytes; ++i)
        if (mem[i] != static_cast<std::byte>(value))
            return false;
    return true;
}

// Arena::reclaim(): which pages go, which stay, and that the arena works afterwards.
void testReclaimArena() {
    namespace rf = reactor;
    auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    rf::Arena arena;
    CHECK(arena.reclaim().value() == 0);   // nothing mapped yet

    // After a reset every touched page is unused: all go, and mincore shows them not resident.
    auto mem = arena.alloc(4 << 20, page);
    CHECK(mem.has_value());
    std::byte* base = *mem;
    fill(base, 4 << 20, 0xab);
    CHECK(resident(base, 4 << 20) == (4 << 20) / page && arena.stats().touched == 4 << 20);
    arena.reset();
    CHECK(arena.stats().last == 4 << 20);
    CHECK(arena.reclaim().value() == 4 << 20);
    CHECK(resident(base, 4 << 20) == 0 && arena.stats().touched == 0);
    CHECK(arena.stats().reclaims == 1 && arena.stats().advised == 4 << 20);
    // Nothing touched since: no second madvise() call.
    CHECK(arena.reclaim().value() == 0 && arena.stats().reclaims == 1);

    // The mapping is intact: the same address is handed out, the new pages read as zero until
    // written, and they work like any other.
    auto again = arena.alloc(4 << 20, page);
    CHECK(again && *again == base && all(base, 4 << 20, 0));
    fill(base, 4 << 20, 0xcd);
    CHECK(all(base, 4 << 20, 0xcd) && arena.stats().touched == 4 << 20);

    // keep leaves that many bytes (rounded up to pages) of the warm start resident.
    arena.reset();
    CHECK(arena.reclaim((1 << 20) + 1).value() == (3 << 20) - page);
    CHECK(resident(base, 4 << 20) == (1 << 20) / page + 1 && base[0] == static_cast<std::byte>(0xcd));
    CHECK(arena.stats().touched == (1 << 20) + page);

    // Memory in use is never touched: the page holding the end of an allocation stays too.
    arena.reset();
    auto live = arena.alloc((1 << 20) + 100, 64);
    CHECK(live && *live == base);
    fill(base, 1 << 20, 0x11);
    // The warm part left by the earlier reclaim ends at the page after the live data: nothing to do.
    CHECK(arena.reclaim().value() == 0 && all(base, 1 << 20, 0x11));
    auto second = arena.alloc(3 << 20, page);       // does not fit the first chunk: new mapping
    CHECK(second && arena.stats().mappings == 2);
    fill(*second, 3 << 20, 0x22);
    base[(1 << 20) + 50] = static_cast<std::byte>(0x33);
    CHECK(arena.reclaim().value() == 0);   // nothing beyond the live data in either chunk
    arena.reset();
    CHECK(arena.alloc(64).has_value());   // used = 64 bytes of the first chunk
    auto freed = arena.reclaim().value();
    // The first chunk's warm 1 MiB (less its first page, which holds the live 64 bytes) and all
    // of the second chunk.
    CHECK(freed == (1 << 20) + (3 << 20));
    CHECK(resident(*second, 3 << 20) == 0 && resident(base, page) == 1);
    CHECK(arena.stats().failures == 0);
}

std::optional<std::uint64_t> plenty() { return std::uint64_t{8} << 30; }
int lowCalls = 0;
std::optional<std::uint64_t> low() {
    ++lowCalls;
    return std::uint64_t{16} << 20;
}

// Feeds `count` tasks of `kib` KiB to the policy; returns the decisions that reclaimed.
std::vector<reactor::Decision> feed(reactor::Reclaimer& r, std::uint64_t kib, unsigned count,
                                    std::uint64_t& touched,
                                    std::optional<std::uint64_t> (*available)() = nullptr) {
    std::vector<reactor::Decision> out;
    for (unsigned i = 0; i < count; ++i) {
        reactor::ArenaStats s;
        s.last = kib << 10;
        touched = std::max(touched, s.last);
        s.touched = touched;
        auto d = r.afterTask(s, available);
        if (d.reclaim) {
            r.applied(d, touched - d.keep, false);
            touched = d.keep;
        }
        out.push_back(d);
    }
    std::erase_if(out, [](const auto& d) { return !d.reclaim; });
    return out;
}

void testReclaimPolicy() {
    namespace rf = reactor;
    std::uint64_t touched = 0;
    constexpr std::uint64_t mib = 1 << 20;

    // Retain never reclaims and never asks for the idle timer; Immediate always does.
    rf::Reclaimer retain(rf::Reclaim::Retain, 0);
    CHECK(feed(retain, 4096, 20, touched).empty() && !retain.wantsIdle({.touched = 64 * mib}));
    touched = 0;
    rf::Reclaimer immediate(rf::Reclaim::Immediate, 0);
    auto every = feed(immediate, 64, 5, touched);
    CHECK(every.size() == 5 && every[0].keep == 0 && !immediate.wantsIdle({.touched = 64 * mib}));
    CHECK(!immediate.afterTask({}, nullptr).reclaim);   // nothing resident, nothing to do

    // Adaptive: steady reuse of the same amount is never reclaimed, even under a cooldown of 0.
    touched = 0;
    rf::Reclaimer steady(rf::Reclaim::Adaptive, 0);
    CHECK(feed(steady, 4096, 50, touched, plenty).empty());
    // Alternating large and small tasks inside the window count as sustained demand.
    for (int i = 0; i < 10; ++i)
        CHECK(feed(steady, i % 2 ? 4096 : 64, 1, touched, plenty).empty());

    // Demand drops: reclaimed once the small tasks fill the window, down to what they need.
    auto drop = feed(steady, 64, 3, touched, plenty);
    CHECK(drop.empty());   // the large task is still inside the window
    drop = feed(steady, 64, 1, touched, plenty);
    CHECK(drop.size() == 1 && drop[0].keep == 64 << 10 && std::string_view(drop[0].reason) ==
          "demand dropped");
    CHECK(touched == 64 << 10);
    // Tasks then continue at the small size: no more reclaiming.
    CHECK(feed(steady, 64, 40, touched, plenty).empty());

    // History: if the next task needs what was reclaimed, the cooldown doubles (4 -> 8).
    rf::Reclaimer shy(rf::Reclaim::Adaptive, 0);
    touched = 0;
    CHECK(feed(shy, 4096, 4, touched, plenty).empty());
    CHECK(feed(shy, 64, 4, touched, plenty).size() == 1);
    CHECK(feed(shy, 4096, 1, touched, plenty).empty());   // refaulted all of it
    CHECK(feed(shy, 64, 6, touched, plenty).empty());     // without the backoff: after 3
    CHECK(feed(shy, 64, 1, touched, plenty).size() == 1);

    // Memory pressure reclaims all unused memory, but only asks the system when it could matter.
    rf::Reclaimer tight(rf::Reclaim::Adaptive, 0);
    touched = 0;
    lowCalls = 0;
    CHECK(feed(tight, 64, 10, touched, low).empty() && lowCalls == 0);   // too little to bother
    touched = 0;
    auto pressure = feed(tight, 4096, 4, touched, low);
    CHECK(pressure.size() == 1 && pressure[0].keep == 0 && lowCalls >= 1 &&
          std::string_view(pressure[0].reason) == "memory pressure");

    // The advisory budget overrides the cooldown but still keeps what recent tasks need.
    rf::Reclaimer capped(rf::Reclaim::Adaptive, 2 * mib);
    touched = 0;
    auto over = feed(capped, 8192, 1, touched, plenty);
    CHECK(over.size() == 1 && over[0].keep == 2 * mib &&
          std::string_view(over[0].reason) == "over budget");

    // Idle: a worker with warm pages gets the timer, and an idle decision gives them all back.
    rf::Reclaimer idle(rf::Reclaim::Adaptive, 0);
    CHECK(!idle.wantsIdle({.touched = 4096}) && idle.wantsIdle({.touched = mib}));
    auto d = idle.onIdle({.touched = mib});
    CHECK(d.reclaim && d.idle && d.keep == 0);
    // After a failed madvise() the policy stops trying.
    idle.applied(d, 0, true);
    CHECK(!idle.wantsIdle({.touched = mib}) && !idle.onIdle({.touched = mib}).reclaim);
    CHECK(!idle.afterTask({.last = 0, .touched = 64 * mib}, plenty).reclaim);
}

// Whole runs on one persistent worker under each policy.
void testReclaimRun() {
    namespace rf = reactor;
    // 6 large tasks, 8 small ones, 6 large ones.
    std::vector<rf::Task> tasks;
    for (std::uint64_t id = 0; id < 20; ++id)
        tasks.push_back({Kind::Memory, id, 7, id < 6 || id >= 14 ? std::uint64_t{4096} : 64});
    auto expected = rf::execute(tasks, makeConfig(Model::Fork));
    CHECK(expected.has_value());

    for (auto [policy, calls] : {std::pair{rf::Reclaim::Retain, 0U}, {rf::Reclaim::Immediate, 20U},
                                 {rf::Reclaim::Adaptive, 1U}}) {
        Config config = makeConfig(Model::Adaptive, 1);
        config.reclaim = policy;
        auto run = rf::execute(tasks, config);
        CHECK(run.has_value() && run->results == expected->results && run->children == 1);
        const auto& a = run->reset->arena;
        CHECK(a.reclaims == calls && a.failures == 0 && run->reset->failures == 0);
        CHECK(a.mappings == 1 && a.allocs == 20);   // the mapping survives every reclaim
        if (policy == rf::Reclaim::Retain)
            CHECK(a.advised == 0 && a.touched == 4 << 20);
        if (policy == rf::Reclaim::Immediate)   // every task's pages, refaulted each time
            CHECK(a.touched == 0 && a.advised == 12 * (4 << 20) + 8 * (64 << 10));
        if (policy == rf::Reclaim::Adaptive)   // one reclaim when the demand drops, none later
            CHECK(a.advised == (4 << 20) - (64 << 10));
    }

    // Steady demand: adaptive keeps the pages, so it is as cheap as retain.
    auto steady = makeTasks(Kind::Memory, 30, 1024);
    auto run = rf::execute(steady, makeConfig(Model::Adaptive, 1));
    CHECK(run.has_value() && run->reset->arena.reclaims == 0 && run->reset->arena.touched == 1 << 20);

    // Idle: after the idle time the worker gives its pages back without being stopped.
    Config config = makeConfig(Model::Adaptive, 1);
    config.reclaimIdle = 40ms;
    config.arrivals = {0ms, 400ms};
    run = rf::execute(makeTasks(Kind::Memory, 2, 4096), config);
    CHECK(run.has_value() && run->children == 1 && run->reset->arena.reclaims >= 1);
    CHECK(run->reset->arena.advised >= 4 << 20 && run->reset->arena.touched <= 4 << 20);
    CHECK(noChildren());
}

void testArena() {
    using reactor::Arena;
    auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    Arena arena(8 << 20);
    CHECK(arena.stats().capacity == 0);   // nothing is mapped before the first allocation

    // Alignment, and distinct non-overlapping blocks.
    std::byte* prev = nullptr;
    std::byte* base = nullptr;
    for (std::size_t align : {1UL, 8UL, 16UL, 64UL, 4096UL}) {
        auto a = arena.alloc(3, 1);
        auto b = arena.alloc(100, align);
        CHECK(a && b && reinterpret_cast<std::uintptr_t>(*b) % align == 0 && *b > *a + 2);
        std::memset(*b, 0xAB, 100);
        prev = *b;
        if (!base)
            base = *a;
    }
    CHECK(prev != nullptr);
    CHECK(arena.stats().mappings == 1 && arena.stats().allocs == 10);
    auto peak = arena.stats().peak;
    CHECK(peak > 500 && arena.stats().used == peak);

    // Reset keeps the mapping and hands the same memory out again, without clearing it.
    CHECK(arena.alloc(64).has_value());
    peak = arena.stats().peak;
    arena.reset();
    CHECK(arena.stats().used == 0 && arena.stats().peak == peak);
    auto again = arena.alloc(64);
    CHECK(again && *again == base && arena.stats().mappings == 1);

    // A larger request adds a mapping, and a later task of the same size reuses it.
    arena.reset();
    auto big = arena.alloc(3 << 20);
    CHECK(big && arena.stats().mappings == 2 && arena.stats().capacity >= (1 << 20) + (3 << 20));
    auto mapped = arena.stats().capacity;
    for (int i = 0; i < 5; ++i) {
        arena.reset();
        CHECK(arena.alloc(1000) && arena.alloc(3 << 20));
    }
    CHECK(arena.stats().mappings == 2 && arena.stats().capacity == mapped);

    // Bad requests and the limit fail cleanly and leave the arena usable.
    CHECK(!arena.alloc(0));
    CHECK(!arena.alloc(16, 3));
    CHECK(!arena.alloc(16, 0));
    CHECK(!arena.alloc(16, 2 * page));
    CHECK(!arena.alloc(std::size_t{1} << 40));
    CHECK(!arena.alloc(~std::size_t{0}));
    arena.reset();
    CHECK(!arena.alloc(6 << 20));   // 4 MiB are mapped, and the limit is 8
    CHECK(arena.alloc(1 << 20).has_value());
    CHECK(arena.stats().capacity == mapped);

    Arena tiny(page);
    CHECK(tiny.alloc(page) && !tiny.alloc(1));
}

pid_t* ranBy2;
std::uint64_t* seen;

void seenHook(std::uint64_t id) {
    ranBy2[id] = ::getpid();
    // Descriptors open just before the task: only the worker's permanent ones if reset worked.
    seen[id] = static_cast<std::uint64_t>(entries("/proc/self/fd"));
}

// The State workload leaves marks in the process; a reset worker must show none of them.
void testReset() {
    namespace rf = reactor;
    ::umask(022);
    constexpr std::size_t count = 40;
    void* mem = ::mmap(nullptr, 2 * count * 8, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS,
                       -1, 0);
    CHECK(mem != MAP_FAILED);
    ranBy2 = static_cast<pid_t*>(mem);
    seen = static_cast<std::uint64_t*>(mem) + count;
    auto fds = entries("/proc/self/fd");
    auto tasks = makeTasks(Kind::State, count, 64);
    auto fresh = rf::execute(tasks, makeConfig(Model::Fork));
    CHECK(fresh.has_value());
    for (auto result : fresh->results)
        CHECK((result & rf::stateMask) == 0);   // a new process has nothing left over

    // Without a reset the worker keeps what each task left: every mark is seen by later tasks.
    auto plain = rf::execute(tasks, makeConfig(Model::Shm, 1));
    CHECK(plain.has_value() && !plain->reset);
    CHECK((plain->results[0] & rf::stateMask) == 0);
    for (std::size_t i = 1; i < count; ++i) {
        auto v = plain->results[i];
        CHECK((v & rf::leftUmask) && (v & rf::leftCwd) && (v & rf::leftSigmask));
        CHECK((v >> rf::leftFdsShift & 0xff) == i);
    }

    // With one, one worker runs them all, and each sees a clean process like a fresh one.
    Config config = makeConfig(Model::Adaptive, 1);
    config.hook = seenHook;
    auto run = rf::execute(tasks, config);
    CHECK(run.has_value() && run->results == fresh->results && run->reset);
    CHECK(run->children == 1);
    std::set<pid_t> pids(ranBy2, ranBy2 + count);
    CHECK(pids.size() == 1 && !pids.contains(::getpid()));
    // Same descriptor count before every task: nothing accumulated, and the permanent ones stay.
    std::set<std::uint64_t> counts(seen, seen + count);
    CHECK(counts.size() == 1);
    const rf::ResetStats& stats = *run->reset;
    CHECK(stats.resets == count && stats.failures == 0 && run->resetError.empty());
    CHECK(stats.arena.allocs == count && stats.arena.mappings == 1);   // one mapping, reused
    CHECK(stats.arena.peak == 64 * 1024 && stats.arena.capacity >= stats.arena.peak);
    // The shared region stays mapped in the worker through every reset.
    config.hook = mappedHook;
    run = rf::execute(tasks, config);
    CHECK(run.has_value() && run->results == fresh->results && !slotsMapped());
    config.hook = seenHook;
    CHECK(::umask(022) == 022);   // the coordinator's own state is untouched
    CHECK(noChildren() && entries("/proc/self/fd") == fds);

    // Several workers: the figures are summed, and results stay equivalent for every workload.
    for (Kind kind : {Kind::Light, Kind::Compute, Kind::Memory, Kind::Data, Kind::State}) {
        auto batch = makeTasks(kind, 60, 64);
        auto expected = rf::execute(batch, makeConfig(Model::Fork));
        auto got = rf::execute(batch, makeConfig(Model::Adaptive, 3));
        CHECK(expected.has_value() && got.has_value() && got->results == expected->results);
        CHECK(got->reset && got->reset->resets == 60 && got->reset->failures == 0);
        // Only the memory and state workloads use the arena; each worker maps at most once.
        bool uses = kind == Kind::Memory || kind == Kind::State;
        CHECK(got->reset->arena.allocs == (uses ? 60U : 0U));
        CHECK(got->reset->arena.mappings <= (uses ? got->children : 0U));
    }
    CHECK(rf::execute(makeTasks(Kind::State, 2, 1), makeConfig(Model::Sequential)).error() ==
          "state tasks need a process model");
    CHECK(!rf::execute(makeTasks(Kind::State, 2, 1), makeConfig(Model::Threads)));
    CHECK(!rf::execute(makeTasks(Kind::State, 2, 0), makeConfig(Model::Adaptive, 1)));

    // A task that closes its tracked descriptor itself breaks the contract. Its reset fails, so
    // the worker is removed after the task; the run continues with a replacement.
    tasks = makeTasks(Kind::State, 12, 64);
    tasks[3].seed = rf::resetFaultSeed;
    config = makeConfig(Model::Adaptive, 1);
    config.hook = seenHook;
    run = rf::execute(tasks, config);
    CHECK(run.has_value() && run->reset && run->reset->failures == 1);
    CHECK(run->reset->resets == 11 && run->children == 2 && !run->resetError.empty());
    CHECK(ranBy2[0] == ranBy2[3] && ranBy2[4] != ranBy2[3] && ranBy2[4] == ranBy2[11]);
    CHECK(noChildren() && entries("/proc/self/fd") == fds);
    ::munmap(mem, 2 * count * 8);
}

void testRepeat() {
    auto threads = threadBaseline();
    auto fds = entries("/proc/self/fd");
    auto tasks = makeTasks(Kind::Memory, 16, 64);
    for (int i = 0; i < 25; ++i)
        for (Model model : models) {
            auto run = reactor::execute(tasks, makeConfig(model, 4));
            CHECK(run.has_value());
            CHECK(noChildren());
        }
    CHECK(entries("/proc/self/fd") == fds);
    CHECK(threadsReturnTo(threads));
}

void napHook(std::uint64_t) {
    ::usleep(20'000);
}

void napPidHook(std::uint64_t id) {
    pidHook(id);
    napHook(id);
}

// Halfway through, a worker restricts the coordinator to one CPU.
void narrowHook(std::uint64_t id) {
    if (id == 8) {
        cpu_set_t set;
        CPU_ZERO(&set);
        ::sched_getaffinity(::getppid(), sizeof(set), &set);
        std::size_t first = 0;
        while (!CPU_ISSET(first, &set))
            ++first;
        CPU_ZERO(&set);
        CPU_SET(first, &set);
        ::sched_setaffinity(::getppid(), sizeof(set), &set);
    }
    ::usleep(20'000);
}

void testAdaptive() {
    using reactor::selectWorkers;
    // The smallest of CPUs, configured maximum, memory and demand, but one worker when idle.
    CHECK(selectWorkers(8, 16, 100, 100) == 8);
    CHECK(selectWorkers(16, 4, 100, 100) == 4);
    CHECK(selectWorkers(8, 8, 3, 100) == 3);
    CHECK(selectWorkers(8, 8, 100, 2) == 2);
    CHECK(selectWorkers(8, 8, 100, 0) == 1);
    CHECK(selectWorkers(8, 8, 0, 100) == 0);
    constexpr std::uint64_t mib = 1 << 20, plenty = reactor::memoryReserve + 1000 * mib;
    CHECK(reactor::memoryWorkers(10 * mib, 2 * mib, plenty, 0) == 5);     // the budget
    CHECK(reactor::memoryWorkers(100 * mib, 2 * mib, reactor::memoryReserve + 7 * mib, 1) == 4);
    CHECK(reactor::memoryWorkers(100 * mib, 2 * mib, reactor::memoryReserve - 3 * mib, 5) == 3);
    CHECK(reactor::memoryWorkers(100 * mib, 2 * mib, 0, 5) == 0);
    reactor::Task data{Kind::Data, 0, 7, 1024};
    CHECK(reactor::workerEstimate(std::span(&data, 1)) == reactor::workerOverhead + mib + 4096);
    reactor::Task memory{Kind::Memory, 0, 7, 2048};
    CHECK(reactor::workerEstimate(std::span(&memory, 1)) == reactor::workerOverhead + 2 * mib);

    auto fds = entries("/proc/self/fd");
    unsigned cpus = reactor::availableCpus();
    unsigned expectedPeak = std::min(cpus, 4U);

    // Small batch, burst, idle gap, second burst: workers are added, retired and added again.
    void* mem = ::mmap(nullptr, 100 * sizeof(pid_t), PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    CHECK(mem != MAP_FAILED);
    ranBy = static_cast<pid_t*>(mem);
    auto tasks = makeTasks(Kind::Data, 81, 64);
    auto expected = reactor::execute(tasks, makeConfig(Model::Sequential));
    CHECK(expected.has_value());
    Config config = makeConfig(Model::Adaptive, 4);
    config.hook = napPidHook;
    config.idleRetire = 60ms;
    config.arrivals.assign(1, 0ms);
    config.arrivals.insert(config.arrivals.end(), 40, 50ms);
    config.arrivals.insert(config.arrivals.end(), 40, 900ms);
    auto run = reactor::execute(tasks, config);
    CHECK(run.has_value() && run->results == expected->results && run->scaling);
    const reactor::Scaling& scaling = *run->scaling;
    CHECK(scaling.initial == 1 && scaling.peak == expectedPeak && scaling.cpus == cpus);
    std::set<pid_t> pids(ranBy, ranBy + tasks.size());
    CHECK(pids.size() == run->children && run->children == scaling.retired + scaling.final);
    if (cpus > 1) {
        CHECK(scaling.retired >= expectedPeak - 1);
        CHECK(run->children >= 2 * expectedPeak - 1);
    }
    CHECK(noChildren() && !slotsMapped());

    // Fixed pools take the same arrival pattern.
    for (Model model : pools) {
        Config fixed = config;
        fixed.model = model;
        auto same = reactor::execute(tasks, fixed);
        CHECK(same.has_value() && same->results == expected->results && !same->scaling);
    }
    ::munmap(mem, 100 * sizeof(pid_t));

    // A budget for two workers holds the pool to two, whatever the demand.
    auto batch = makeTasks(Kind::Data, 40, 64);
    Config budget = makeConfig(Model::Adaptive, 4);
    budget.hook = napHook;
    budget.memoryBudget = 2 * reactor::workerEstimate(batch) + 1;
    run = reactor::execute(batch, budget);
    CHECK(run.has_value() && run->scaling->peak == std::min(cpus, 2U));
    CHECK(run->children <= 2);

    // Too little for even one worker: an error, and nothing is started.
    budget.memoryBudget = reactor::workerOverhead / 2;
    run = reactor::execute(batch, budget);
    CHECK(!run.has_value() && run.error().find("memory budget") != std::string::npos);
    CHECK(noChildren());

    // Only the CPUs in the affinity mask count, at the start and when it narrows during a run.
    cpu_set_t all;
    CHECK(::sched_getaffinity(0, sizeof(all), &all) == 0);
    Config narrow = makeConfig(Model::Adaptive, 4);
    narrow.hook = narrowHook;
    run = reactor::execute(batch, narrow);
    CHECK(run.has_value() && run->scaling->initial == expectedPeak);
    CHECK(run->scaling->final == 1 && run->scaling->retired == expectedPeak - 1);
    CHECK(reactor::availableCpus() == 1);
    run = reactor::execute(batch, makeConfig(Model::Adaptive, 4));
    CHECK(run.has_value() && run->scaling->cpus == 1 && run->children == 1);
    CHECK(::sched_setaffinity(0, sizeof(all), &all) == 0);

    Config unsorted = makeConfig(Model::Adaptive);
    unsorted.arrivals = {10ms, 0ms};
    CHECK(!reactor::execute(std::span(batch).first(2), unsorted).has_value());
    CHECK(!reactor::execute(std::span(batch).first(3), config).has_value());
    CHECK(noChildren() && !slotsMapped());
    CHECK(entries("/proc/self/fd") == fds);
}

void testLatency() {
    std::vector<std::chrono::nanoseconds> times;
    for (int us = 100; us >= 1; --us)
        times.emplace_back(us * 1000);
    reactor::Latency stats = reactor::summarize(times);
    CHECK(stats.mean == 50.5 && stats.p50 == 50 && stats.p95 == 95 && stats.p99 == 99);
    CHECK(reactor::summarize(std::span(times).first(1)).p99 == 100);

    auto tasks = makeTasks(Kind::Light, 5, 1);
    for (Model model : models) {
        Config config = makeConfig(model, 1);
        auto plain = reactor::execute(tasks, config);
        CHECK(plain.has_value() && plain->latency.empty());

        config.latency = true;
        config.hook = napHook;
        auto start = std::chrono::steady_clock::now();
        auto run = reactor::execute(tasks, config);
        auto wall = std::chrono::steady_clock::now() - start;
        CHECK(run.has_value() && run->latency.size() == tasks.size());
        // One at a time, so task i has also waited for the i tasks ahead of it.
        for (std::size_t i = 0; i < tasks.size(); ++i) {
            CHECK(run->latency[i] >= (i + 1) * 20ms);
            CHECK(run->latency[i] <= wall);
        }
    }
}

// Writes every page of a fresh mapping so that it is resident.
void* touch(std::size_t bytes) {
    void* mem = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    CHECK(mem != MAP_FAILED);
    std::memset(mem, 1, bytes);
    return mem;
}

void testMemory() {
    auto parsed = reactor::parseRollup("00-ff ---p [rollup]\nRss:   12 kB\nPss:    7 kB\n"
                                       "Pss_Anon:  3 kB\n");
    CHECK(parsed && parsed->rssKib == 12 && parsed->pssKib == 7);
    CHECK(!reactor::parseRollup("Rss: 12 kB\n"));
    CHECK(!reactor::parseRollup(""));
    auto self = reactor::readRollup(::getpid());
    CHECK(self && self->pssKib > 0 && self->rssKib >= self->pssKib);
    CHECK(!reactor::readRollup(-1));   // as for a process that has gone

    constexpr std::size_t bytes = 32 << 20;
    reactor::MemorySampler sampler;
    CHECK(sampler.start(reactor::siblingPath("reactor_sampler"), 1).has_value());
    void* mine = touch(bytes);
    int ready[2];
    CHECK(::pipe(ready) == 0);
    pid_t pid = ::fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        ::alarm(30);
        touch(bytes);
        reactor::writeFull(ready[1], "x", 1);
        ::pause();
        ::_exit(0);
    }
    char byte;
    CHECK(reactor::readFull(ready[0], &byte, 1) == 1);
    ::usleep(200'000);
    auto report = sampler.stop();
    CHECK(::kill(pid, SIGKILL) == 0 && ::waitpid(pid, nullptr, 0) == pid);
    ::close(ready[0]);
    ::close(ready[1]);
    ::munmap(mine, bytes);

    // Both processes' regions are in the aggregate, and the sampler has been reaped.
    CHECK(report.has_value());
    CHECK(report->peakRssKib >= 2 * bytes / 1024 && report->peakPssKib >= 2 * bytes / 1024);
    CHECK(report->peakProcesses == 2 && report->samples > 1);
    CHECK(noChildren());

    reactor::MemorySampler missing;
    CHECK(!missing.start("/nonexistent/reactor_sampler", 1).has_value());
    CHECK(noChildren());
}

// Exit status of reactor_bench for the given arguments, with its output discarded.
int bench(std::vector<std::string> args) {
    args.insert(args.begin(), reactor::siblingPath("reactor_bench"));
    std::vector<char*> argv;
    for (auto& arg : args)
        argv.push_back(arg.data());
    argv.push_back(nullptr);

    pid_t pid = ::fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        ::alarm(60);
        if (!std::freopen("/dev/null", "w", stdout) || !std::freopen("/dev/null", "w", stderr))
            ::_exit(126);
        ::execv(argv[0], argv.data());
        ::_exit(127);
    }
    int status = 0;
    CHECK(::waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status));
    return WEXITSTATUS(status);
}

// Recovery config: adaptive, with a real failure injected into task 3 on its first `times`
// attempts. Every run is compared with the same tasks run without a fault.
Config recoverConfig(unsigned workers, reactor::Fault mode, unsigned times) {
    Config config = makeConfig(Model::Adaptive, workers);
    config.recover = true;
    config.fault = {mode, 3, times};
    return config;
}

void testRecovery() {
    namespace rf = reactor;
    auto fds = entries("/proc/self/fd");
    auto tasks = makeTasks(Kind::Compute, 24, 20000);
    auto expected = rf::execute(tasks, makeConfig(Model::Sequential));
    CHECK(expected.has_value());
    std::uint64_t sum = rf::checksum(expected->results);

    // One worker crashes in task 3. The task is retried once, on a replacement that takes over
    // the freed slot, and each task result is accepted exactly once, with the same results.
    for (unsigned workers : {1U, 4U}) {
        auto run = rf::execute(tasks, recoverConfig(workers, rf::Fault::Crash, 1));
        CHECK(run.has_value() && run->recovery);
        const auto& r = *run->recovery;
        CHECK(run->results == expected->results && rf::checksum(run->results) == sum);
        CHECK(r.completed == tasks.size());
        CHECK(r.failures() == 1 && r.crashes == 1 && r.timeouts == 0 && r.ipc == 0);
        CHECK(r.retried == 1 && r.recovered == 1 && !r.trace.empty() && r.maxMs > 0);
        if (workers == 1) {
            CHECK(r.replacements == 1 && run->children == 2);   // the one slot was reused
            CHECK(run->scaling->retired == 0);   // a failure is not counted as a retirement
        } else {
            CHECK(run->children >= 1 && run->children <= workers + r.replacements);
        }
        CHECK(noChildren() && entries("/proc/self/fd") == fds);
    }

    // The same fault without recovery still ends the run, as in the fixed models.
    Config plain = recoverConfig(2, rf::Fault::Crash, 1);
    plain.recover = false;
    auto failed = rf::execute(tasks, plain);
    CHECK(!failed.has_value() && failed.error().find("signal 11") != std::string::npos);
    CHECK(noChildren());

    // A task that never finishes is ended by the worker's alarm and retried.
    Config hang = recoverConfig(2, rf::Fault::Hang, 1);
    hang.timeout = 1s;
    auto run = rf::execute(tasks, hang);
    CHECK(run.has_value() && rf::checksum(run->results) == sum);
    CHECK(run->recovery->timeouts == 1 && run->recovery->crashes == 0);
    CHECK(run->recovery->recovered == 1 && run->recovery->completed == tasks.size());
    CHECK(noChildren());

    // Failing twice needs two retries. Failing always ends the run once the limit is used up.
    run = rf::execute(tasks, recoverConfig(2, rf::Fault::Crash, 2));
    CHECK(run.has_value() && rf::checksum(run->results) == sum);
    CHECK(run->recovery->failures() == 2 && run->recovery->retried == 2 &&
          run->recovery->recovered == 1);
    for (unsigned retries : {0U, 1U, 2U}) {
        Config limited = recoverConfig(2, rf::Fault::Crash, 100);
        limited.retries = retries;
        auto over = rf::execute(tasks, limited);
        CHECK(!over.has_value());
        CHECK(over.error().find("retry limit " + std::to_string(retries)) != std::string::npos);
        CHECK(over.error().find("task 3 failed " + std::to_string(retries + 1)) !=
              std::string::npos);
        CHECK(noChildren() && entries("/proc/self/fd") == fds);
    }

    // A worker that dies while idle has no task to retry; the other one finishes the run. Needs two
    // workers, so a single available CPU skips it.
    if (rf::availableCpus() >= 2) {
        constexpr std::size_t count = 2;
        void* mem = ::mmap(nullptr, count * sizeof(pid_t), PROT_READ | PROT_WRITE,
                           MAP_SHARED | MAP_ANONYMOUS, -1, 0);
        CHECK(mem != MAP_FAILED);
        ranBy = static_cast<pid_t*>(mem);
        Config idle = makeConfig(Model::Adaptive, 2);
        idle.recover = true;
        idle.hook = killIdleHook;
        auto light = makeTasks(Kind::Light, count, 1);
        run = rf::execute(light, idle);
        auto lightExpected = rf::execute(light, makeConfig(Model::Sequential));
        CHECK(run.has_value() && run->results == lightExpected->results);
        CHECK(run->recovery->failures() == 1 && run->recovery->retried == 0);
        CHECK(noChildren());
        ::munmap(mem, count * sizeof(pid_t));
    }

    // A failed reset keeps the finished result and removes only the worker; with recovery the
    // replacement starts at once and nothing is retried.
    auto states = makeTasks(Kind::State, 12, 64);
    states[3].seed = rf::resetFaultSeed;
    auto stateRef = rf::execute(states, makeConfig(Model::Fork));
    Config reset = makeConfig(Model::Adaptive, 1);
    reset.recover = true;
    run = rf::execute(states, reset);
    CHECK(run.has_value() && run->results == stateRef->results);
    CHECK(run->recovery->resets == 1 && run->recovery->retried == 0);
    CHECK(run->recovery->replacements == 1 && run->children == 2);
    CHECK(run->reset->failures == 1 && run->recovery->completed == states.size());
    CHECK(noChildren() && entries("/proc/self/fd") == fds);

    // Invalid combinations are rejected before any process exists.
    Config shm = makeConfig(Model::Shm);
    shm.recover = true;
    CHECK(!rf::execute(tasks, shm));
    Config fork = makeConfig(Model::Fork);
    fork.fault = {rf::Fault::Crash, 3, 1};
    CHECK(!rf::execute(tasks, fork));
    CHECK(noChildren());

    // Fault injection is off by default: a plain adaptive run reports no failure at all.
    run = rf::execute(tasks, makeConfig(Model::Adaptive, 4));
    CHECK(run.has_value() && run->recovery && run->recovery->failures() == 0 &&
          run->recovery->trace.empty());

    // The same through the command line, including the CSV columns.
    const std::vector<std::string> base = {"--model", "adaptive", "--tasks", "16", "--reps", "1"};
    auto withBase = [&](std::vector<std::string> more) {
        more.insert(more.begin(), base.begin(), base.end());
        return bench(more);
    };
    CHECK(withBase({"--recover", "--fault", "crash:3", "--trace"}) == 0);
    CHECK(withBase({"--recover", "--fault", "crash:3", "--csv"}) == 0);
    CHECK(withBase({"--recover", "--fault", "crash:3:always", "--retries", "1"}) == 1);
    for (const auto& args : std::vector<std::vector<std::string>>{
             {"--retries", "1"}, {"--recover", "--retries", "11"}, {"--fault", "crash:99"},
             {"--fault", "crash"}, {"--fault", "kill:1"}, {"--fault", "crash:1:0"}})
        CHECK(withBase(args) == 2);
    CHECK(bench({"--recover"}) == 2);
    CHECK(bench({"--model", "shm", "--recover"}) == 2);
}

// All adaptive features in one run: scaling with a pause in the arrivals, memory tasks whose size
// drops (arena reuse and reclamation), state reset after each task and a crash that is recovered.
void testIntegration() {
    namespace rf = reactor;
    auto fds = entries("/proc/self/fd");
    std::vector<rf::Task> tasks;
    for (std::uint64_t id = 0; id < 60; ++id)
        tasks.push_back({Kind::Memory, id, 7, id < 20 ? std::uint64_t{4096} : 64});
    auto expected = rf::execute(tasks, makeConfig(Model::Fork));
    CHECK(expected.has_value());

    Config config = recoverConfig(4, rf::Fault::Crash, 1);   // task 3 crashes its worker once
    config.arrivals.assign(20, 0ms);
    config.arrivals.insert(config.arrivals.end(), 40, 400ms);   // quiet gap: workers retire
    config.reclaimIdle = 40ms;
    auto run = rf::execute(tasks, config);
    CHECK(run.has_value() && run->results == expected->results);
    CHECK(run->recovery && run->scaling && run->reset);
    const auto& r = *run->recovery;
    CHECK(r.completed == tasks.size() && r.failures() == 1 && r.crashes == 1);
    CHECK(r.retried == 1 && r.recovered == 1 && r.replacements == 1);
    CHECK(run->reset->resets == tasks.size() && run->reset->failures == 0);   // once per task
    CHECK(run->reset->arena.allocs >= tasks.size() && run->reset->arena.failures == 0);
    CHECK(run->reset->arena.reclaims >= 1 && run->reset->arena.advised > 0);
    CHECK(run->scaling->peak <= 4);
    if (rf::availableCpus() >= 2)   // one worker is never retired
        CHECK(run->scaling->retired >= 1);
    CHECK(run->children >= run->scaling->peak && run->children <= run->scaling->peak + 8);
    CHECK(noChildren() && entries("/proc/self/fd") == fds);
}

void testArgs() {
    const std::vector<std::vector<std::string>> invalid = {
        {"--model", "vfork"},      {"--workload", "disk"},   {"--tasks", "0"},
        {"--tasks", "100001"},     {"--tasks", "-1"},        {"--tasks", "10x"},
        {"--tasks"},               {"--workers", "0"},       {"--workers", "257"},
        {"--size", "0"},           {"--reps", "0"},          {"--timeout", "0"},
        {"--unknown", "1"},        {"--sample-ms", "5"},   {"--memory", "--sample-ms", "0"},
        {"--size", "99999999999999999999"},
        {"--max-workers", "0"},    {"--memory-budget", "0"}, {"--stages", "4"},
        {"--model", "shm", "--max-workers", "2"},
        {"--model", "adaptive", "--workers", "2"},
        {"--model", "fork", "--stages", "4@0"},
        {"--model", "shm", "--stages", "4@10,4@5"},
        {"--model", "shm", "--tasks", "4", "--stages", "4@0"},
        {"--workload", "memory", "--size", "2000000"},
        {"--model", "adaptive", "--reclaim", "lazy"}, {"--reclaim", "retain"},
        {"--model", "shm", "--reclaim", "retain"}, {"--model", "adaptive", "--reclaim-idle", "0"},
        {"--model", "adaptive", "--sizes", "4"}, {"--sizes", "2@64"},
        {"--workload", "memory", "--sizes", "2@64", "--tasks", "2"},
        {"--workload", "memory", "--sizes", "2@64", "--size", "8"},
        {"--workload", "memory", "--sizes", "2@64", "--model", "shm", "--stages", "3@0"},
        {"--workload", "compute", "--tasks", "100000", "--size", "1000000000"},
        {"--workload", "memory", "--size", "1048576", "--workers", "256", "--tasks", "1"}};
    for (const auto& args : invalid) {
        int status = bench(args);
        if (status != 2)
            std::fprintf(stderr, "accepted: %s %s\n", args.front().c_str(), args.back().c_str());
        CHECK(status == 2);
    }
    CHECK(bench({"--help"}) == 0);
    CHECK(bench({"--tasks", "4", "--reps", "1", "--csv"}) == 0);
    CHECK(bench({"--model", "pool", "--tasks", "4", "--reps", "1"}) == 0);
    CHECK(bench({"--model", "shm", "--workload", "data", "--tasks", "4", "--reps", "1"}) == 0);
    CHECK(bench({"--workload", "data", "--size", "4096", "--tasks", "4", "--reps", "1"}) == 0);
    CHECK(bench({"--workload", "data", "--size", "65537"}) == 2);
    CHECK(bench({"--model", "adaptive", "--stages", "2@0,8@30", "--reps", "1", "--trace"}) == 0);
    CHECK(bench({"--model", "adaptive", "--max-workers", "2", "--memory-budget", "8", "--reps",
                 "1", "--csv"}) == 0);
    CHECK(bench({"--tasks", "4", "--reps", "1", "--latency", "--memory", "--csv"}) == 0);
    CHECK(bench({"--model", "adaptive", "--workload", "memory", "--sizes", "3@512,5@64", "--reps",
                 "1", "--reclaim", "immediate", "--max-workers", "1", "--csv"}) == 0);
    CHECK(bench({"--model", "adaptive", "--workload", "memory", "--sizes", "2@512,6@64", "--stages",
                 "8@0", "--reps", "1", "--reclaim", "adaptive", "--reclaim-idle", "10", "--trace",
                 "--max-workers", "1"}) == 0);
}

}

int main(int argc, char** argv) {
    std::string_view group = argc == 2 ? argv[1] : "";
    if (group == "workload")
        testWorkload();
    else if (group == "models")
        testModels();
    else if (group == "limit")
        testLimit();
    else if (group == "failures")
        testFailures();
    else if (group == "pool")
        testPool();
    else if (group == "ipc")
        testIpc();
    else if (group == "adaptive")
        testAdaptive();
    else if (group == "arena")
        testArena();
    else if (group == "reclaim") {
        testReclaimArena();
        testReclaimPolicy();
        testReclaimRun();
    } else if (group == "recovery")
        testRecovery();
    else if (group == "integration")
        testIntegration();
    else if (group == "reset")
        testReset();
    else if (group == "recycle")
        testRecycle();
    else if (group == "repeat")
        testRepeat();
    else if (group == "args")
        testArgs();
    else if (group == "latency")
        testLatency();
    else if (group == "memory")
        testMemory();
    else
        return 2;
    return 0;
}
