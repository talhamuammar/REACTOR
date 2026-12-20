// Persistent process pool: forked workers, each running many tasks in turn. The Pool model moves
// task data through a socket per worker. The Shm model writes it into a shared memory slot per
// worker and only sends eventfd notifications through the kernel. The Adaptive model is the Shm
// pool with a number of workers that follows demand, CPU availability and memory.
#include "process_util.hpp"
#include "reactor/executor.hpp"
#include "reactor/reclaim.hpp"
#include "reactor/resources.hpp"
#include "reactor/telemetry.hpp"
#include "reactor/task_context.hpp"
#include "reactor/util.hpp"
#include "shared_region.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdio>
#include <deque>
#include <format>
#include <optional>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <utility>

namespace reactor {
namespace {

// sock carries Task messages, payloads and results in the Pool model. In the Shm model nothing is
// sent on it: its end of file is how each side learns that the other has gone or wants to stop.
struct Worker {
    pid_t pid = -1;
    Fd sock;
    Fd ready, done;                    // Shm only: eventfds for "task written", "result written"
    std::optional<std::size_t> task;   // index of the task it is running; empty while idle
};

// One entry per slot; an entry with no pid is free. Kills and reaps any worker still alive, so an
// abandoned run leaves no process behind.
struct Workers {
    std::vector<Worker> list;

    Workers() = default;
    Workers(const Workers&) = delete;
    Workers& operator=(const Workers&) = delete;
    ~Workers() {
        for (auto& worker : list)
            if (worker.pid > 0) {
                int status;
                ::kill(worker.pid, SIGKILL);
                waitRetry(worker.pid, status);
            }
    }
};

// send() may be interrupted or partial, which is normal for a payload larger than the socket
// buffer. MSG_NOSIGNAL turns a dead peer into EPIPE instead of a SIGPIPE that would kill us.
bool sendFull(int fd, const void* data, std::size_t len) {
    auto* p = static_cast<const char*>(data);
    while (len > 0) {
        ssize_t n = ::send(fd, p, len, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return false;
        p += n;
        len -= static_cast<std::size_t>(n);
    }
    return true;
}

// An eventfd write adds to its counter and wakes a poller; a read returns and clears it.
bool notify(int fd) {
    std::uint64_t one = 1;
    return writeFull(fd, &one, sizeof(one));
}

bool consume(int fd) {
    std::uint64_t count = 0;
    return readFull(fd, &count, sizeof(count)) == sizeof(count);
}

// Socket worker: block until a task arrives, receive its payload, run it, send the result. End
// of file means the coordinator has shut the socket down (or died). The alarm runs only while a
// task does, so an idle worker can wait indefinitely. Task is sent as raw bytes: both ends are the
// same program. The coordinator sends to an idle worker only, which is reading, so a payload larger
// than the socket buffer drains as it is sent and neither side can block the other.
[[noreturn]] void serveSocket(const Config& config, int fd) {
    resetAlarm();
    auto seconds = static_cast<unsigned>(config.timeout.count());
    try {
        std::vector<std::uint64_t> input;   // reused between tasks
        for (;;) {
            Task task;
            ssize_t n = readFull(fd, &task, sizeof(task));
            if (n == 0)
                ::_exit(0);
            if (n != sizeof(task))
                ::_exit(1);
            ::alarm(seconds);
            std::size_t bytes = payloadBytes(task);
            input.resize(bytes / sizeof(std::uint64_t));
            if (bytes > 0 && readFull(fd, input.data(), bytes) != static_cast<ssize_t>(bytes))
                ::_exit(1);
            if (telemetry::enabled())
                telemetry::event("task_start", "\"pid\":%d,\"task\":%lu", ::getpid(), task.id);
            if (config.hook)
                config.hook(task.id);
            std::uint64_t result = task.kind == Kind::Data ? processInput(input) : runTask(task);
            if (!sendFull(fd, &result, sizeof(result)))
                ::_exit(1);
            ::alarm(0);
        }
    } catch (...) {
        ::_exit(1);
    }
}

// Fault injection, run in the worker just before its task. It really fails this process, so the
// coordinator is tested against what a crash or a hang does, not against a flag.
void inject(const FaultPlan& fault, const Task& task, std::uint32_t attempt) {
    if (fault.mode == Fault::None || task.id != fault.task || attempt >= fault.times)
        return;
    telemetry::event("fault", "\"pid\":%d,\"task\":%lu,\"mode\":\"%s\",\"attempt\":%u",
                     ::getpid(), task.id, fault.mode == Fault::Hang ? "hang" : "crash", attempt);
    if (fault.mode == Fault::Hang)
        for (;;)
            ::pause();   // the alarm armed for this task ends it
    rlimit none{0, 0};
    ::setrlimit(RLIMIT_CORE, &none);   // a demonstration crash should not leave a core file
    ::signal(SIGSEGV, SIG_DFL);
    ::raise(SIGSEGV);
    ::_exit(1);
}

// Shared memory worker: sleep until the slot has a task or the coordinator hangs up, run the task
// on the input where it lies, and write the result back into the slot. An adaptive worker also
// resets its task state before it publishes the result, so the coordinator never sees a task
// complete while its worker is still dirty. Its permanent descriptors (the eventfds, the
// lifeline, the inherited region mapping, the saved working directory) are not task state.
[[noreturn]] void serveShm(const Config& config, const SharedRegion& region, std::size_t index,
                           const Worker& self, int lifeline, std::uint64_t budget) {
    resetAlarm();
    auto seconds = static_cast<unsigned>(config.timeout.count());
    Slot& slot = region.slot(index);
    pollfd events[] = {{self.ready.get(), POLLIN, 0}, {lifeline, POLLIN, 0}};
    bool resets = config.model == Model::Adaptive;
    TaskContext ctx;   // the baseline is taken after resetAlarm(), so SIGALRM stays unblocked
    if (resets && !ctx.capture())
        ::_exit(1);
    Reclaimer reclaimer(resets ? config.reclaim : Reclaim::Retain, budget);
    // Reclaims according to the decision, in this process, which owns the mapping; the arena is
    // idle here (after a reset, or between tasks). A failure only leaves the pages resident.
    auto reclaim = [&](const Decision& d) {
        if (!d.reclaim)
            return;
        // Resident size before the call, so a reader can tell bytes requested from bytes freed.
        std::uint64_t before = telemetry::enabled() ? telemetry::rssKib() : 0;
        auto advised = ctx.arena.reclaim(d.keep);
        reclaimer.applied(d, advised.value_or(0), !advised);
        const ArenaStats& a = ctx.arena.stats();
        slot.reclaims.store(a.reclaims, std::memory_order_relaxed);
        slot.advised.store(a.advised, std::memory_order_relaxed);
        slot.failures.store(a.failures, std::memory_order_relaxed);
        slot.touched.store(a.touched, std::memory_order_relaxed);
        if (telemetry::enabled())
            telemetry::event("reclaim", "\"pid\":%d,\"reason\":\"%s\",\"idle\":%d,"
                             "\"keep_kib\":%lu,\"advised_kib\":%lu,\"ok\":%d,\"rss_before_kib\":%lu,"
                             "\"rss_kib\":%lu,\"touched_kib\":%lu", ::getpid(), d.reason, d.idle,
                             d.keep >> 10, advised.value_or(0) >> 10, advised.has_value(), before,
                             telemetry::rssKib(), a.touched >> 10);
        if (config.reclaimTrace)
            std::fprintf(stderr, "reclaim pid %d: %-15s keep %6lu KiB, advised %6lu KiB%s\n",
                         ::getpid(), d.reason, d.keep >> 10, advised.value_or(0) >> 10,
                         advised ? "" : " FAILED");
    };
    try {
        for (;;) {
            // While there are warm pages worth reclaiming, wake up after the idle time. Without
            // the adaptive policy the worker sleeps until a task or shutdown, as before.
            int idle = reclaimer.wantsIdle(ctx.arena.stats())
                           ? static_cast<int>(config.reclaimIdle.count()) : -1;
            int ready = ::poll(events, 2, idle);
            if (ready < 0) {
                if (errno == EINTR)
                    continue;
                ::_exit(1);
            }
            if (ready == 0) {
                reclaim(reclaimer.onIdle(ctx.arena.stats()));
                continue;
            }
            if (events[0].revents == 0)
                ::_exit(0);   // only the lifeline is ready: shutdown
            if (!consume(self.ready.get()) ||
                slot.state.load(std::memory_order_acquire) != Slot::Ready)
                ::_exit(1);
            ::alarm(seconds);
            Task task = slot.task;
            bool watched = telemetry::enabled();
            if (watched)
                telemetry::event("task_start", "\"pid\":%d,\"task\":%lu,\"attempt\":%u,"
                                 "\"rss_kib\":%lu", ::getpid(), task.id, slot.attempt,
                                 telemetry::rssKib());
            if (config.hook)
                config.hook(task.id);
            inject(config.fault, task, slot.attempt);
            slot.result = task.kind == Kind::Data
                              ? processInput(region.payload(index, payloadBytes(task)))
                              : runTask(task, resets ? &ctx : nullptr);
            auto state = Slot::Done;
            // State tasks change the process on purpose: record it before and after the reset.
            std::optional<telemetry::State> before;
            if (watched && task.kind == Kind::State)
                before = telemetry::probeState();
            if (resets) {
                auto cleaned = ctx.reset();
                if (before) {
                    auto after = telemetry::probeState();
                    telemetry::event("state", "\"pid\":%d,\"task\":%lu,\"mode\":\"reset\",\"ok\":%d,"
                                     "\"before\":{\"umask\":%u,\"cwd\":\"%s\",\"sig\":%d,\"fds\":%u},"
                                     "\"after\":{\"umask\":%u,\"cwd\":\"%s\",\"sig\":%d,\"fds\":%u}",
                                     ::getpid(), task.id, cleaned.has_value(), before->umask,
                                     before->cwd, before->sigBlocked, before->fds, after.umask,
                                     after.cwd, after.sigBlocked, after.fds);
                }
                if (cleaned)
                    reclaim(reclaimer.afterTask(ctx.arena.stats(), availableMemory));
                slot.stats = ctx.stats();
                slot.touched.store(slot.stats.arena.touched, std::memory_order_relaxed);
                if (watched)
                    telemetry::event("task_end", "\"pid\":%d,\"task\":%lu,\"reset\":\"%s\","
                                     "\"touched_kib\":%lu,\"capacity_kib\":%lu,\"advised_kib\":%lu,"
                                     "\"reclaims\":%lu,\"rss_kib\":%lu", ::getpid(), task.id,
                                     cleaned ? "ok" : "failed", slot.stats.arena.touched >> 10,
                                     slot.stats.arena.capacity >> 10, slot.stats.arena.advised >> 10,
                                     slot.stats.arena.reclaims, telemetry::rssKib());
                if (!cleaned) {
                    std::snprintf(slot.reason, sizeof(slot.reason), "%s", cleaned.error().c_str());
                    state = Slot::ResetFailed;
                }
            }
            if (before && !resets) {
                telemetry::event("state", "\"pid\":%d,\"task\":%lu,\"mode\":\"none\",\"ok\":1,"
                                 "\"before\":{\"umask\":%u,\"cwd\":\"%s\",\"sig\":%d,\"fds\":%u},"
                                 "\"after\":{\"umask\":%u,\"cwd\":\"%s\",\"sig\":%d,\"fds\":%u}",
                                 ::getpid(), task.id, before->umask, before->cwd, before->sigBlocked,
                                 before->fds, before->umask, before->cwd, before->sigBlocked,
                                 before->fds);
            }
            slot.state.store(state, std::memory_order_release);
            if (!notify(self.done.get()))
                ::_exit(1);
            if (state == Slot::ResetFailed)
                ::_exit(1);   // takes no further task
            ::alarm(0);
        }
    } catch (...) {
        ::_exit(1);
    }
}

// Starts a worker in the free slot `index`. region is null for the Pool model.
std::expected<void, std::string> spawn(const Config& config, Workers& workers,
                                       const SharedRegion* region, std::size_t index,
                                       std::uint64_t budget) {
    int ends[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, ends) != 0)
        return std::unexpected(sysError("socketpair"));
    Worker worker;
    worker.sock = Fd(ends[0]);
    Fd theirs(ends[1]);   // closed in the parent on return, so a dead worker reads as EOF

    if (region) {
        // The slot may have served a retired worker. Its eventfds are new, so none of the old
        // counts remain.
        region->slot(index).state.store(Slot::Idle, std::memory_order_relaxed);
        region->slot(index).stats = {};
        region->slot(index).reclaims = region->slot(index).advised = 0;
        region->slot(index).failures = region->slot(index).touched = 0;
        worker.ready = Fd(::eventfd(0, EFD_CLOEXEC));
        worker.done = Fd(::eventfd(0, EFD_CLOEXEC));
        if (worker.ready.get() < 0 || worker.done.get() < 0)
            return std::unexpected(sysError("eventfd"));
    } else {
        // Bounds a payload send to a worker that is alive but has stopped reading.
        timeval limit{static_cast<time_t>(config.timeout.count()), 0};
        if (::setsockopt(worker.sock.get(), SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)) != 0)
            return std::unexpected(sysError("setsockopt"));
    }

    pid_t pid = ::fork();
    if (pid < 0)
        return std::unexpected(sysError("fork"));
    if (pid == 0) {
        // Drop the inherited coordinator ends, including those of earlier workers.
        worker.sock.reset();
        for (auto& other : workers.list) {
            other.sock.reset();
            other.ready.reset();
            other.done.reset();
        }
        if (region)
            serveShm(config, *region, index, worker, theirs.get(), budget);
        serveSocket(config, theirs.get());
    }
    worker.pid = pid;
    workers.list[index] = std::move(worker);
    return {};
}

// A worker failed or closed its socket early: make sure it is gone and report why. The slot may
// be reused only once this has reaped the process. `status` receives the wait status.
std::string lost(Worker& worker, int* status = nullptr) {
    int raw = 0;
    ::kill(worker.pid, SIGKILL);   // no effect on the exit status of one already dying
    if (waitRetry(worker.pid, raw) < 0)
        return sysError("waitpid");
    worker.pid = -1;
    if (status)
        *status = raw;
    return deathReason("worker", raw);
}

// Ends an idle worker's loop by end of file, reaps it and frees its slot.
std::expected<void, std::string> stop(Worker& worker) {
    ::shutdown(worker.sock.get(), SHUT_WR);
    int status = 0;
    if (waitRetry(worker.pid, status) < 0)
        return std::unexpected(sysError("waitpid"));
    worker = Worker{};   // closes the socket and eventfds
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
        return std::unexpected(deathReason("worker", status));
    return {};
}

// How often the adaptive policy runs, and how many runs in a row must want more workers before
// any are added, so that a momentary burst does not create processes.
constexpr std::chrono::milliseconds tick{20};
constexpr int sustained = 2;

}

std::expected<Run, std::string> executePool(std::span<const Task> tasks, const Config& config) {
    using Clock = std::chrono::steady_clock;
    if (config.timeout.count() <= 0)
        return std::unexpected("timeout must be positive");
    if (!config.arrivals.empty() && (config.arrivals.size() != tasks.size() ||
                                     !std::ranges::is_sorted(config.arrivals)))
        return std::unexpected("arrivals must be one non-decreasing time per task");

    if (config.recover &&
        !std::ranges::all_of(tasks, [](const Task& t) { return repeatable(t.kind); }))
        return std::unexpected("recovery needs tasks that are safe to repeat");

    auto submitted = Clock::now();
    Run run;
    run.results.resize(tasks.size());
    if (config.latency)
        run.latency.resize(tasks.size());

    // Also rejects oversized payloads before any process exists.
    std::size_t capacity = 0;
    for (const auto& task : tasks)
        capacity = std::max(capacity, payloadBytes(task));

    // Pending tasks are those from `next` up to `released`, the number that have arrived.
    std::size_t next = 0, done = 0, released = 0;
    auto arrivalOf = [&](std::size_t t) {
        return config.arrivals.empty() ? std::chrono::milliseconds{0} : config.arrivals[t];
    };
    auto release = [&] {
        auto elapsed = Clock::now() - submitted;
        std::size_t before = released;
        while (released < tasks.size() && arrivalOf(released) <= elapsed)
            ++released;
        if (released != before)
            telemetry::event("arrival", "\"released\":%zu,\"total\":%zu,\"done\":%zu", released,
                             tasks.size(), done);
    };
    release();

    // Slots are the most workers that can ever run; the fixed models start all of them.
    bool adaptive = config.model == Model::Adaptive;
    unsigned slots = config.workers, initial = config.workers;
    Scaling scaling;
    if (adaptive) {
        auto available = availableMemory();
        if (!available)
            return std::unexpected("cannot read MemAvailable from /proc/meminfo");
        scaling.cpus = availableCpus();
        scaling.availableBytes = *available;
        scaling.workerBytes = workerEstimate(tasks);
        scaling.budgetBytes = *available > memoryReserve ? *available - memoryReserve : 0;
        if (config.memoryBudget > 0)
            scaling.budgetBytes = std::min(scaling.budgetBytes, config.memoryBudget);
        std::uint64_t fit = scaling.budgetBytes / scaling.workerBytes;
        initial = selectWorkers(scaling.cpus, config.workers, fit, released);
        if (initial == 0)
            return std::unexpected("memory budget of " + std::to_string(scaling.budgetBytes >> 10) +
                                   " KiB is below the estimate of " +
                                   std::to_string(scaling.workerBytes >> 10) +
                                   " KiB for one worker");
        // Affinity can widen during a run, but the pool stays within what it started with.
        slots = selectWorkers(scaling.cpus, config.workers, fit, config.workers);
        scaling.initial = scaling.peak = initial;
    }

    // Advisory share of the memory budget for the arena of one worker; 0 means none.
    std::uint64_t workerBudget = adaptive ? scaling.budgetBytes / slots : 0;
    SharedRegion shared;
    const SharedRegion* region = nullptr;
    if (config.model == Model::Shm || adaptive) {
        if (auto made = shared.create(slots, capacity); !made)
            return std::unexpected(made.error());
        region = &shared;
    }

    Workers workers;
    workers.list.resize(slots);
    // Two entries per slot: its result notification and its lifeline. In the Pool model the
    // socket is the first and the second is unused (poll ignores negative descriptors).
    std::vector<pollfd> ready(2 * slots, {-1, POLLIN, 0});
    unsigned active = 0;
    auto start = [&](std::size_t i, const char* why) -> std::expected<void, std::string> {
        if (auto started = spawn(config, workers, region, i, workerBudget); !started)
            return started;
        const Worker& worker = workers.list[i];
        telemetry::event("worker_start", "\"pid\":%d,\"slot\":%zu,\"why\":\"%s\","
                         "\"children\":%zu", worker.pid, i, why, run.children + 1);
        ready[2 * i].fd = region ? worker.done.get() : worker.sock.get();
        ready[2 * i + 1].fd = region ? worker.sock.get() : -1;
        ++active;
        ++run.children;
        return {};
    };
    for (unsigned i = 0; i < initial; ++i)
        if (auto started = start(i, "initial"); !started)
            return std::unexpected(started.error());

    std::vector<std::uint64_t> input;   // Pool only: payload being sent
    // Records a change of the worker count, and keeps the time-weighted total behind the mean.
    double workerMs = 0, changedAt = 0;
    auto sinceStart = [&] {
        return std::chrono::duration<double, std::milli>(Clock::now() - submitted).count();
    };
    auto record = [&](unsigned from, const char* reason) {
        double now = sinceStart();
        workerMs += from * (now - changedAt);
        changedAt = now;
        scaling.peak = std::max(scaling.peak, active);
        scaling.adjustments.push_back({now, from, active, released - done, reason});
        telemetry::event("scale", "\"from\":%u,\"to\":%u,\"reason\":\"%s\",\"demand\":%zu,"
                         "\"released\":%zu,\"done\":%zu", from, active, reason, released - done,
                         released, done);
    };
    // Adds a worker's reset figures to the run's total; the worker is idle or finished.
    ResetStats resetTotal;
    auto absorb = [&](std::size_t i) {
        if (!adaptive)
            return;
        const Slot& slot = region->slot(i);
        ResetStats stats = slot.stats;
        stats.arena.reclaims = slot.reclaims.load(std::memory_order_relaxed);
        stats.arena.advised = slot.advised.load(std::memory_order_relaxed);
        stats.arena.failures = slot.failures.load(std::memory_order_relaxed);
        stats.arena.touched = slot.touched.load(std::memory_order_relaxed);
        resetTotal.add(stats);
    };
    // Frees slot i of a worker that is already reaped. Its eventfds go with it, so no stale
    // notification can reach the next worker, and the slot is marked idle for that worker.
    auto vacate = [&](std::size_t i) {
        absorb(i);
        workers.list[i] = Worker{};
        ready[2 * i].fd = ready[2 * i + 1].fd = -1;
        region->slot(i).state.store(Slot::Idle, std::memory_order_relaxed);
        region->release(i);
        --active;
    };
    // Retires the idle worker in slot i and gives back the pages of its input buffer.
    auto retire = [&](std::size_t i) -> std::expected<void, std::string> {
        absorb(i);
        pid_t pid = workers.list[i].pid;
        if (auto stopped = stop(workers.list[i]); !stopped)
            return stopped;
        telemetry::event("worker_exit", "\"pid\":%d,\"slot\":%zu,\"why\":\"retired\"", pid, i);
        ready[2 * i].fd = ready[2 * i + 1].fd = -1;
        if (region)
            region->release(i);
        --active;
        ++scaling.retired;
        return {};
    };

    unsigned limit = slots;                  // CPU and memory limit at the last policy run
    const char* limitReason = "cpu limit";   // what set it

    // Failure recovery (Config::recover). attempts counts the failed runs of each task, `retry`
    // holds tasks waiting for another, and the streak counts failures since a task last completed,
    // so workers that die at once cannot be replaced forever.
    Recovery rec;
    std::vector<unsigned> attempts(tasks.size());
    std::vector<Clock::time_point> failedAt(config.recover ? tasks.size() : 0);
    std::deque<std::size_t> retry;
    std::size_t streak = 0;
    double recoveryMs = 0;
    auto note = [&](const std::string& text) {
        if (config.recover)
            rec.trace.push_back(std::format("{:8.1f} ms  {}", sinceStart(), text));
    };
    auto pending = [&] { return !retry.empty() || next < released; };

    // Gives the idle worker in slot i the next pending task, if there is one; a task put back by
    // a failure goes first.
    auto assign = [&](std::size_t i) {
        if (!pending())
            return true;
        Worker& worker = workers.list[i];
        std::size_t t = next;
        if (retry.empty()) {
            ++next;
        } else {
            t = retry.front();
            retry.pop_front();
        }
        const Task& task = tasks[t];
        worker.task = t;
        std::size_t bytes = payloadBytes(task);
        // The byte totals include this task, so a reader never has to add up lost events.
        if (telemetry::enabled())
            telemetry::event("task_assign", "\"pid\":%d,\"slot\":%zu,\"task\":%lu,\"attempt\":%u,"
                             "\"bytes\":%zu,\"route\":\"%s\",\"sock\":%lu,\"shm\":%lu",
                             worker.pid, i, task.id, attempts[t], bytes, region ? "shm" : "socket",
                             run.socketBytes + (region ? 0 : bytes),
                             run.sharedBytes + (region ? bytes : 0));
        if (region) {
            // The input is generated straight into the slot; only the notification is sent.
            Slot& slot = region->slot(i);
            slot.task = task;
            slot.attempt = attempts[t];
            if (bytes > 0)
                fillInput(task, region->payload(i, bytes));
            run.sharedBytes += bytes;
            slot.state.store(Slot::Ready, std::memory_order_release);
            return notify(worker.ready.get());
        }
        input.resize(bytes / sizeof(std::uint64_t));
        if (bytes > 0)
            fillInput(task, input);
        run.socketBytes += bytes;
        return sendFull(worker.sock.get(), &task, sizeof(task)) &&
               (bytes == 0 || sendFull(worker.sock.get(), input.data(), bytes));
    };

    // Starts a replacement in the freed slot i at once if there is more work than workers and the
    // limits allow; otherwise the policy decides later.
    auto replace = [&](std::size_t i) -> std::expected<void, std::string> {
        if (active >= limit || released - done <= active)
            return {};
        unsigned before = active;
        if (auto started = start(i, "replacement"); !started)
            return started;
        ++rec.replacements;
        record(before, "replacement");
        note(std::format("replacement pid {} started in slot {}", workers.list[i].pid, i));
        return {};
    };

    // The worker in slot i died, or is alive but cannot be trusted (Ipc: its notification or slot
    // is wrong, or it did not take its task). It is killed and reaped first. Without recovery that
    // ends the run. With it, the slot is freed, the unfinished task goes back in the queue unless
    // it has used up its retries, and a replacement starts if demand and limits allow. Only the
    // task in flight is affected; the other workers carry on.
    enum class Cause { Died, Ipc };
    auto fail = [&](std::size_t i, Cause cause) -> std::expected<void, std::string> {
        Worker& worker = workers.list[i];
        pid_t pid = worker.pid;
        std::optional<std::size_t> task = worker.task;
        int status = 0;
        std::string why = lost(worker, &status);
        if (!config.recover || worker.pid > 0)
            return std::unexpected(why);

        bool alarm = WIFSIGNALED(status) && WTERMSIG(status) == SIGALRM;
        bool ours = cause == Cause::Ipc && WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
        ++(alarm ? rec.timeouts : ours ? rec.ipc : rec.crashes);
        telemetry::event("failure", "\"pid\":%d,\"slot\":%zu,\"task\":%ld,\"kind\":\"%s\","
                         "\"why\":\"%s\"", pid, i, task ? static_cast<long>(tasks[*task].id) : -1L,
                         alarm ? "timeout" : ours ? "ipc" : "crash", telemetry::quote(why).c_str());
        telemetry::event("worker_exit", "\"pid\":%d,\"slot\":%zu,\"why\":\"failed\"", pid, i);
        unsigned from = active;
        vacate(i);
        record(from, "worker failure");
        note(std::format("pid {} (slot {}): {}{}", pid, i, why,
                         task ? std::format(", running task {}", tasks[*task].id) : ", idle"));
        if (task) {
            if (++attempts[*task] > config.retries) {
                telemetry::event("retry_exhausted", "\"task\":%lu,\"attempts\":%u,\"limit\":%u",
                                 tasks[*task].id, attempts[*task], config.retries);
                return std::unexpected(std::format(
                    "task {} failed {} times (retry limit {}): {}", tasks[*task].id,
                    attempts[*task], config.retries, why));
            }
            retry.push_back(*task);
            failedAt[*task] = Clock::now();
            ++rec.retried;
            telemetry::event("retry", "\"task\":%lu,\"attempt\":%u,\"limit\":%u", tasks[*task].id,
                             attempts[*task], config.retries);
            note(std::format("task {} requeued, retry {} of {}", tasks[*task].id, attempts[*task],
                             config.retries));
        }
        if (++streak > slots * (config.retries + 1UL))
            return std::unexpected("workers keep failing: " + why);
        return replace(i);
    };

    // Takes the result that the worker in slot i published. It is counted once: the task leaves
    // the worker here, and only a failure before this point can put it back. A worker that could
    // not reset keeps its result but is removed.
    auto accept = [&](std::size_t i, std::uint64_t result,
                      bool resetFailed) -> std::expected<void, std::string> {
        Worker& worker = workers.list[i];
        std::size_t task = *worker.task;
        run.results[task] = result;
        if (config.latency)
            run.latency[task] = Clock::now() - submitted - arrivalOf(task);
        worker.task.reset();
        ++done;
        streak = 0;
        telemetry::event("task_done", "\"pid\":%d,\"slot\":%zu,\"task\":%lu,\"result\":\"%016lx\","
                         "\"done\":%zu,\"reset_failed\":%d", worker.pid, i, tasks[task].id, result,
                         done, resetFailed);
        if (attempts[task] > 0) {
            double ms = std::chrono::duration<double, std::milli>(Clock::now() - failedAt[task])
                            .count();
            ++rec.recovered;
            telemetry::event("recovered", "\"task\":%lu,\"pid\":%d,\"attempt\":%u,\"ms\":%.3f",
                             tasks[task].id, worker.pid, attempts[task], ms);
            recoveryMs += ms;
            rec.maxMs = std::max(rec.maxMs, ms);
            note(std::format("task {} completed by pid {} after retry {}, {:.1f} ms after the "
                             "failure", tasks[task].id, worker.pid, attempts[task], ms));
        }
        if (resetFailed) {
            // The task is complete, but its worker is not fit for another: remove it. The policy
            // starts a replacement if the demand is still there, at once when recovering.
            run.resetError = region->slot(i).reason;
            pid_t pid = worker.pid;
            lost(worker);
            ++rec.resets;
            telemetry::event("failure", "\"pid\":%d,\"slot\":%zu,\"task\":%lu,\"kind\":\"reset\","
                             "\"why\":\"%s\"", pid, i, tasks[task].id,
                             telemetry::quote(run.resetError).c_str());
            telemetry::event("worker_exit", "\"pid\":%d,\"slot\":%zu,\"why\":\"failed\"", pid, i);
            unsigned from = active;
            vacate(i);
            record(from, "reset failure");
            note(std::format("slot {} worker removed after a failed reset: {}", i, run.resetError));
            return config.recover ? replace(i) : std::expected<void, std::string>{};
        }
        // Over the limit: a worker that was busy at the last policy run leaves now.
        if (adaptive && active > limit) {
            unsigned from = active;
            if (auto retired = retire(i); !retired)
                return retired;
            record(from, limitReason);
        } else if (!assign(i)) {
            return fail(i, Cause::Ipc);
        }
        if (workers.list[i].pid > 0 && !workers.list[i].task)
            telemetry::event("worker_idle", "\"pid\":%d,\"slot\":%zu", workers.list[i].pid, i);
        return {};
    };

    // Gives every idle worker a task. A worker that cannot take one fails; any replacement it
    // gets is idle, so go round again until a pass finds no failure.
    auto dispatch = [&]() -> std::expected<void, std::string> {
        for (bool again = true; again;) {
            again = false;
            for (std::size_t i = 0; i < slots && pending(); ++i)
                if (workers.list[i].pid > 0 && !workers.list[i].task && !assign(i)) {
                    if (auto failed = fail(i, Cause::Ipc); !failed)
                        return failed;
                    again = true;
                }
        }
        return {};
    };
    if (auto sent = dispatch(); !sent)
        return std::unexpected(sent.error());

    int wanted = 0;                          // policy runs in a row that wanted more workers
    std::optional<Clock::time_point> surplusSince;
    auto nextTick = submitted + tick;

    // The policy: apply hard limits at once, but follow demand only when it lasts.
    auto adjust = [&]() -> std::expected<void, std::string> {
        auto now = Clock::now();
        unsigned cpus = availableCpus();
        auto available = availableMemory();
        if (!available)
            return std::unexpected("cannot read MemAvailable from /proc/meminfo");
        std::uint64_t fit = memoryWorkers(scaling.budgetBytes, scaling.workerBytes, *available,
                                          active);
        // One worker is kept even under memory pressure, so that the run can finish.
        fit = std::max<std::uint64_t>(fit, 1);
        limit = selectWorkers(cpus, slots, fit, slots);
        limitReason = fit < cpus ? "memory limit" : "cpu limit";
        unsigned target = selectWorkers(cpus, slots, fit, released - done);
        unsigned before = active;

        // Retires idle workers, highest slot first, until `keep` remain. Busy ones are left.
        auto shrink = [&](unsigned keep, const char* reason) -> std::expected<void, std::string> {
            unsigned from = active;
            for (std::size_t i = slots; i-- > 0 && active > keep;)
                if (workers.list[i].pid > 0 && !workers.list[i].task)
                    if (auto retired = retire(i); !retired)
                        return retired;
            if (active != from)
                record(from, reason);
            return {};
        };
        if (active > limit)
            if (auto shrunk = shrink(limit, limitReason); !shrunk)
                return shrunk;

        wanted = target > active ? wanted + 1 : 0;
        if (wanted >= sustained) {
            for (std::size_t i = 0; i < slots && active < target; ++i)
                if (workers.list[i].pid <= 0)
                    if (auto started = start(i, "demand"); !started)
                        return started;
            record(before, "demand");
            wanted = 0;
        }

        if (target >= active)
            surplusSince.reset();
        else if (!surplusSince)
            surplusSince = now;
        else if (now - *surplusSince >= config.idleRetire) {
            surplusSince.reset();
            return shrink(target, "idle");
        }
        return {};
    };

    while (done < tasks.size()) {
        // Sleep until a result, a hang-up, the next arrival or the next policy run. Busy workers
        // are bounded by their alarms, and the two times bound the wait when none is busy.
        std::optional<Clock::time_point> wake;
        if (released < tasks.size())
            wake = submitted + arrivalOf(released);
        if (adaptive)
            wake = wake ? std::min(*wake, nextTick) : nextTick;
        int wait = -1;
        if (wake) {
            auto left = std::chrono::ceil<std::chrono::milliseconds>(*wake - Clock::now());
            wait = static_cast<int>(std::max<std::int64_t>(left.count(), 0));
        }
        if (::poll(ready.data(), ready.size(), wait) < 0) {
            if (errno == EINTR)
                continue;
            return std::unexpected(sysError("poll"));
        }
        for (std::size_t i = 0; i < slots; ++i) {
            bool woke = ready[2 * i].revents != 0;
            if (!woke && ready[2 * i + 1].revents == 0)
                continue;
            // A hang-up without a result, or any activity from an idle worker, means it died.
            // A result that is already there is taken first; the hang-up is seen next time.
            Worker& worker = workers.list[i];
            Cause cause = Cause::Died;
            if (woke && worker.task) {
                std::uint64_t result = 0;
                bool valid;
                bool resetFailed = false;
                if (region) {
                    const Slot& slot = region->slot(i);
                    valid = consume(worker.done.get());
                    auto state = slot.state.load(std::memory_order_acquire);
                    resetFailed = state == Slot::ResetFailed;
                    valid = valid && (resetFailed || state == Slot::Done);
                    result = slot.result;
                } else {
                    valid = readFull(worker.sock.get(), &result, sizeof(result)) == sizeof(result);
                }
                if (valid) {
                    if (auto taken = accept(i, result, resetFailed); !taken)
                        return std::unexpected(taken.error());
                    continue;
                }
                cause = Cause::Ipc;   // a worker that signalled without a valid result
            }
            if (auto failed = fail(i, cause); !failed)
                return std::unexpected(failed.error());
        }

        release();
        if (adaptive && done < tasks.size() && Clock::now() >= nextTick) {
            if (auto adjusted = adjust(); !adjusted)
                return std::unexpected(adjusted.error());
            nextTick = Clock::now() + tick;
        }
        if (auto sent = dispatch(); !sent)
            return std::unexpected(sent.error());
    }

    if (adaptive) {
        double now = sinceStart();
        scaling.final = active;
        scaling.meanWorkers = now > 0 ? (workerMs + active * (now - changedAt)) / now : active;
        run.scaling = std::move(scaling);
        rec.completed = done;
        rec.meanMs = rec.recovered > 0 ? recoveryMs / rec.recovered : 0;
        run.recovery = std::move(rec);
    }
    // The workers still alive are idle now; add their figures to those of the retired ones.
    if (adaptive) {
        for (std::size_t i = 0; i < slots; ++i)
            if (workers.list[i].pid > 0)
                absorb(i);
        run.reset = resetTotal;
    }

    // Graceful shutdown: end of file ends each worker's loop, then every worker is reaped.
    for (auto& worker : workers.list)
        if (worker.pid > 0)
            ::shutdown(worker.sock.get(), SHUT_WR);
    std::string failure;
    for (auto& worker : workers.list)
        if (worker.pid > 0) {
            pid_t pid = worker.pid;
            if (auto stopped = stop(worker); !stopped)
                failure = stopped.error();
            telemetry::event("worker_exit", "\"pid\":%d,\"why\":\"shutdown\"", pid);
        }
    if (!failure.empty())
        return std::unexpected(failure);
    return run;
}

}
