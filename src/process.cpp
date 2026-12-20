#include "process_util.hpp"
#include "reactor/executor.hpp"
#include "reactor/telemetry.hpp"
#include "reactor/util.hpp"

#include <array>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <string>
#include <sys/wait.h>
#include <unistd.h>
#include <utility>

namespace reactor {
namespace {

// A live child and the read end of its result pipe.
struct Child {
    pid_t pid = -1;
    Fd result;
    std::size_t index = 0;
};

// Kills and reaps whatever is still running when a run is abandoned.
struct Children {
    std::vector<Child> slots;

    explicit Children(std::size_t limit) : slots(limit) {}
    Children(const Children&) = delete;
    Children& operator=(const Children&) = delete;
    ~Children() {
        for (auto& child : slots)
            if (child.pid > 0) {
                int status;
                ::kill(child.pid, SIGKILL);
                waitRetry(child.pid, status);
            }
    }
};

// Child side, after fork(). The alarm bounds the child's lifetime and survives execv().
void armTimeout(std::chrono::seconds timeout) {
    resetAlarm();
    ::alarm(static_cast<unsigned>(timeout.count()));
}

// Fork model child: the task runs in a copy-on-write image of the coordinator. _exit() avoids
// flushing stdio buffers or running destructors that belong to the parent.
[[noreturn]] void runChild(const Task& task, const Config& config, int fd) {
    armTimeout(config.timeout);
    try {
        if (telemetry::enabled())
            telemetry::event("task_start", "\"pid\":%d,\"task\":%lu", ::getpid(), task.id);
        if (config.hook)
            config.hook(task.id);
        std::uint64_t result = runTask(task);
        ::_exit(writeFull(fd, &result, sizeof(result)) ? 0 : 1);
    } catch (...) {
        ::_exit(1);
    }
}

// Exec model child. argv was built by the parent so that nothing is allocated here.
[[noreturn]] void execChild(std::uint64_t id, const Config& config, char* const* argv, int fd) {
    armTimeout(config.timeout);
    if (config.hook)
        config.hook(id);
    // Only this child's result descriptor may survive exec; all others stay close-on-exec.
    if (::fcntl(fd, F_SETFD, 0) == 0)
        ::execv(argv[0], argv);
    // Report why the worker could not start.
    int code = errno;
    writeFull(fd, &code, sizeof(code));
    ::_exit(127);
}

std::expected<void, std::string> launch(const Task& task, const Config& config, Child& child) {
    int ends[2];
    if (::pipe2(ends, O_CLOEXEC) != 0)
        return std::unexpected(sysError("pipe2"));
    Fd readEnd(ends[0]);
    Fd writeEnd(ends[1]);   // closed when the parent leaves this function

    std::array<std::string, 6> args;
    std::array<char*, 7> argv{};
    if (config.model == Model::Exec) {
        args = {config.workerPath, std::to_string(static_cast<unsigned>(task.kind)),
                std::to_string(task.id), std::to_string(task.seed), std::to_string(task.size),
                std::to_string(writeEnd.get())};
        for (std::size_t i = 0; i < args.size(); ++i)
            argv[i] = args[i].data();
    }

    pid_t pid = ::fork();
    if (pid < 0)
        return std::unexpected(sysError("fork"));
    if (pid == 0) {
        if (config.model == Model::Exec)
            execChild(task.id, config, argv.data(), writeEnd.get());
        runChild(task, config, writeEnd.get());
    }
    child.pid = pid;
    child.result = std::move(readEnd);
    return {};
}

// The child has exited, so its few result bytes are already buffered in the pipe.
std::expected<std::uint64_t, std::string> collect(const Child& child, int status, Model model) {
    std::uint64_t result = 0;
    ssize_t n = readFull(child.result.get(), &result, sizeof(result));
    bool exited = WIFEXITED(status);
    if (model == Model::Exec && exited && WEXITSTATUS(status) == 127 && n == sizeof(int)) {
        int err = 0;
        std::memcpy(&err, &result, sizeof(err));
        return std::unexpected(sysError("exec", err));
    }
    if (!exited || WEXITSTATUS(status) != 0)
        return std::unexpected(deathReason("child", status));
    if (n != sizeof(result))
        return std::unexpected("child returned an incomplete result");
    return result;
}

}

std::expected<Run, std::string> executeProcesses(std::span<const Task> tasks,
                                                 const Config& config) {
    if (config.timeout.count() <= 0)
        return std::unexpected("timeout must be positive");

    auto submitted = std::chrono::steady_clock::now();
    Run run;
    run.results.resize(tasks.size());
    if (config.latency)
        run.latency.resize(tasks.size());
    Children children(config.workers);
    std::size_t next = 0;
    std::size_t live = 0;
    std::size_t finished = 0;
    const char* why = config.model == Model::Exec ? "exec per task" : "fork per task";

    while (next < tasks.size() || live > 0) {
        // Keep the concurrency limit filled.
        for (auto& child : children.slots) {
            if (child.pid > 0 || next == tasks.size())
                continue;
            if (auto started = launch(tasks[next], config, child); !started)
                return std::unexpected(started.error());
            child.index = next++;
            ++live;
            ++run.children;
            if (telemetry::enabled()) {
                telemetry::event("worker_start", "\"pid\":%d,\"why\":\"%s\",\"children\":%zu",
                                 child.pid, why, run.children);
                telemetry::event("task_assign", "\"pid\":%d,\"task\":%lu,\"attempt\":0,"
                                 "\"bytes\":0", child.pid, tasks[child.index].id);
            }
        }

        // Sleep until any child exits; each child's alarm bounds this wait.
        int status = 0;
        pid_t pid = waitRetry(-1, status);
        if (pid < 0)
            return std::unexpected(sysError("waitpid"));
        for (auto& child : children.slots) {
            if (child.pid != pid)
                continue;
            pid_t gone = child.pid;
            child.pid = -1;   // reaped
            --live;
            auto result = collect(child, status, config.model);
            child.result.reset();
            if (!result)
                return std::unexpected(result.error());
            run.results[child.index] = *result;
            if (telemetry::enabled()) {
                telemetry::event("worker_exit", "\"pid\":%d,\"why\":\"finished its one task\"",
                                 gone);
                telemetry::event("task_done", "\"pid\":%d,\"task\":%lu,\"result\":\"%016lx\","
                                 "\"done\":%zu", gone, tasks[child.index].id, *result,
                                 ++finished);
            }
            if (config.latency)
                run.latency[child.index] = std::chrono::steady_clock::now() - submitted;
        }
    }
    return run;
}

}
