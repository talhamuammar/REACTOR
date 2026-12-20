#pragma once

// Process helpers shared by the per-task models and the persistent pool.
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

namespace reactor {

inline std::string sysError(const char* call, int code = errno) {
    return std::string(call) + ": " + std::strerror(code);
}

inline pid_t waitRetry(pid_t pid, int& status) {
    pid_t got;
    do {
        got = ::waitpid(pid, &status, 0);
    } while (got < 0 && errno == EINTR);
    return got;
}

// Child side: make SIGALRM terminate the process again, whatever was inherited, so that alarm()
// bounds a task even if it hangs.
inline void resetAlarm() {
    ::signal(SIGALRM, SIG_DFL);
    sigset_t set;
    ::sigemptyset(&set);
    ::sigaddset(&set, SIGALRM);
    ::sigprocmask(SIG_UNBLOCK, &set, nullptr);
}

// Describes a child that died instead of doing its job.
inline std::string deathReason(const char* who, int status) {
    std::string name(who);
    if (!WIFSIGNALED(status))
        return name + " exited with status " + std::to_string(WEXITSTATUS(status));
    if (WTERMSIG(status) == SIGALRM)
        return name + " timed out";
    return name + " killed by signal " + std::to_string(WTERMSIG(status));
}

}
