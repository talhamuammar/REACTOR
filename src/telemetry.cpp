#include "reactor/telemetry.hpp"

#include "reactor/util.hpp"

#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <dirent.h>
#include <fcntl.h>
#include <new>
#include <optional>
#include <string_view>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

namespace reactor::telemetry {

bool active = false;

namespace {

// Counters shared by the coordinator and all workers: the mapping is made before fork().
struct Shared {
    std::atomic<std::uint64_t> seq{0}, lost{0};
    std::atomic<bool> closed{false};   // the reader is gone
};
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

Shared* shared = nullptr;
int sink = -1;
char runLabel[64] = "run";

}

namespace {

pid_t owner = 0;

// The one authoritative statement of how many events were lost, including any at the very end
// of the run, which leave no gap in the sequence numbers. Printed by the process that enabled
// telemetry, to stderr, only when something was dropped.
void reportDropped() {
    if (shared && ::getpid() == owner && shared->lost.load() > 0)
        std::fprintf(stderr, "reactor telemetry: %llu events dropped\n",
                     static_cast<unsigned long long>(shared->lost.load()));
}

}

bool enable(int fd) {
    int type = 0;
    socklen_t len = sizeof(type);
    if (::getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &len) != 0 || type != SOCK_SEQPACKET)
        return false;
    void* mem = ::mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE,
                       MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (mem == MAP_FAILED)
        return false;
    shared = ::new (mem) Shared;
    sink = fd;
    // The exec model's workers need no telemetry; do not leak the socket into them.
    ::fcntl(fd, F_SETFD, FD_CLOEXEC);
    owner = ::getpid();
    std::atexit(reportDropped);
    active = true;
    return true;
}

bool enableFromArgs(int argc, char** argv) {
    if (argc == 1)
        return true;
    auto fd = argc == 3 && std::string_view(argv[1]) == "--telemetry-fd" ? parseNum(argv[2])
                                                                         : std::nullopt;
    if (fd && *fd < 4096 && enable(static_cast<int>(*fd)))
        return true;
    std::fprintf(stderr, "usage: %s [--telemetry-fd N]   (N: a connected SOCK_SEQPACKET socket)\n",
                 argv[0]);
    return false;
}

void label(const char* name) {
    std::snprintf(runLabel, sizeof(runLabel), "%s", name);
}

const char* currentLabel() {
    return runLabel;
}

std::uint64_t dropped() {
    return shared ? shared->lost.load(std::memory_order_relaxed) : 0;
}

namespace {

void send(const char* type, const char* fmt, va_list args) {
    if (!active || shared->closed.load(std::memory_order_relaxed))
        return;
    timespec now{};
    ::clock_gettime(CLOCK_MONOTONIC, &now);
    auto ns = static_cast<long long>(now.tv_sec) * 1'000'000'000LL + now.tv_nsec;
    // The sequence number is taken first, so an event that is lost leaves a visible gap.
    auto seq = shared->seq.fetch_add(1, std::memory_order_relaxed);

    char buf[768];
    int n = std::snprintf(buf, sizeof(buf), "{\"t\":%lld,\"n\":%llu,\"src\":%d,\"ev\":\"%s\"", ns,
                          static_cast<unsigned long long>(seq), static_cast<int>(::getpid()), type);
    if (n > 0 && fmt) {
        n += std::snprintf(buf + n, sizeof(buf) - static_cast<std::size_t>(n), ",");
        // The format was checked at the call of event(), which declares printf-style arguments.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wformat-nonliteral"
        n += std::vsnprintf(buf + n, sizeof(buf) - static_cast<std::size_t>(n), fmt, args);
#pragma GCC diagnostic pop
    }
    if (n <= 0 || static_cast<std::size_t>(n) + 2 > sizeof(buf)) {   // does not fit: drop it
        shared->lost.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    buf[n++] = '}';
    for (;;) {
        // DONTWAIT: a full buffer drops the event instead of blocking the engine. NOSIGNAL: a
        // vanished reader is an error code, not a SIGPIPE.
        ssize_t sent = ::send(sink, buf, static_cast<std::size_t>(n), MSG_DONTWAIT | MSG_NOSIGNAL);
        if (sent >= 0)
            return;
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == ENOBUFS || errno == EMSGSIZE) {
            shared->lost.fetch_add(1, std::memory_order_relaxed);
        } else {
            shared->closed.store(true, std::memory_order_relaxed);   // EPIPE, ECONNRESET, ...
        }
        return;
    }
}

}

void event(const char* type) {
    va_list none{};
    send(type, nullptr, none);
}

void event(const char* type, const char* fmt, ...) {
    if (!active)
        return;
    va_list args;
    va_start(args, fmt);
    send(type, fmt, args);
    va_end(args);
}

std::string quote(std::string_view text) {
    std::string out;
    for (char c : text) {
        if (c == '"' || c == '\\')
            out += '\\';
        out += static_cast<unsigned char>(c) < 0x20 ? ' ' : c;
    }
    return out;
}

std::uint64_t rssKib() {
    int fd = ::open("/proc/self/statm", O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return 0;
    char buf[128];
    ssize_t n = ::read(fd, buf, sizeof(buf) - 1);
    ::close(fd);
    if (n <= 0)
        return 0;
    buf[n] = '\0';
    char* rest = nullptr;
    std::strtoull(buf, &rest, 10);   // field 1: total size; field 2 is the resident pages
    auto pages = std::strtoull(rest, nullptr, 10);
    return pages * static_cast<std::uint64_t>(::sysconf(_SC_PAGESIZE)) / 1024;
}

State probeState() {
    State s;
    mode_t old = ::umask(0);   // the only way to read the umask; put it straight back
    ::umask(old);
    s.umask = old;
    if (!::getcwd(s.cwd, sizeof(s.cwd)))
        std::snprintf(s.cwd, sizeof(s.cwd), "?");
    sigset_t mask;
    ::sigprocmask(SIG_BLOCK, nullptr, &mask);
    s.sigBlocked = ::sigismember(&mask, SIGUSR2) == 1;
    if (DIR* dir = ::opendir("/proc/self/fd")) {
        char link[128];
        while (dirent* entry = ::readdir(dir)) {
            std::string path = std::string("/proc/self/fd/") + entry->d_name;
            ssize_t n = ::readlink(path.c_str(), link, sizeof(link) - 1);
            if (n > 0 && std::string_view(link, static_cast<std::size_t>(n))
                             .starts_with("/memfd:reactor-state"))
                ++s.fds;
        }
        ::closedir(dir);
    }
    return s;
}

}
