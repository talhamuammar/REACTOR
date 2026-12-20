// REACTOR capability probe: tests the Linux primitives that the engine relies on.
// Each check runs in a forked child under a watchdog, so hangs, crashes and process-wide
// changes (rlimits, affinity, closed descriptors) cannot affect the other checks.

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <expected>
#include <filesystem>
#include <format>
#include <iterator>
#include <print>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <linux/futex.h>
#include <poll.h>
#include <sched.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

namespace {

using namespace std::chrono_literals;

struct Failure {
    std::string_view what;  // always a string literal, so the view stays valid
    int error = 0;          // errno, or 0 if the call worked but behaved wrongly
};
using Outcome = std::expected<std::string, Failure>;  // success carries a short description
using Status = std::expected<void, Failure>;

// sys_fail() captures errno, so call it right after the failing system call.
std::unexpected<Failure> sys_fail(std::string_view what) {
    return std::unexpected(Failure{what, errno});
}

std::unexpected<Failure> bad(std::string_view what) {
    return std::unexpected(Failure{what, 0});
}

// Return early from the enclosing function if a Status or expected holds an error.
#define TRY(expr)                                                                                  \
    do {                                                                                           \
        if (auto res = (expr); !res)                                                               \
            return std::unexpected(res.error());                                                   \
    } while (false)

// Owns a file descriptor and closes it at scope exit.
class Fd {
public:
    explicit Fd(int fd = -1) noexcept : fd_(fd) {}
    Fd(Fd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

    Fd& operator=(Fd&& other) noexcept {
        if (this != &other) {
            reset();
            fd_ = std::exchange(other.fd_, -1);
        }
        return *this;
    }

    ~Fd() { reset(); }

    void reset() noexcept {
        if (fd_ >= 0)
            ::close(std::exchange(fd_, -1));
    }

    int get() const noexcept { return fd_; }
    explicit operator bool() const noexcept { return fd_ >= 0; }

private:
    int fd_;
};

// Owns a read/write mmap region. A negative fd is only valid with MAP_ANONYMOUS.
class Mapping {
public:
    Mapping(std::size_t size, int flags, int fd = -1) noexcept
        : mem_(::mmap(nullptr, size, PROT_READ | PROT_WRITE, flags, fd, 0)), size_(size) {}
    Mapping(const Mapping&) = delete;
    Mapping& operator=(const Mapping&) = delete;

    ~Mapping() {
        if (*this)
            ::munmap(mem_, size_);
    }

    explicit operator bool() const noexcept { return mem_ != MAP_FAILED; }
    void* data() const noexcept { return mem_; }
    unsigned char* bytes() const noexcept { return static_cast<unsigned char*>(mem_); }
    std::size_t size() const noexcept { return size_; }

    // Gives up ownership; the caller must unmap.
    void* release() noexcept { return std::exchange(mem_, MAP_FAILED); }

private:
    void* mem_;
    std::size_t size_;
};

// Forks and runs body() in the child, using its result as the exit code.
// If the parent has not reaped the child by scope exit, it is killed and reaped.
class Child {
public:
    template <class Body>
    explicit Child(Body body) : pid_(::fork()) {
        if (pid_ == 0) {
            ::prctl(PR_SET_PDEATHSIG, SIGKILL);  // do not outlive the parent
            ::_exit(body());                     // skips atexit handlers and stdio flushing
        }
    }
    Child(const Child&) = delete;
    Child& operator=(const Child&) = delete;

    ~Child() {
        if (pid_ > 0) {
            ::kill(pid_, SIGKILL);
            ::waitpid(pid_, nullptr, 0);
        }
    }

    explicit operator bool() const noexcept { return pid_ > 0; }
    pid_t pid() const noexcept { return pid_; }

    // Call after reaping the child elsewhere, so the destructor leaves the pid alone.
    void reaped() noexcept { pid_ = -1; }

    // Reaps the child and checks its exit code. Blocks; the watchdog bounds the wait.
    Status expect_exit(int code) {
        int status = 0;
        if (::waitpid(pid_, &status, 0) != pid_)
            return sys_fail("waitpid");
        reaped();

        if (!WIFEXITED(status) || WEXITSTATUS(status) != code)
            return bad("unexpected child exit status");
        return {};
    }

private:
    pid_t pid_;
};

std::size_t page_size() {
    return static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
}

// Counts the pages of a mapping that are currently in RAM.
std::expected<std::size_t, Failure> resident_pages(const Mapping& mem) {
    std::vector<unsigned char> states(mem.size() / page_size());
    if (::mincore(mem.data(), mem.size(), states.data()) != 0)
        return sys_fail("mincore");

    // Only the lowest bit of each mincore entry is defined.
    auto resident = [](unsigned char s) { return (s & 1U) != 0; };
    return static_cast<std::size_t>(std::ranges::count_if(states, resident));
}

// glibc has no futex() wrapper. The kernel operates on the atomic's underlying 32-bit word.
long futex(std::atomic<std::uint32_t>& word, int op, std::uint32_t val,
           const timespec* timeout = nullptr) {
    static_assert(sizeof word == sizeof(std::uint32_t) &&
                  std::atomic<std::uint32_t>::is_always_lock_free);
    return ::syscall(SYS_futex, &word, op, val, timeout, nullptr, 0);
}

// Capability checks

Outcome check_fork() {
    int val = 1;
    const pid_t parent = ::getpid();

    Child child([&] {
        val = 2;  // changes only the child's copy
        return ::getppid() == parent && ::getpid() != parent && val == 2 ? 0 : 1;
    });
    if (!child)
        return sys_fail("fork");
    TRY(child.expect_exit(0));

    if (val != 1)
        return bad("child write leaked into parent memory");
    return "separate address space, correct parent/child identity";
}

Outcome check_waitpid() {
    std::array<int, 2> ends{};
    if (::pipe2(ends.data(), O_CLOEXEC) != 0)
        return sys_fail("pipe2");
    Fd reader(ends[0]), writer(ends[1]);

    // The child stays alive until the parent closes the write end (read returns EOF).
    Child child([&] {
        writer.reset();
        char byte = 0;
        return ::read(reader.get(), &byte, 1) == 0 ? 7 : 1;
    });
    if (!child)
        return sys_fail("fork");
    if (::waitpid(child.pid(), nullptr, WNOHANG) != 0)
        return bad("WNOHANG did not report a live child");

    writer.reset();
    const pid_t pid = child.pid();
    TRY(child.expect_exit(7));
    if (::waitpid(pid, nullptr, WNOHANG) != -1 || errno != ECHILD)
        return bad("child still waitable after reap");

    // Death by signal must be reported differently from a normal exit.
    Child killed([] { return ::raise(SIGKILL); });
    if (!killed)
        return sys_fail("fork");

    int status = 0;
    if (::waitpid(killed.pid(), &status, 0) != killed.pid())
        return sys_fail("waitpid");
    killed.reaped();
    if (!WIFSIGNALED(status) || WTERMSIG(status) != SIGKILL)
        return bad("signal death not reported");
    return "WNOHANG, exit code and signal death reported; child reaped";
}

Outcome check_mmap() {
    Mapping shared(page_size(), MAP_SHARED | MAP_ANONYMOUS);
    Mapping priv(page_size(), MAP_PRIVATE | MAP_ANONYMOUS);
    if (!shared || !priv)
        return sys_fail("mmap");
    shared.bytes()[0] = priv.bytes()[0] = 1;

    Child child([&] {
        if (shared.bytes()[0] != 1)
            return 1;
        shared.bytes()[0] = priv.bytes()[0] = 2;
        return 0;
    });
    if (!child)
        return sys_fail("fork");
    TRY(child.expect_exit(0));

    if (shared.bytes()[0] != 2)
        return bad("MAP_SHARED write not visible to parent");
    if (priv.bytes()[0] != 1)
        return bad("MAP_PRIVATE write visible to parent");
    return "MAP_SHARED visible across fork, MAP_PRIVATE copy-on-write";
}

Outcome check_munmap() {
    Mapping mem(4 * page_size(), MAP_PRIVATE | MAP_ANONYMOUS);
    if (!mem)
        return sys_fail("mmap");
    std::memset(mem.data(), 1, mem.size());

    const std::size_t size = mem.size();
    void* const addr = mem.release();
    if (::munmap(addr, size) != 0)
        return sys_fail("munmap");

    // mincore fails with ENOMEM on unmapped memory, so no SIGSEGV is needed to prove it.
    std::array<unsigned char, 4> states{};
    if (::mincore(addr, size, states.data()) != -1 || errno != ENOMEM)
        return bad("range still mapped");
    return "range no longer mapped";
}

Outcome check_memfd() {
    Fd fd(::memfd_create("reactor-probe", MFD_CLOEXEC));
    if (!fd)
        return sys_fail("memfd_create");
    if (::ftruncate(fd.get(), static_cast<off_t>(page_size())) != 0)
        return sys_fail("ftruncate");

    Mapping mem(page_size(), MAP_SHARED, fd.get());
    if (!mem)
        return sys_fail("mmap");

    // The child maps the file again instead of using the inherited mapping.
    Child child([&] {
        Mapping own(page_size(), MAP_SHARED, fd.get());
        if (!own)
            return 1;
        own.bytes()[0] = 42;
        return 0;
    });
    if (!child)
        return sys_fail("fork");
    TRY(child.expect_exit(0));

    unsigned char byte = 0;
    if (::pread(fd.get(), &byte, 1, 0) != 1)
        return sys_fail("pread");
    if (mem.bytes()[0] != 42 || byte != 42)
        return bad("child write not visible through memfd");
    return "child's mapping visible to parent via mapping and pread";
}

Outcome check_ftruncate() {
    Fd fd(::memfd_create("reactor-probe", MFD_CLOEXEC));
    if (!fd)
        return sys_fail("memfd_create");
    const auto page = static_cast<off_t>(page_size());

    // Resize the file and confirm the new size with fstat.
    const auto resize = [&](off_t size) -> Status {
        if (::ftruncate(fd.get(), size) != 0)
            return sys_fail("ftruncate");
        struct stat info {};
        if (::fstat(fd.get(), &info) != 0)
            return sys_fail("fstat");
        if (info.st_size != size)
            return bad("size not applied");
        return {};
    };

    // Write into the second page, cut it off, then grow again.
    TRY(resize(2 * page));
    unsigned char byte = 9;
    if (::pwrite(fd.get(), &byte, 1, page) != 1)
        return sys_fail("pwrite");
    TRY(resize(page));
    TRY(resize(2 * page));

    if (::pread(fd.get(), &byte, 1, page) != 1)
        return sys_fail("pread");
    if (byte != 0)
        return bad("truncated data reappeared");
    return "grow and shrink applied; truncated data reads back as zero";
}

Outcome check_futex() {
    struct Shared {
        std::atomic<std::uint32_t> word{0};
        std::atomic<std::uint32_t> payload{0};
    };
    Mapping mem(page_size(), MAP_SHARED | MAP_ANONYMOUS);
    if (!mem)
        return sys_fail("mmap");
    auto& shared = *::new (mem.data()) Shared;

    // The *_PRIVATE futex operations are not used: the word is shared between processes.
    // FUTEX_WAIT must refuse to sleep when the word differs from the expected value.
    if (futex(shared.word, FUTEX_WAIT, 1) != -1)
        return bad("FUTEX_WAIT slept on a mismatched value");
    if (errno != EAGAIN)
        return sys_fail("futex(FUTEX_WAIT)");

    Child child([&] {
        const timespec limit{.tv_sec = 2, .tv_nsec = 0};
        if (futex(shared.word, FUTEX_WAIT, 0, &limit) != 0)
            return 1;
        return shared.payload.load() == 42 ? 0 : 2;
    });
    if (!child)
        return sys_fail("fork");
    shared.payload.store(42);

    // FUTEX_WAKE returns the number of waiters woken. Retry until the child is asleep;
    // a result of 1 proves that it really blocked and was woken.
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    long woken = 0;
    while (woken == 0 && std::chrono::steady_clock::now() < deadline) {
        woken = futex(shared.word, FUTEX_WAKE, 1);
        if (woken == 0)
            ::usleep(1000);
    }
    if (woken < 0)
        return sys_fail("futex(FUTEX_WAKE)");
    if (woken != 1)
        return bad("no waiter woken before deadline");

    TRY(child.expect_exit(0));
    return "child slept in FUTEX_WAIT and was woken across processes";
}

Outcome check_eventfd() {
    Fd fd(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    if (!fd)
        return sys_fail("eventfd");

    Child child([&] {
        bool sent = ::eventfd_write(fd.get(), 1) == 0 && ::eventfd_write(fd.get(), 2) == 0;
        return sent ? 0 : 1;
    });
    if (!child)
        return sys_fail("fork");

    pollfd event{.fd = fd.get(), .events = POLLIN, .revents = 0};
    if (::poll(&event, 1, 2000) != 1)
        return bad("no notification within 2 s");
    TRY(child.expect_exit(0));

    // One read returns the sum of all writes and resets the counter to zero.
    eventfd_t count = 0;
    if (::eventfd_read(fd.get(), &count) != 0)
        return sys_fail("eventfd_read");
    if (count != 3)
        return bad("counter did not accumulate writes");
    if (::eventfd_read(fd.get(), &count) != -1 || errno != EAGAIN)
        return bad("counter not consumed by read");
    return "cross-process notify, counter accumulates and is consumed";
}

Outcome check_madvise() {
    constexpr std::size_t pages = 64;
    const std::size_t size = pages * page_size();
    Mapping mem(size, MAP_PRIVATE | MAP_ANONYMOUS);
    if (!mem)
        return sys_fail("mmap");

    // Disable huge pages so residency is counted per page. Failure here is harmless.
    ::madvise(mem.data(), size, MADV_NOHUGEPAGE);
    std::memset(mem.data(), 0xAB, size);

    const auto before = resident_pages(mem);
    TRY(before);
    if (::madvise(mem.data(), size, MADV_DONTNEED) != 0)
        return sys_fail("madvise(MADV_DONTNEED)");
    const auto after = resident_pages(mem);
    TRY(after);
    if (*before != pages || *after != 0)
        return bad("private pages were not reclaimed");

    // Reading reclaimed private anonymous memory must give zero-filled pages.
    if (!std::all_of(mem.bytes(), mem.bytes() + size, [](unsigned char b) { return b == 0; }))
        return bad("reclaimed private pages not zero-filled");

    // Design rule: the same advice must not discard the contents of a shared memfd.
    Fd fd(::memfd_create("reactor-probe", MFD_CLOEXEC));
    if (!fd)
        return sys_fail("memfd_create");
    if (::ftruncate(fd.get(), static_cast<off_t>(size)) != 0)
        return sys_fail("ftruncate");
    Mapping shared(size, MAP_SHARED, fd.get());
    if (!shared)
        return sys_fail("mmap");

    std::memset(shared.data(), 0xCD, size);
    if (::madvise(shared.data(), size, MADV_DONTNEED) != 0)
        return sys_fail("madvise(MADV_DONTNEED)");
    if (shared.bytes()[0] != 0xCD || shared.bytes()[size - 1] != 0xCD)
        return bad("shared contents discarded");

    return std::format("DONTNEED: private resident {}->{} pages, zero refill; memfd data kept",
                       *before, *after);
}

Outcome check_pidfd() {
    std::array<int, 2> ends{};
    if (::pipe2(ends.data(), O_CLOEXEC) != 0)
        return sys_fail("pipe2");
    Fd reader(ends[0]), writer(ends[1]);

    // The child waits for EOF, which lets the parent control when it exits.
    Child child([&] {
        writer.reset();
        char byte = 0;
        return ::read(reader.get(), &byte, 1) == 0 ? 5 : 1;
    });
    if (!child)
        return sys_fail("fork");

    Fd pidfd(static_cast<int>(::syscall(SYS_pidfd_open, child.pid(), 0)));
    if (!pidfd)
        return sys_fail("pidfd_open");

    // A pidfd becomes readable once its process exits.
    pollfd event{.fd = pidfd.get(), .events = POLLIN, .revents = 0};
    if (::poll(&event, 1, 0) != 0)
        return bad("pidfd readable while process alive");
    writer.reset();
    if (::poll(&event, 1, 2000) != 1)
        return bad("pidfd did not signal exit within 2 s");

    siginfo_t info{};
    if (::waitid(P_PIDFD, static_cast<id_t>(pidfd.get()), &info, WEXITED) != 0)
        return sys_fail("waitid(P_PIDFD)");
    child.reaped();
    if (info.si_code != CLD_EXITED || info.si_status != 5)
        return bad("unexpected exit information");
    return "poll signals exit; reaped with waitid(P_PIDFD)";
}

Outcome check_close_range() {
    constexpr int first = 100;  // well above the descriptors the harness uses
    Fd src(::open("/dev/null", O_RDONLY | O_CLOEXEC));
    if (!src)
        return sys_fail("open(/dev/null)");

    // Open four descriptors and close only the first three.
    for (int fd = first; fd <= first + 3; ++fd)
        if (::dup3(src.get(), fd, O_CLOEXEC) != fd)
            return sys_fail("dup3");
    if (::syscall(SYS_close_range, first, first + 2, 0) != 0)
        return sys_fail("close_range");

    for (int fd = first; fd <= first + 2; ++fd)
        if (::fcntl(fd, F_GETFD) != -1 || errno != EBADF)
            return bad("descriptor in range still open");

    Fd survivor(first + 3);
    if (::fcntl(survivor.get(), F_GETFD) == -1)
        return bad("descriptor outside range was closed");
    return "closed exactly the requested descriptor range";
}

Outcome check_affinity() {
    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    if (::sched_getaffinity(0, sizeof allowed, &allowed) != 0)
        return sys_fail("sched_getaffinity");

    // CPU 0 may not be allowed, so pick the first CPU that is.
    const int count = CPU_COUNT(&allowed);
    int cpu = 0;
    while (cpu < CPU_SETSIZE && !CPU_ISSET(static_cast<std::size_t>(cpu), &allowed))
        ++cpu;
    if (count < 1 || cpu == CPU_SETSIZE)
        return bad("empty affinity mask");

    // Pin to that CPU and confirm that both the mask and the running CPU match.
    cpu_set_t one;
    CPU_ZERO(&one);
    CPU_SET(static_cast<std::size_t>(cpu), &one);
    if (::sched_setaffinity(0, sizeof one, &one) != 0)
        return sys_fail("sched_setaffinity");

    cpu_set_t now;
    CPU_ZERO(&now);
    if (::sched_getaffinity(0, sizeof now, &now) != 0)
        return sys_fail("sched_getaffinity");
    if (!CPU_EQUAL(&one, &now) || ::sched_getcpu() != cpu)
        return bad("restriction not reflected");
    return std::format("{} CPUs allowed; restriction to CPU {} observed", count, cpu);
}

Outcome check_getrusage() {
    constexpr std::size_t pages = 256;
    Mapping mem(pages * page_size(), MAP_PRIVATE | MAP_ANONYMOUS);
    if (!mem)
        return sys_fail("mmap");
    ::madvise(mem.data(), mem.size(), MADV_NOHUGEPAGE);  // expect one fault per page

    rusage before{}, after{};
    if (::getrusage(RUSAGE_SELF, &before) != 0)
        return sys_fail("getrusage");
    std::memset(mem.data(), 1, mem.size());
    if (::getrusage(RUSAGE_SELF, &after) != 0)
        return sys_fail("getrusage");

    const long faults = after.ru_minflt - before.ru_minflt;
    if (faults < static_cast<long>(pages) || after.ru_maxrss <= 0)
        return bad("counters did not track page touches");
    return std::format("{} minor faults for {} touched pages; maxrss {} KiB", faults, pages,
                       after.ru_maxrss);
}

Outcome check_setrlimit() {
    rlimit original{};
    if (::getrlimit(RLIMIT_NOFILE, &original) != 0)
        return sys_fail("getrlimit");

    // Lower the limit in a child and open files until it is enforced.
    Child child([] {
        rlimit limit{};
        if (::getrlimit(RLIMIT_NOFILE, &limit) != 0)
            return 1;
        limit.rlim_cur = 32;
        if (::setrlimit(RLIMIT_NOFILE, &limit) != 0)
            return 2;

        // The descriptors are released when the child exits.
        for (int i = 0; i < 64; ++i)
            if (::open("/dev/null", O_RDONLY) < 0)
                return errno == EMFILE ? 0 : 3;
        return 4;  // limit was not enforced
    });
    if (!child)
        return sys_fail("fork");
    TRY(child.expect_exit(0));

    rlimit current{};
    if (::getrlimit(RLIMIT_NOFILE, &current) != 0)
        return sys_fail("getrlimit");
    if (current.rlim_cur != original.rlim_cur)
        return bad("child limit changed the parent");
    return "RLIMIT_NOFILE enforced with EMFILE in child only";
}

// Harness

enum class Verdict { pass, fail, unsupported };

// Sent over a pipe from the check process, so it must be a fixed-size plain struct.
struct Report {
    Verdict verdict = Verdict::fail;
    std::array<char, 192> detail{};
};

Report make_report(Verdict verdict, std::string_view detail) {
    Report report{.verdict = verdict};
    detail.copy(report.detail.data(), report.detail.size() - 1);  // keep the final NUL
    return report;
}

Report to_report(const Outcome& outcome) {
    if (outcome)
        return make_report(Verdict::pass, *outcome);

    const auto [what, error] = outcome.error();
    if (error == 0)
        return make_report(Verdict::fail, what);

    // These two errors mean the kernel lacks the feature. Any other error is a failure.
    const bool missing = error == ENOSYS || error == EOPNOTSUPP;
    const auto verdict = missing ? Verdict::unsupported : Verdict::fail;
    return make_report(verdict,
                       std::format("{}: errno {} ({})", what, error, std::strerror(error)));
}

// Runs a check in its own process group and waits at most `timeout` for its report.
// The whole group is then killed and reaped. Orphaned grandchildren can be reaped here
// because main() makes the probe a child subreaper.
Report run_isolated(Outcome (*check)(), std::chrono::milliseconds timeout) {
    std::array<int, 2> ends{};
    if (::pipe2(ends.data(), O_CLOEXEC) != 0)
        return to_report(sys_fail("harness pipe2"));
    Fd reader(ends[0]), writer(ends[1]);

    const pid_t pid = ::fork();
    if (pid < 0)
        return to_report(sys_fail("harness fork"));

    // Child: run the check and send back its report.
    if (pid == 0) {
        ::setpgid(0, 0);
        ::prctl(PR_SET_PDEATHSIG, SIGKILL);
        reader.reset();
        const Report report = to_report(check());
        ::_exit(::write(writer.get(), &report, sizeof report) == sizeof report ? 0 : 1);
    }

    ::setpgid(pid, pid);  // set on both sides so the group exists before any kill
    writer.reset();       // lets poll see EOF if the child dies without reporting

    Report report;
    pollfd event{.fd = reader.get(), .events = POLLIN, .revents = 0};
    const int ready = ::poll(&event, 1, static_cast<int>(timeout.count()));
    const bool received =
        ready == 1 && ::read(reader.get(), &report, sizeof report) == sizeof report;

    // Kill before reaping: the unreaped leader keeps the group ID from being reused.
    ::kill(-pid, SIGKILL);
    int status = 0;
    ::waitpid(pid, &status, 0);
    while (::waitpid(-pid, nullptr, 0) > 0) {}

    if (received)
        return report;
    if (ready == 0)
        return make_report(Verdict::fail, "timed out");
    if (WIFSIGNALED(status))
        return make_report(Verdict::fail,
                           std::format("check killed by signal {}", WTERMSIG(status)));
    return make_report(Verdict::fail, "check exited without a report");
}

struct Check {
    std::string_view name;
    Outcome (*run)();
    std::string_view fallback{};  // non-empty marks the capability as optional
};

constexpr std::array checks{
    Check{"fork", check_fork},
    Check{"waitpid", check_waitpid},
    Check{"mmap", check_mmap},
    Check{"munmap", check_munmap},
    Check{"memfd_create", check_memfd},
    Check{"ftruncate", check_ftruncate},
    Check{"futex", check_futex},
    Check{"eventfd", check_eventfd},
    Check{"madvise", check_madvise},
    Check{"pidfd_open", check_pidfd, "SIGCHLD/signalfd with waitpid"},
    Check{"close_range", check_close_range, "close each descriptor listed in /proc/self/fd"},
    Check{"sched_getaffinity", check_affinity},
    Check{"getrusage", check_getrusage},
    Check{"setrlimit", check_setrlimit},
};

std::string_view label(Verdict verdict) {
    switch (verdict) {
        case Verdict::pass: return "PASS";
        case Verdict::fail: return "FAIL";
        case Verdict::unsupported: return "UNSUPPORTED";
    }
    return "FAIL";
}

// ECHILD means there is no child left, either running or zombie.
bool no_children_left() {
    return ::waitpid(-1, nullptr, WNOHANG) == -1 && errno == ECHILD;
}

auto open_descriptors() {
    return std::distance(std::filesystem::directory_iterator("/proc/self/fd"), {});
}

// Runs every check. Only required capabilities and leftover processes affect the exit code.
int run_probe() {
    int passed = 0, failed = 0, missing = 0;
    for (const auto& check : checks) {
        const Report report = run_isolated(check.run, 5s);
        std::println("{:<11} {:<18} {}", label(report.verdict), check.name, report.detail.data());

        if (report.verdict == Verdict::pass) {
            ++passed;
        } else if (!check.fallback.empty()) {
            ++missing;
            std::println("{:<30} optional; fallback: {}", "", check.fallback);
        } else {
            ++failed;
        }
    }

    const bool clean = no_children_left();
    if (!clean)
        std::println("FAIL        cleanup            child processes left behind");
    std::println("\n{}/{} passed, {} required failure(s), {} optional unavailable", passed,
                 checks.size(), failed, missing);
    return failed == 0 && clean ? EXIT_SUCCESS : EXIT_FAILURE;
}

// Tests the harness itself: classification, timeouts, process cleanup and descriptor leaks.
int run_self_test() {
    struct Case {
        std::string_view name;
        Outcome (*run)();
        Verdict verdict;
        std::string_view detail;  // expected substring of the report
    };
    const std::array cases{
        Case{"pass", [] -> Outcome { return "ok"; }, Verdict::pass, "ok"},
        Case{"errno", [] -> Outcome { errno = EPERM; return sys_fail("call"); },
             Verdict::fail, "errno 1 "},
        Case{"enosys", [] -> Outcome { errno = ENOSYS; return sys_fail("call"); },
             Verdict::unsupported, "errno 38 "},
        Case{"crash", [] -> Outcome { ::raise(SIGKILL); return "unreachable"; },
             Verdict::fail, "signal 9"},
        Case{"hang", [] -> Outcome { for (;;) ::pause(); }, Verdict::fail, "timed out"},
        Case{"hung grandchild",
             [] -> Outcome {
                 Child child([] {
                     for (;;)
                         ::pause();
                     return 0;
                 });
                 for (;;)
                     ::pause();
             },
             Verdict::fail, "timed out"},
        // The check returns while its grandchild is still running; the harness must kill it.
        Case{"abandoned grandchild",
             [] -> Outcome {
                 if (::fork() == 0)
                     for (;;)
                         ::pause();
                 return "left running";
             },
             Verdict::pass, "left running"},
    };

    const auto fds = open_descriptors();
    int failures = 0;
    for (const auto& test : cases) {
        const Report report = run_isolated(test.run, 200ms);
        const bool ok = report.verdict == test.verdict &&
                        std::string_view(report.detail.data()).contains(test.detail) &&
                        no_children_left();
        failures += ok ? 0 : 1;
        std::println("{} {}: {} {}", ok ? "ok  " : "BAD ", test.name, label(report.verdict),
                     report.detail.data());
    }

    if (open_descriptors() != fds) {
        std::println("BAD  descriptor leak in harness");
        ++failures;
    }
    return failures == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}

}  // namespace

int main(int argc, char** argv) {
    // Orphaned grandchildren are reparented to the probe instead of init, so it can reap them.
    if (::prctl(PR_SET_CHILD_SUBREAPER, 1) != 0) {
        std::println(stderr, "prctl(PR_SET_CHILD_SUBREAPER): {}", std::strerror(errno));
        return EXIT_FAILURE;
    }

    if (argc == 1)
        return run_probe();
    if (argc == 2 && std::string_view(argv[1]) == "--self-test")
        return run_self_test();
    std::println(stderr, "usage: {} [--self-test]", argv[0]);
    return 2;
}
