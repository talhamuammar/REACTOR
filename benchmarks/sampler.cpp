// reactor_sampler: records peak memory of a process and its children until its input closes.
// Usage: reactor_sampler pid intervalMs controlFd resultFd
#include "metrics.hpp"

#include <cerrno>
#include <climits>
#include <poll.h>
#include <unistd.h>

int main(int argc, char** argv) {
    if (argc != 5)
        return 2;
    auto target = reactor::parseNum(argv[1]);
    auto interval = reactor::parseNum(argv[2]);
    auto in = reactor::parseNum(argv[3]);
    auto out = reactor::parseNum(argv[4]);
    if (!target || *target > INT_MAX || !interval || *interval == 0 || *interval > 1000 || !in ||
        *in > INT_MAX || !out || *out > INT_MAX)
        return 2;
    auto pid = static_cast<pid_t>(*target);
    auto resultFd = static_cast<int>(*out);

    reactor::MemoryReport report;
    reactor::sampleTree(pid, ::getpid(), report);
    // Without the children list (CONFIG_PROC_CHILDREN) the totals would silently miss them.
    auto id = std::to_string(pid);
    if (report.samples == 0 || ::access(("/proc/" + id + "/task/" + id + "/children").c_str(),
                                        R_OK) != 0 ||
        !reactor::writeFull(resultFd, "+", 1))
        return 1;

    // poll() is both the interval timer and the stop signal; a dead parent also closes the socket.
    pollfd stop{static_cast<int>(*in), POLLIN, 0};
    for (;;) {
        int n = ::poll(&stop, 1, static_cast<int>(*interval));
        if (n > 0)
            break;
        if (n < 0 && errno != EINTR)
            return 1;
        reactor::sampleTree(pid, ::getpid(), report);
    }
    return reactor::writeFull(resultFd, &report, sizeof(report)) ? 0 : 1;
}
