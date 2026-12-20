#include "reactor/task_context.hpp"

#include "process_util.hpp"

#include <fcntl.h>
#include <sys/stat.h>

namespace reactor {

std::expected<void, std::string> TaskContext::capture() {
    if (::sigprocmask(SIG_BLOCK, nullptr, &mask) != 0)   // a null set only reads the mask
        return std::unexpected(sysError("sigprocmask"));
    mode = ::umask(0);   // umask() can only be read by setting it
    ::umask(mode);
    // O_PATH is enough for fchdir() and needs no read permission on the directory.
    cwd = Fd(::open(".", O_PATH | O_DIRECTORY | O_CLOEXEC));
    if (cwd.get() < 0)
        return std::unexpected(sysError("open cwd"));
    return {};
}

std::expected<void, std::string> TaskContext::reset() {
    std::string error;
    auto fail = [&](const char* call) {
        if (error.empty())
            error = sysError(call);
    };
    arena.reset();
    for (int fd : fds)
        if (::close(fd) != 0)   // not retried: Linux releases the descriptor either way
            fail("close");
    fds.clear();
    if (::sigprocmask(SIG_SETMASK, &mask, nullptr) != 0)
        fail("sigprocmask");
    ::umask(mode);
    if (::fchdir(cwd.get()) != 0)
        fail("fchdir");

    if (!error.empty()) {
        ++counts.failures;
        return std::unexpected(error);
    }
    ++counts.resets;
    return {};
}

}
