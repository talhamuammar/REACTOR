#pragma once

#include <cerrno>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unistd.h>
#include <utility>

namespace reactor {

// Sole owner of a file descriptor.
class Fd {
public:
    Fd() = default;
    explicit Fd(int raw) : fd(raw) {}
    Fd(Fd&& other) noexcept : fd(std::exchange(other.fd, -1)) {}
    Fd& operator=(Fd&& other) noexcept {
        if (this != &other) {
            reset();
            fd = std::exchange(other.fd, -1);
        }
        return *this;
    }
    ~Fd() { reset(); }

    int get() const { return fd; }
    // Not retried on EINTR: Linux releases the descriptor even when close() is interrupted.
    void reset() {
        if (fd >= 0)
            ::close(fd);
        fd = -1;
    }

private:
    int fd = -1;
};

// write() may be interrupted or partial, so loop. Async-signal-safe.
inline bool writeFull(int fd, const void* data, std::size_t len) {
    auto* p = static_cast<const char*>(data);
    while (len > 0) {
        ssize_t n = ::write(fd, p, len);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return false;
        p += n;
        len -= static_cast<std::size_t>(n);
    }
    return true;
}

// Reads until len bytes or end of file; returns the count, or -1 on error.
inline ssize_t readFull(int fd, void* data, std::size_t len) {
    auto* p = static_cast<char*>(data);
    std::size_t done = 0;
    while (done < len) {
        ssize_t n = ::read(fd, p + done, len - done);
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0)
            return -1;
        if (n == 0)
            break;
        done += static_cast<std::size_t>(n);
    }
    return static_cast<ssize_t>(done);
}

// Accepts only a complete unsigned decimal number.
inline std::optional<std::uint64_t> parseNum(std::string_view text) {
    std::uint64_t value = 0;
    auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc{} || end != text.data() + text.size())
        return std::nullopt;
    return value;
}

// Path of a file in the same directory as the running executable; empty on failure.
inline std::string siblingPath(std::string_view name) {
    char buf[4096];
    ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf));
    if (n <= 0 || static_cast<std::size_t>(n) == sizeof(buf))
        return {};
    std::string path(buf, static_cast<std::size_t>(n));
    path.erase(path.rfind('/') + 1);
    return path.append(name);
}

}
