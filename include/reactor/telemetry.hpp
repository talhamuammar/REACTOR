#pragma once

// Opt-in live telemetry for demonstrations. When a program calls enable(fd), the engine writes one
// small JSON event per significant step (worker started, task assigned, reset done, ...) to fd.
// Nothing changes when it is not enabled: every call returns after one test of `active`.
//
// Transport: a SOCK_SEQPACKET socket whose other end a dashboard reads. Each event is one message,
// so concurrent writers (the coordinator and every worker) never interleave. Sends use
// MSG_DONTWAIT, so a slow or absent reader can never block the engine: when the socket buffer is
// full the event is dropped and counted. A reader that has gone away turns telemetry off for
// every process. Events carry a global sequence number, so a reader can see exactly what was lost.
#include <cstdint>
#include <string>
#include <string_view>

namespace reactor::telemetry {

extern bool active;
inline bool enabled() { return active; }

// Takes fd (a connected SOCK_SEQPACKET socket). Call once, before the first fork(), so that the
// workers inherit the socket and the shared counters. Returns false if fd cannot be used.
bool enable(int fd);

// For the demonstration programs, whose only option is `--telemetry-fd N`. Returns false (after
// printing why) for any other arguments; true if telemetry is now enabled or none were given.
bool enableFromArgs(int argc, char** argv);

// Name of the run that execute() announces next, so a program that runs several comparable runs
// can tell the reader which is which. Coordinator only.
void label(const char* name);
const char* currentLabel();

// Sends {"t":<monotonic ns>,"n":<sequence>,"src":<pid>,"ev":type,<body>}. body is a printf format
// that produces JSON members, for example "\"pid\":%d,\"task\":%lu".
void event(const char* type);
void event(const char* type, const char* fmt, ...) __attribute__((format(printf, 2, 3)));

// Events that could not be sent so far, by any process.
std::uint64_t dropped();

// Escapes text for use inside a JSON string.
std::string quote(std::string_view text);

// Resident set of this process in KiB (from /proc/self/statm); 0 if unreadable.
std::uint64_t rssKib();

// The process state that a worker reset restores, as seen by this process right now.
struct State {
    unsigned umask = 0;
    char cwd[64] = {};
    bool sigBlocked = false;   // SIGUSR2, the signal the State workload blocks
    unsigned fds = 0;          // open descriptors of the State workload's memfd
};
State probeState();

}
