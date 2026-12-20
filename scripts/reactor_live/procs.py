"""Starting the engine, receiving its telemetry, sampling /proc, and cleaning up afterwards."""
import collections
import json
import os
import signal
import socket
import subprocess
import threading
import time

PAGE_KIB = os.sysconf('SC_PAGE_SIZE') // 1024


class Telemetry:
    """Receives the engine's events on a SOCK_SEQPACKET socket (one message = one event).

    A thread does nothing but receive and queue the raw bytes, so the engine's non-blocking sends
    find room in the socket buffer. Parsing happens later, in the main loop, in bounded batches.
    If this program stopped reading or exited, the engine would drop events and carry on.
    """

    def __init__(self, raw_path):
        self.parent, self.child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        try:   # a larger buffer rides out short pauses; the kernel caps it at its own limit
            self.child.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 << 20)
        except OSError:
            pass
        self.queue = collections.deque(maxlen=500_000)
        self.raw = open(raw_path, 'wb', buffering=1 << 20)
        self.received = self.parsed = self.bad = 0
        self.max_seq = -1
        self.finished = threading.Event()
        self.thread = threading.Thread(target=self._receive, daemon=True)
        self.thread.start()

    def _receive(self):
        recv, push, write = self.parent.recv, self.queue.append, self.raw.write
        while True:
            try:
                data = recv(65536)
            except OSError:
                break
            if not data:              # every process that held the engine end has closed it
                break
            push(data)
            write(data)
            write(b'\n')
            self.received += 1
        self.finished.set()

    def drain(self, budget=0.04):
        """Parses queued events for at most `budget` seconds; returns them in arrival order."""
        out, stop = [], time.perf_counter() + budget
        while self.queue:
            try:
                data = self.queue.popleft()
            except IndexError:
                break
            try:
                e = json.loads(data)
                self.max_seq = max(self.max_seq, e['n'])
                out.append(e)
            except (ValueError, KeyError):
                self.bad += 1
            self.parsed += 1
            if len(out) % 256 == 0 and time.perf_counter() > stop:
                break
        return out

    def backlog(self):
        return len(self.queue)

    def lost_by_engine(self):
        """Events the engine numbered but that never arrived (dropped when the buffer was full)."""
        return max(self.max_seq + 1 - self.parsed + self.bad, 0) if self.parsed else 0

    def close(self):
        self.parent.close()
        self.thread.join(timeout=2)
        self.raw.close()


def spawn(argv, telemetry, stdout_path, stderr_path):
    """Starts the engine in its own session (so we can signal its whole process group)."""
    fd = telemetry.child.fileno()
    with open(stdout_path, 'wb') as out, open(stderr_path, 'wb') as err:
        proc = subprocess.Popen([*argv, '--telemetry-fd', str(fd)], pass_fds=[fd], stdin=subprocess.DEVNULL,
                                stdout=out, stderr=err, start_new_session=True)
    telemetry.child.close()   # only the engine holds this end now, so its exit shows as end of file
    return proc


# ----- /proc sampling

def read_memory(pid):
    """(RSS, PSS) in KiB of one process, or None if it is gone or exiting (a process that has
    released its address space reads 0). PSS divides shared pages among the processes that map
    them, so a sum over processes does not count shared memory twice."""
    try:
        with open(f'/proc/{pid}/smaps_rollup') as f:
            rss = pss = None
            for line in f:
                if line.startswith('Rss:'):
                    rss = int(line.split()[1])
                elif line.startswith('Pss:'):
                    pss = int(line.split()[1])
            if rss:
                return rss, pss if pss is not None else rss
            return None
    except (OSError, ValueError):
        pass
    try:
        with open(f'/proc/{pid}/statm') as f:
            rss = int(f.read().split()[1]) * PAGE_KIB
            return (rss, rss) if rss else None
    except (OSError, ValueError, IndexError):
        return None


def children_of(pid):
    try:
        with open(f'/proc/{pid}/task/{pid}/children') as f:
            return [int(x) for x in f.read().split()]
    except (OSError, ValueError):
        return []


def sample_tree(root_pid):
    """Memory of the engine process and of the processes it has created, read right now.
    Returns {pid: (rss, pss)}. A process that exits during the sample is skipped."""
    found = {}
    for pid in [root_pid, *children_of(root_pid)]:
        mem = read_memory(pid)
        if mem:
            found[pid] = mem
    return found


# ----- process groups

def group_members(pgid):
    """Live (non-zombie) processes in a process group, from /proc."""
    members = []
    for name in os.listdir('/proc'):
        if not name.isdigit():
            continue
        try:
            with open(f'/proc/{name}/stat') as f:
                text = f.read()
            state, _, pgrp = text[text.rindex(')') + 2:].split()[:3]
        except (OSError, ValueError):
            continue
        if int(pgrp) == pgid and state != 'Z':
            members.append(int(name))
    return members


def stop_group(proc, grace=2.0):
    """Ends the engine and everything it started, then reaps it. Returns the pids that survived
    (expected: none). Every wait here is bounded."""
    pgid = proc.pid
    if proc.poll() is None:
        try:
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=grace)
        except subprocess.TimeoutExpired:
            pass
    deadline = time.monotonic() + 3
    while True:
        members = group_members(pgid)
        if not members and proc.poll() is not None:
            return []
        if time.monotonic() > deadline:
            break
        try:
            os.killpg(pgid, signal.SIGKILL)   # SIGTERM did not end everything
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=0.1)
        except subprocess.TimeoutExpired:
            pass
    return group_members(pgid)
