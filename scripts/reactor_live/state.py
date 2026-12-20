"""Turns real telemetry events from the REACTOR engine into live state and plain-English history.

Nothing here invents activity: every counter, worker row and history line is produced by an event
that the engine sent (or by a /proc sample, which is labelled as sampled).
"""
import collections

ROUTINE = 'routine'      # one per task or worker step: shown only when the panel has room
IMPORTANT = 'important'  # scaling, failures, retries, resets, memory returns, run start and end


def kib_text(kib):
    if kib is None:
        return 'n/a'
    if kib >= 1024 * 1024:
        return f'{kib / 1048576:.2f} GiB'
    if kib >= 1024:
        return f'{kib / 1024:.1f} MiB'
    return f'{kib:,.0f} KiB'


def bytes_text(n):
    return kib_text(n / 1024)


class Worker:
    """One worker process as the engine reported it. Retired and failed workers stay listed."""

    def __init__(self, pid, ms):
        self.pid = pid
        self.state = 'idle'        # idle, running, failed, retired, exited
        self.task = None
        self.done = 0
        self.born = ms
        self.died = None
        self.end_why = ''
        self.last = ''             # most recent event about it, in words
        self.last_ms = ms
        self.rss = None            # sampled from /proc by the dashboard (KiB)
        self.rss_self = None       # read by the worker itself, at a task boundary (KiB)
        self.touched = self.capacity = self.advised = None
        self.start_at = None       # index of its +1 in RunState.deltas, so an earlier start can fix it

    @property
    def alive(self):
        return self.state in ('idle', 'running')


class RunState:
    def __init__(self, plan):
        self.plan = plan
        self.started = self.finished = False
        self.ok = None
        self.t0 = None             # engine clock (ns) of run_start
        self.t1_ms = None
        self.end_ms = None         # the engine's own measurement of the run, from run_end
        self.error = ''
        self.checksum = None
        self.total = 0
        self.model = ''
        self.max_workers = 0
        self.done = 0
        self.children = 0          # processes created (cumulative figure sent by the engine)
        self.released = 0
        self.sock = self.shm = 0   # input bytes handed over, by route (cumulative)
        self.workers = {}
        self.alive = 0
        self.peak_alive = 0
        self.deltas = []           # (engine ms, +1 or -1) per worker start/exit, in arrival order
        self.results = {}          # task id -> result, as the engine accepted it
        self.task_rss = {}         # task id -> RSS the worker read just before running it
        self.failures = collections.Counter()
        self.retries = self.recovered = self.replacements = 0
        self.recover_ms = []
        self.exhausted = False
        self.reclaim_ok = self.reclaim_fail = 0
        self.reclaim_advised_kib = 0
        self.reset_ok = self.reset_fail = 0
        self.scale_log = []
        self.state_rows = []
        # Two bounded histories, so a flood of per-task events cannot push out the important ones.
        self.history = collections.deque(maxlen=300)        # everything
        self.important = collections.deque(maxlen=300)      # scaling, failures, resets, memory
        self.hidden_routine = 0
        self.window = collections.deque()      # (ms, done) for the current rate
        self.samples = []                      # (ms, pss_kib, rss_kib, done, processes)
        self.csv = None                        # the benchmark's own final row, if there is one
        self.now_ms = 0.0
        self.last_event_ms = 0.0
        self.seq_count, self.seq_first, self.seq_last = 0, None, -1   # to find lost events
        self.reasons = []          # why this run's figures are incomplete or were corrected
        self.key = collections.deque(maxlen=200)   # (ms, text) of failures, recoveries, resets
        self.sink = None           # optional callback for plain-text mode
        self.printed = 0
        self.lost = 0              # events the engine reported as dropped

    # ----- derived figures
    def busy(self):
        return sum(1 for w in self.workers.values() if w.state == 'running')

    def idle(self):
        return sum(1 for w in self.workers.values() if w.state == 'idle')

    def elapsed_ms(self, now_ns=None):
        if self.t1_ms is not None:
            return self.t1_ms
        if self.t0 is None:
            return 0.0
        return ((now_ns if now_ns is not None else self.t0 + self.last_event_ms * 1e6) - self.t0) / 1e6

    def wall_ms(self):
        """The final elapsed time: the benchmark's own measurement, else the engine's."""
        if self.csv:
            return float(self.csv['wall_ms'])
        return self.end_ms

    def rate(self):
        """Tasks completed per second over the last second of events, or None if too short."""
        if len(self.window) < 2:
            return None
        (t_a, d_a), (t_b, d_b) = self.window[0], self.window[-1]
        return (d_b - d_a) * 1000.0 / (t_b - t_a) if t_b - t_a >= 150 else None

    def mean_workers(self):
        """Time-weighted average of live workers, from the worker start and exit events."""
        if self.incomplete:   # a missing start or exit event would make the average wrong
            return None
        end = self.t1_ms if self.t1_ms is not None else self.now_ms
        if end <= 0:
            return None
        # Events from different processes can arrive slightly out of order, so integrate in
        # timestamp order (the engine's own monotonic clock), not arrival order.
        area, last_t, n = 0.0, 0.0, 0
        for t, delta in sorted(self.deltas):
            t = min(max(t, 0.0), end)
            area += n * (t - last_t)
            last_t, n = t, n + delta
        area += n * (end - last_t)
        return area / end

    def missing(self):
        """Events lost inside this run, found from gaps in the sequence numbers."""
        if self.seq_first is None:
            return 0
        return max(self.seq_last - self.seq_first + 1 - self.seq_count, 0)

    @property
    def incomplete(self):
        """True if events are known or suspected to be missing, so that worker states and the
        average worker count cannot be reconstructed with confidence."""
        return bool(self.reasons) or self.missing() > 0

    def reconcile(self, row, engine_dropped):
        """After the process has ended: replace counters with the benchmark's own totals, which are
        authoritative, and record why the event-based figures can be wrong."""
        if engine_dropped:
            self.reasons.append(f'the engine dropped {engine_dropped:,} events')
        if self.missing():
            self.reasons.append(f'{self.missing():,} events are missing from the sequence')
        if not row:
            return
        truth = {'done': int(row['completed']), 'children': int(row['processes']),
                 'sock': int(row['socket_payload_bytes']), 'shm': int(row['shm_payload_bytes'])}
        fixed = [f'{k} {getattr(self, k):,} -> {v:,}' for k, v in truth.items() if getattr(self, k) != v]
        for k, v in truth.items():
            setattr(self, k, v)
        if fixed:
            self.reasons.append('counters corrected from the benchmark totals (' + ', '.join(fixed) + ')')
        if not self.finished:   # run_end was lost: the benchmark's totals tell how it ended
            self.finished, self.ok = True, True
            self.end_ms = self.t1_ms = float(row['wall_ms'])
            self.checksum = row['checksum']
            self.reasons.append('run_end event was lost; end of run taken from the benchmark')

    def finalize_unknown(self, engine_dropped):
        """A tool run whose process has ended but whose run_end never arrived: its outcome is unknown."""
        if engine_dropped and not self.reasons:
            self.reasons.append(f'the engine dropped {engine_dropped:,} events (not attributable to one run)')
        if self.missing() and not any('missing' in r for r in self.reasons):
            self.reasons.append(f'{self.missing():,} events are missing from the sequence')
        if self.started and not self.finished:
            self.finished, self.ok = True, None
            self.reasons.append('run_end event was lost: the final result of this run is unknown')

    def memory_now(self):
        return self.samples[-1][1] if self.samples else None

    def memory_peak(self):
        return max((s[1] for s in self.samples), default=None)

    def memory_at(self, fraction, width=0.1):
        """Mean sampled PSS (KiB) while the run had completed about `fraction` of its tasks."""
        if not self.total:
            return None
        pick = [s[1] for s in self.samples if abs(s[3] / self.total - fraction) <= width]
        return sum(pick) / len(pick) if pick else None

    def task_results_match(self, other):
        """None if either run is missing task results (events were dropped), else True/False."""
        if len(self.results) != self.total or len(other.results) != other.total:
            return None
        return self.results == other.results

    # ----- event handling
    def worker(self, pid, ms):
        w = self.workers.get(pid)
        if w is None:                      # its start event was lost: still show what we know
            w = self.workers[pid] = Worker(pid, ms)
            w.start_at = self._count(ms, +1)
        return w

    def _count(self, ms, delta):
        self.alive += delta
        self.peak_alive = max(self.peak_alive, self.alive)
        self.deltas.append((ms, delta))
        return len(self.deltas) - 1

    def note(self, ms, kind, text, key=False):
        if key:
            self.key.append((ms, text))
        if kind == ROUTINE:
            self.hidden_routine += 1
        self.history.append((ms, kind, text))
        if kind == IMPORTANT:
            self.important.append((ms, kind, text))
        if self.sink:
            self.sink(self, ms, kind, text)

    def apply(self, e):
        """Updates the state from one event; returns nothing. Unknown events are ignored."""
        ev, ms = e['ev'], (e['t'] - self.t0) / 1e6 if self.t0 else 0.0
        self.seq_count += 1
        self.seq_last = max(self.seq_last, e['n'])
        self.now_ms = self.last_event_ms = max(self.now_ms, ms)
        pid = e.get('pid')
        handler = getattr(self, 'on_' + ev, None)
        if handler:
            handler(e, ms, pid)

    def on_run_start(self, e, ms, pid):
        self.started, self.t0, self.total = True, e['t'], e['tasks']
        self.seq_first = e['n']
        self.model, self.max_workers = e['model'], e['workers']
        self.note(0.0, IMPORTANT, f"Run started: {e['tasks']:,} tasks, {e['model']} model.", key=True)

    def on_run_end(self, e, ms, pid):
        self.finished, self.ok, self.t1_ms = True, e['ok'], ms
        for w in self.workers.values():   # a stopped run kills its remaining workers without events
            if w.alive:
                self._count(ms, -1)
                w.state, w.task, w.died = 'exited', None, ms
                w.last = 'ended with the run' if e['ok'] else 'killed when the run stopped'
        self.end_ms = e.get('ms')
        self.checksum = e.get('checksum')
        self.error = e.get('error', '')
        if e['ok']:
            self.note(ms, IMPORTANT, f"Run finished: {self.done:,} tasks in {e['ms'] / 1000:.2f} s.", key=True)
        else:
            self.note(ms, IMPORTANT, f"Run stopped by the engine: {self.error}", key=True)

    def on_arrival(self, e, ms, pid):
        new = e['released'] - self.released
        self.released = e['released']
        self.note(ms, IMPORTANT, f"{new:,} tasks arrived ({self.released:,} of {self.total:,} so far).")

    def on_worker_start(self, e, ms, pid):
        # A child's own first event can arrive before this one (it runs while the parent is still
        # emitting), in which case the worker is already known and already counted.
        w = self.workers.get(pid)
        if w is None:
            w = self.workers[pid] = Worker(pid, ms)
            w.start_at = self._count(ms, +1)
        elif ms < w.born:   # the worker's own first event came first: use the true start time
            w.born = ms
            self.deltas[w.start_at] = (ms, +1)
        self.children = max(self.children, e.get('children', 0))
        why = e['why']
        if why.endswith('per task'):
            w.last = 'new process'
            self.note(ms, ROUTINE, f"New process {pid} created ({why}).")
            return
        if why == 'replacement':
            self.replacements += 1
        words = {'initial': 'at the start of the run',
                 'demand': 'because pending work increased',
                 'replacement': 'to replace a failed worker'}
        w.last = 'started ' + words.get(why, why)
        self.note(ms, IMPORTANT, f"Worker {pid} started {words.get(why, why)}.", key=(why == 'replacement'))

    def on_worker_exit(self, e, ms, pid):
        w = self.worker(pid, ms)
        why = e['why']
        if w.alive:
            self._count(ms, -1)
        w.died, w.end_why, w.task = ms, why, None
        if why == 'failed':
            w.state, w.last = 'failed', w.last or 'failed'
            self.note(ms, IMPORTANT, f"Worker {pid} was removed and reaped after it failed.", key=True)
        elif why == 'retired':
            w.state, w.last = 'retired', 'retired: no longer needed'
            self.note(ms, IMPORTANT, f"Worker {pid} was retired because it was not needed.")
        elif why == 'shutdown':
            w.state, w.last = 'exited', 'shut down at the end'
            self.note(ms, ROUTINE, f"Worker {pid} shut down at the end of the run.")
        else:
            w.state = 'exited'
            self.note(ms, ROUTINE, f"Process {pid} exited after its one task.")

    def on_task_assign(self, e, ms, pid):
        w = self.worker(pid, ms)
        w.state, w.task = 'running', e['task']
        self.sock, self.shm = max(self.sock, e.get('sock', 0)), max(self.shm, e.get('shm', 0))
        retry = f" (retry {e['attempt']})" if e.get('attempt') else ''
        size = ''
        if e.get('bytes'):
            route = 'a socket' if e['route'] == 'socket' else 'shared memory'
            size = f", {e['bytes'] // 1024:,} KiB of input through {route}"
        w.last = f"given task {e['task']}{retry}"
        self.note(ms, ROUTINE, f"Task {e['task']}{retry} was given to worker {pid}{size}.")

    def on_task_start(self, e, ms, pid):
        w = self.worker(pid, ms)
        w.state, w.task = 'running', e['task']
        if 'rss_kib' in e:
            w.rss_self = e['rss_kib']
            self.task_rss.setdefault(e['task'], e['rss_kib'])
        self.note(ms, ROUTINE, f"Worker {pid} started running task {e['task']}.")

    def on_task_done(self, e, ms, pid):
        w = self.worker(pid, ms)
        if w.alive:
            w.state = 'idle'
        w.task, w.done = None, w.done + 1
        w.last = f"finished task {e['task']}"
        self.done = max(self.done, e['done'])
        self.results[e['task']] = e['result']
        self.window.append((ms, self.done))
        while len(self.window) > 2 and ms - self.window[0][0] > 1000:
            self.window.popleft()
        self.note(ms, ROUTINE, f"Worker {pid} completed task {e['task']} "
                               f"({self.done:,}/{self.total:,}).")

    def on_worker_idle(self, e, ms, pid):
        w = self.worker(pid, ms)
        if w.alive:
            w.state = 'idle'
        self.note(ms, ROUTINE, f"Worker {pid} is idle: no pending task.")

    def on_scale(self, e, ms, pid):
        why = {'demand': 'pending work increased', 'idle': 'workers were idle too long',
               'cpu limit': 'the CPU limit', 'memory limit': 'the memory limit',
               'replacement': 'a failed worker was replaced', 'worker failure': 'a worker failed',
               'reset failure': 'a worker could not reset'}.get(e['reason'], e['reason'])
        self.scale_log.append((ms, e['from'], e['to'], e['reason']))
        self.note(ms, IMPORTANT, f"Worker count {e['from']} -> {e['to']}: {why} "
                                 f"(demand {e['demand']}).")

    def on_fault(self, e, ms, pid):
        w = self.worker(pid, ms)
        what = 'hang (never finish)' if e['mode'] == 'hang' else 'crash (SIGSEGV)'
        w.last = f"injected {e['mode']}"
        self.note(ms, IMPORTANT, f"Injected fault: worker {pid} is about to {what} "
                                 f"while running task {e['task']}.", key=True)

    def on_failure(self, e, ms, pid):
        w = self.worker(pid, ms)
        self.failures[e['kind']] += 1
        w.state, w.task = 'failed', None
        w.last = e['kind'] + ': ' + e['why']
        task = f" while running task {e['task']}" if e['task'] >= 0 else ' while idle'
        self.note(ms, IMPORTANT, f"Failure detected: worker {pid} {e['kind']} ({e['why']}){task}.", key=True)

    def on_retry(self, e, ms, pid):
        self.retries += 1
        self.note(ms, IMPORTANT, f"Task {e['task']} was put back for retry {e['attempt']} of "
                                 f"{e['limit']}.", key=True)

    def on_recovered(self, e, ms, pid):
        self.recovered += 1
        self.recover_ms.append(e['ms'])
        self.note(ms, IMPORTANT, f"Task {e['task']} was recovered: worker {pid} completed it "
                                 f"after retry {e['attempt']}, {e['ms']:.1f} ms after the failure.", key=True)

    def on_retry_exhausted(self, e, ms, pid):
        self.exhausted = True
        self.note(ms, IMPORTANT, f"Task {e['task']} failed {e['attempts']} times and reached "
                                 f"the retry limit of {e['limit']}: the run stops, as designed.", key=True)

    def on_reclaim(self, e, ms, pid):
        w = self.worker(pid, ms)
        if e['ok']:
            self.reclaim_ok += 1
            self.reclaim_advised_kib += e['advised_kib']
        else:
            self.reclaim_fail += 1
        before = e.get('rss_before_kib')
        w.rss_self, w.touched = e['rss_kib'], e['touched_kib']
        when = 'while idle' if e['idle'] else 'after a task'
        if e['ok']:
            seen = f"; resident memory read by the worker {before:,} -> {e['rss_kib']:,} KiB" \
                if before is not None else ''
            w.last = f"returned pages ({e['reason']})"
            self.note(ms, IMPORTANT, f"Worker {pid} returned unused arena pages {when} "
                                     f"(madvise asked to drop {e['advised_kib']:,} KiB{seen}).")
        else:
            w.last = 'madvise failed'
            self.note(ms, IMPORTANT, f"Worker {pid}: the madvise call to return memory FAILED "
                                     f"{when}; the pages stay resident.")

    def on_task_end(self, e, ms, pid):
        w = self.worker(pid, ms)
        w.touched, w.capacity, w.advised = e['touched_kib'], e['capacity_kib'], e['advised_kib']
        w.rss_self = e['rss_kib']
        if e['reset'] == 'ok':
            self.reset_ok += 1
            self.note(ms, ROUTINE, f"Worker {pid} reset its state after task {e['task']}.")
        else:
            self.reset_fail += 1
            self.note(ms, IMPORTANT, f"Worker {pid} could NOT reset its state after task "
                                     f"{e['task']}; it is removed.")

    def on_state(self, e, ms, pid):
        self.state_rows.append(dict(e, ms=ms))
        b, a = e['before'], e['after']
        verdict = 'reset applied' if e['mode'] == 'reset' else 'no reset (state kept)'
        self.note(ms, IMPORTANT, f"Task {e['task']} on worker {pid}: umask {b['umask']:03o}->"
                                 f"{a['umask']:03o}, tracked fds {b['fds']}->{a['fds']}; "
                                 f"{verdict}.")
