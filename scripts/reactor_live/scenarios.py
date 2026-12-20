"""The six demonstrations: what to run, which metrics apply, and how benefits are computed.

Benefits are computed only from finished, equivalent runs. While a run is still going the dashboard
shows progress and current rates, never a speed-up.
"""
import os
from dataclasses import dataclass, field

from .state import bytes_text, kib_text

SPARK = '▁▂▃▄▅▆▇█'
SPARK_ASCII = '_.-=+*#@'


@dataclass
class Plan:
    """One run of a scenario: a column of the comparison table."""
    key: str
    title: str                 # column heading
    role: str                  # baseline, optimized, reference or variant
    argv: list = field(default_factory=list)   # a benchmark process of its own; empty for a tool run
    label: str = ''            # for a tool run: the label its run_start event carries
    na: tuple = ()             # rows that do not apply to this run


@dataclass
class Scenario:
    key: str
    title: str
    purpose: str
    plans: list
    rows: list                 # row ids of the comparison table
    tool: list = field(default_factory=list)   # a demonstration program that makes all the runs
    routine: bool = True       # list per-task events in the recent-events panel
    notes: list = field(default_factory=list)  # plain-English explanation shown at the end
    tradeoffs: list = field(default_factory=list)
    repeat: bool = False       # offers the optional repeated benchmark without telemetry
    extra: str = ''            # a scenario-specific panel: state, checkpoints
    sample_ms: int = 0         # memory sampling interval for this scenario; 0 = the global default


ROW_LABELS = {
    'status': 'Status', 'tasks': 'Tasks completed / total', 'elapsed': 'Elapsed time',
    'rate': 'Completed tasks per second', 'created': 'Processes created',
    'alive': 'Workers alive now', 'busy': 'Busy workers', 'idle': 'Idle workers',
    'avg': 'Average workers (time-weighted)', 'mem': 'Sampled memory (PSS)',
    'trend': 'Memory over time (sampled)', 'sock': 'Input sent through sockets',
    'shm': 'Input in shared memory', 'arrived': 'Tasks arrived / total',
    'demand': 'Demand (arrived, not done)', 'scaling': 'Workers started / retired',
    'p95': 'Task latency p95 (final)', 'pids': 'PIDs used / max tasks per PID',
    'reclaims': 'Memory return calls (ok/failed)', 'advised': 'Asked to drop (madvise)',
    'rss': 'Resident memory (self-read)', 'touched': 'Arena touched (estimate)',
    'capacity': 'Arena virtual capacity', 'resets': 'State resets (ok / failed)',
    'leftover': 'Tasks that found leftover state', 'failures': 'Worker failures detected',
    'retries': 'Tasks retried', 'recovered': 'Tasks recovered', 'replaced': 'Replacement workers',
    'outcome': 'Result vs reference',
}


def secs(ms):
    if ms is None:
        return '–'
    return f'{ms / 1000:.2f} s' if ms >= 1000 else f'{ms:.1f} ms'


def scenarios(build, o):
    """The scenario list. `o` holds the user's workload options (None means the default)."""
    bench = os.path.join(build, 'reactor_bench')
    workers = str(o.workers or 4)
    cap = str(o.max_workers or 8)

    def run(model, *rest):
        return [bench, '--model', model, '--reps', '1', '--warmup', '0', '--csv', *rest]

    tasks = str(o.tasks or 24000)
    size = str(o.size or 40000)
    recycle = Scenario(
        'recycle', 'Process recycling',
        'Run identical tasks in a new process each time, or in the same few workers again and again.',
        [Plan('fork', 'Baseline: fork per task', 'baseline',
              run('fork', '--workload', 'compute', '--tasks', tasks, '--size', size, '--workers', workers)),
         Plan('pool', 'REACTOR: persistent pool', 'optimized',
              run('pool', '--workload', 'compute', '--tasks', tasks, '--size', size, '--workers', workers))],
        ['status', 'tasks', 'elapsed', 'rate', 'created', 'alive', 'busy', 'idle', 'pids', 'mem', 'trend'],
        routine=True, repeat=True,
        notes=['A pool worker keeps its process, so creating it is paid once, not once per task.',
               'The tasks here are very small on purpose. For long tasks, process creation is a '
               'small part of the time and the gap shrinks (see README.md).'],
        tradeoffs=['A pool keeps its workers (and their memory) for the whole run. Sampled memory can '
                   'therefore be higher than fork-per-task, whose short-lived children are easy to miss.'])

    transfer = Scenario(
        'transfer', 'Shared-memory transfer',
        'Hand each task a large input through a socket, or write it once where the worker can read it.',
        [Plan('pool', 'Baseline: socket pool', 'baseline',
              run('pool', '--workload', 'data', '--tasks', str(o.tasks or 6000), '--size',
                  str(o.size or 2048), '--workers', workers), na=('shm',)),
         Plan('shm', 'REACTOR: shared memory', 'optimized',
              run('shm', '--workload', 'data', '--tasks', str(o.tasks or 6000), '--size',
                  str(o.size or 2048), '--workers', workers), na=('sock',))],
        ['status', 'tasks', 'elapsed', 'rate', 'sock', 'shm', 'created', 'alive', 'busy', 'mem'],
        routine=True, repeat=True,
        notes=['Shared memory removes the payload copy through the kernel socket. It does not remove '
               'every memory operation: the coordinator still writes the input and the worker still '
               'reads it.',
               'The byte counters are bytes the program handed to send() or wrote into a slot, '
               'not hardware memory traffic.'])

    stages = o.stages or '8@0,240@800,8@2600,240@3400'
    scaling = Scenario(
        'scaling', 'Adaptive worker scaling',
        'Follow real bursts and quiet periods: keep fewer idle workers than a fixed pool.',
        [Plan('fixed', f'Baseline: fixed {cap} workers', 'baseline',
              run('shm', '--workload', 'compute', '--size', str(o.size or 400000), '--stages', stages,
                  '--workers', cap, '--latency')),
         Plan('adaptive', f'REACTOR: adaptive (max {cap})', 'optimized',
              run('adaptive', '--workload', 'compute', '--size', str(o.size or 400000), '--stages',
                  stages, '--max-workers', cap, '--latency'))],
        ['status', 'tasks', 'arrived', 'demand', 'alive', 'busy', 'idle', 'avg', 'scaling', 'created',
         'elapsed', 'p95', 'mem'],
        routine=False, repeat=True,
        notes=[f'Both runs get the same task arrivals ({stages}: COUNT@MS) and the same limit of '
               f'{cap} workers.',
               'Elapsed time is mostly set by the arrival schedule, so it is expected to be similar.'],
        tradeoffs=['Fewer idle workers can mean new processes must be created when the next burst '
                   'arrives, which can raise latency and the number of processes created.'])

    reset = Scenario(
        'reset', 'State reset',
        'A reused worker is cleaned after each task, so one task cannot leak state into the next.',
        [Plan('fresh', 'Reference: fresh', 'reference', label='fresh', na=('resets',)),
         Plan('noreset', 'Baseline: no reset', 'baseline', label='noreset', na=('resets',)),
         Plan('reset', 'REACTOR: reset', 'optimized', label='reset')],
        ['status', 'tasks', 'created', 'elapsed', 'pids', 'resets', 'leftover'],
        tool=[os.path.join(build, 'reactor_demo')], extra='state',
        notes=['Reset restores what REACTOR tracks: descriptors the task registered, the working '
               'directory, the signal mask, the umask and the memory arena.',
               'It is not a restore of arbitrary process state and not a security sandbox. These '
               'tasks cooperate by reporting what they open.',
               'Each task takes microseconds, so the run ends between two screen refreshes. The table '
               'is the real recorded events, not a replay.'])

    reclaim = Scenario(
        'reclaim', 'Adaptive memory reclamation',
        'One worker does large work, small work, idles, then large work again: when should it '
        'return unused memory?',
        [Plan('fresh', 'Reference: fork', 'reference', label='fresh',
              na=('reclaims', 'advised', 'touched', 'capacity', 'rss')),
         Plan('retain', 'Baseline: retain', 'baseline', label='retain'),
         Plan('immediate', 'Immediate', 'variant', label='immediate'),
         Plan('adaptive', 'REACTOR: adaptive', 'optimized', label='adaptive')],
        ['status', 'tasks', 'elapsed', 'pids', 'reclaims', 'advised', 'touched', 'capacity', 'rss',
         'mem', 'trend'],
        tool=[os.path.join(build, 'reactor_reclaim_demo')], extra='checkpoints', sample_ms=10,
        tradeoffs=['Returned pages must be faulted in again when demand comes back (second burst), which '
                   'costs page faults. Immediate pays that after every task; adaptive waits for demand to fall.'],
        notes=['Four different numbers are shown: arena virtual capacity (address space, not RAM), '
               'the estimated touched memory, the bytes madvise() was asked to drop, and the resident '
               'memory actually observed. Only the last one says what the kernel gave back.',
               'Brief peaks between samples can be missed; the worker also reads its own resident '
               'size at task boundaries (checkpoint table).',
               'Sampled memory is PSS (shared pages split between processes); the worker reads its '
               'own RSS, so the two differ by the shared library pages.'])

    recovery = Scenario(
        'recovery', 'Failure recovery',
        'Kill a worker for real (crash, then hang) and see the run still finish with correct results.',
        [Plan('reference', 'Reference: none', 'reference', label='reference', na=('outcome',)),
         Plan('crash', 'Crash once', 'optimized', label='crash'),
         Plan('hang', 'Hang once', 'optimized', label='hang'),
         Plan('exhausted', 'Crash always', 'variant', label='exhausted')],
        ['status', 'tasks', 'created', 'elapsed', 'failures', 'retries', 'recovered', 'replaced',
         'outcome'],
        tool=[os.path.join(build, 'reactor_recovery_demo')], extra='timeline',
        notes=['Recovery runs a failed task again, so it is meant for repeatable tasks only.',
               'The last run is supposed to stop: a task that fails on every attempt must end the '
               'run after the retry limit instead of looping forever.',
               'The hang run waits for the real 1 second task timeout; nothing is slowed artificially.'])
    return [recycle, transfer, scaling, reset, reclaim, recovery]


# ----- table cells

def spark_text(samples, width, ascii_only=False, vmax=None):
    """One character per time bucket (the highest sample in it). All runs of a row share the same
    zero-based scale `vmax`, so bars can be compared across columns."""
    if not samples or width < 2:
        return ''
    chars = SPARK_ASCII if ascii_only else SPARK
    values = [s[1] for s in samples]
    buckets = []
    for i in range(min(width, len(values))):
        a, b = i * len(values) // min(width, len(values)), (i + 1) * len(values) // min(width, len(values))
        part = values[a:max(b, a + 1)]
        buckets.append(max(part))
    top = max(vmax or max(buckets), 1)
    return ''.join(chars[min(int(v / top * (len(chars) - 1) + 0.5), len(chars) - 1)] for v in buckets)


def leftover(run):
    """Tasks whose result shows state an earlier task left behind (the State workload's low bits)."""
    return sum(1 for r in run.results.values() if int(r, 16) & 0xffff)


def cell(row, run, plan, now_ns, ascii_only=False, width=20, ref=None, vmax=None):
    """(text, style) for one metric of one run. Style: ok, warn, bad, dim or ''."""
    if row in plan.na:
        return 'N/A', 'dim'
    if not run.started:
        return ('waiting', 'dim') if row == 'status' else ('', 'dim')
    fin = run.finished
    if row == 'status':
        if not fin:
            return ('running (events lost)' if run.incomplete else 'running (live)'), 'warn'
        if run.ok is None:
            return 'result unknown', 'bad'
        if run.incomplete:
            return 'final, incomplete', 'warn'
        if run.exhausted:
            return 'stopped as designed', 'warn'
        return ('finished (final)', 'ok') if run.ok else ('FAILED', 'bad')
    if row == 'tasks':
        return f'{run.done:,} / {run.total:,}', ''
    if row == 'elapsed':
        return (secs(run.wall_ms()) if fin else secs(run.elapsed_ms(now_ns))), ''
    if row == 'rate':
        wall = run.wall_ms()
        if fin:
            return (f'{run.done * 1000 / wall:,.0f} /s' if wall else '–'), ''
        rate = run.rate()
        return (f'{rate:,.0f} /s now' if rate is not None else 'measuring'), ''
    if row == 'created':
        return f'{run.children:,}', ''
    if row in ('alive', 'busy', 'idle', 'pids') and run.incomplete:
        return 'incomplete', 'warn'    # states are rebuilt from events, and some are missing
    if row == 'alive':
        return (f'peak {run.peak_alive}' if fin else str(run.alive)), ''
    if row == 'busy':
        return ('–' if fin else str(run.busy())), ''
    if row == 'idle':
        return ('–' if fin else str(run.idle())), ''
    if row == 'avg':
        avg = run.mean_workers()
        if avg is None:
            return ('incomplete (events lost)' if run.incomplete else '–'), 'warn'
        return (f'{avg:.2f}' if fin else f'{avg:.2f} so far'), ''
    if row == 'mem':
        if not run.samples:
            return 'not measured', 'dim'
        return (f'peak {kib_text(run.memory_peak())}' if fin else kib_text(run.memory_now())), ''
    if row == 'trend':
        return (spark_text(run.samples, width, ascii_only, vmax) or 'not measured'), ''
    if row == 'sock':
        return bytes_text(run.sock), ''
    if row == 'shm':
        return bytes_text(run.shm), ''
    if row == 'arrived':
        return f'{run.released:,} / {run.total:,}', ''
    if row == 'demand':
        return ('–' if fin else f'{run.released - run.done:,}'), ''
    if row == 'scaling':
        retired = sum(1 for w in run.workers.values() if w.end_why == 'retired')
        return f'{run.children} / {retired}', ''
    if row == 'p95':
        if run.csv and run.csv.get('lat_p95_us'):
            return f"{float(run.csv['lat_p95_us']) / 1000:.1f} ms", ''
        return ('not measured' if fin else 'at the end'), 'dim'
    if row == 'pids':
        if not run.workers:
            return '0', ''
        return f'{len(run.workers):,} / {max(w.done for w in run.workers.values()):,}', ''
    if row == 'reclaims':
        pol = run.plan.key
        if pol == 'retain':
            return f'{run.reclaim_ok} / {run.reclaim_fail} (never reclaims)', ''
        return f'{run.reclaim_ok} / {run.reclaim_fail}', 'bad' if run.reclaim_fail else ''
    if row == 'advised':
        return kib_text(run.reclaim_advised_kib), ''
    if row == 'rss':
        live = [w.rss_self for w in run.workers.values() if w.rss_self is not None]
        return (kib_text(live[-1]) if live else 'not reported'), ''
    if row == 'touched':
        live = [w.touched for w in run.workers.values() if w.touched is not None]
        return (kib_text(sum(live)) if live else 'not reported'), ''
    if row == 'capacity':
        live = [w.capacity for w in run.workers.values() if w.capacity is not None]
        return (kib_text(sum(live)) if live else 'not reported'), ''
    if row == 'resets':
        return f'{run.reset_ok} / {run.reset_fail}', 'bad' if run.reset_fail else ''
    if row == 'leftover':
        n = leftover(run)
        return f'{n} of {run.done}', 'bad' if n else 'ok'
    if row == 'failures':
        kinds = ', '.join(f'{n} {k}' for k, n in run.failures.items())
        return (f'{sum(run.failures.values())} ({kinds})' if kinds else '0'), ''
    if row == 'retries':
        return str(run.retries), ''
    if row == 'recovered':
        return str(run.recovered), ''
    if row == 'replaced':
        return str(run.replacements), ''
    if row == 'outcome':
        if not fin:
            return 'pending', 'dim'
        if run.exhausted:
            return 'stopped, as designed', 'warn'
        same = ref is not None and ref.finished and (ref.checksum == run.checksum)
        return ('identical to reference' if same else 'DIFFERS'), ('ok' if same else 'bad')
    return '', ''


# ----- measured benefit

def change(b, o, fmt, lower_better=True):
    """(baseline text, optimized text, difference text, verdict) for two measured numbers."""
    if b is None or o is None:
        return 'not measured', 'not measured', '', 'none'
    if b == 0:
        return fmt(b), fmt(o), 'n/a (baseline is 0)', 'none'
    pct = (o - b) / b * 100
    if abs(pct) < 2:
        verdict, word = 'same', 'about the same'
    else:
        good = (pct < 0) == lower_better
        verdict = 'better' if good else 'worse'
        word = f'{abs(pct):.1f}% {"lower" if pct < 0 else "higher"}'
    return fmt(b), fmt(o), word, verdict


def benefit_rows(sc, runs):
    """Rows of the measured benefit table, only from finished runs of the same workload."""
    rows = []
    by = {p.key: r for p, r in zip(sc.plans, runs)}
    plans = {p.key: p for p in sc.plans}

    def add(name, b, o, fmt, lower=True):
        rows.append((name, *change(b, o, fmt, lower)))

    def count(x):
        return f'{x:,.0f}'

    def f2(x):
        return f'{x:.2f}'

    if sc.key in ('recycle', 'transfer', 'scaling'):
        b, o = runs[0], runs[1]
        if not (b.finished and o.finished and b.ok and o.ok):
            return None
        if sc.key == 'recycle':
            add('Processes created', b.children, o.children, count)
        if sc.key == 'transfer':
            add('Input sent through sockets (MiB)', b.sock / 1048576, o.sock / 1048576, lambda x: f'{x:,.0f}')
            add('Input written to shared memory (MiB)', b.shm / 1048576, o.shm / 1048576, lambda x: f'{x:,.0f}')
        if sc.key == 'scaling':
            add('Average workers (time-weighted, from events)', b.mean_workers(), o.mean_workers(), f2)
            add('Processes created', b.children, o.children, count)
            if b.csv and o.csv and b.csv.get('lat_p95_us') and o.csv.get('lat_p95_us'):
                add('Task latency p95 (ms)', float(b.csv['lat_p95_us']) / 1000,
                    float(o.csv['lat_p95_us']) / 1000, lambda x: f'{x:.1f}')
        for name, frac in (('Memory while 50% of tasks were done (mean sample, MiB)', 0.5),):
            mb, mo = b.memory_at(frac), o.memory_at(frac)
            add(name, mb and mb / 1024, mo and mo / 1024, lambda x: f'{x:.1f}')
        add('Elapsed time (s) - instrumented demo run', b.wall_ms() / 1000, o.wall_ms() / 1000, f2)
        add('Completed tasks per second', b.done * 1000 / b.wall_ms(), o.done * 1000 / o.wall_ms(),
            count, lower=False)
        return rows

    if sc.key == 'reset':
        if not all(r.finished for r in runs):
            return None
        rows.append(('Tasks that found leftover state', *change(leftover(by['noreset']), leftover(by['reset']), count)))
        rows.append(('Processes created', *change(by['fresh'].children, by['reset'].children, count)))
        return rows

    if sc.key == 'reclaim':
        if not all(r.finished for r in runs):
            return None
        for name, task in (('Resident memory after the small tasks (KiB)', 14),
                           ('Resident memory after the idle gap (KiB)', 15),
                           ('Resident memory after the second burst (KiB)', 22)):
            rows.append((name, *change(by['retain'].task_rss.get(task), by['adaptive'].task_rss.get(task), count)))
        rows.append(('Memory return calls', *change(by['retain'].reclaim_ok, by['adaptive'].reclaim_ok, count)))
        rows.append(('Elapsed time (s)', *change(by['retain'].wall_ms() / 1000, by['adaptive'].wall_ms() / 1000, f2)))
        return rows

    if sc.key == 'recovery':
        ref = by['reference']
        if not all(r.finished for r in runs):
            return None
        for key in ('crash', 'hang'):
            r = by[key]
            ms = f'{sum(r.recover_ms) / len(r.recover_ms):.0f} ms' if r.recover_ms else 'n/a'
            rows.append((f'{plans[key].title}: tasks done', f'{ref.done} (reference)', f'{r.done} / {r.total}',
                         f'{sum(r.failures.values())} failure, {r.retries} retry, recovered in {ms}',
                         'better' if r.done == r.total else 'worse'))
        r = by['exhausted']
        rows.append(('Crash on every attempt', 'expected: stop', 'stopped' if r.exhausted else 'did not stop',
                     f'{r.done} of {r.total} tasks done before the stop', 'better' if r.exhausted else 'worse'))
        return rows
    return None


def correctness(sc, runs):
    """Lines (status, text). Nothing says PASS before every run it depends on has finished."""
    by = {p.key: r for p, r in zip(sc.plans, runs)}

    def digest(r):
        return (r.csv or {}).get('checksum') or r.checksum

    pending = [p.title for p, r in zip(sc.plans, runs) if not r.finished]
    if pending:
        return [('pending', 'Result verification pending.')]
    lost = [p.title for p, r in zip(sc.plans, runs) if r.ok is None]
    if lost:
        return [('bad', 'Cannot verify: the final result of ' + ', '.join(lost) + ' was lost with dropped events.')]
    if any(not r.ok and not (sc.key == 'recovery' and r.exhausted) for r in runs):
        return [('bad', 'A run failed: results cannot be compared.')]

    def compare(a, b, what):
        da, db = digest(a), digest(b)
        same = da == db
        tasks = a.task_results_match(b)
        detail = (f'all {a.total:,} task results identical' if tasks else
                  'per-task results differ' if tasks is False else
                  'per-task events were dropped, so only the checksum was compared')
        status = 'ok' if same and tasks is not False else 'bad'
        return (status, f'{what}: {"MATCH" if status == "ok" else "MISMATCH"} - checksum {da} vs {db}; {detail}.')

    if sc.key in ('recycle', 'transfer', 'scaling'):
        return [compare(runs[0], runs[1], 'Baseline vs REACTOR')]
    if sc.key == 'reset':
        out = [compare(by['fresh'], by['reset'], 'Reset worker vs fresh processes')]
        same = digest(by['fresh']) == digest(by['noreset'])
        out.append(('info' if not same else 'bad',
                    'Reused worker without reset: results ' +
                    ('DIFFER from fresh processes, because earlier tasks leaked state. This is the problem '
                     'that reset prevents.' if not same else 'happen to match.')))
        return out
    if sc.key == 'reclaim':
        return [compare(by['fresh'], by[k], f'{k} vs fresh processes') for k in ('retain', 'immediate', 'adaptive')]
    if sc.key == 'recovery':
        out = [compare(by['reference'], by[k], f'{k} run vs failure-free reference') for k in ('crash', 'hang')]
        ex = by['exhausted']
        out.append(('ok' if ex.exhausted else 'bad',
                    'Retry exhaustion: the run stopped after the retry limit, as designed; no result is claimed.'
                    if ex.exhausted else 'Retry exhaustion did NOT stop the run.'))
        return out
    return []


def outcome_lines(sc, runs):
    """A short plain summary of what happened in each finished run (for the scenarios that end
    too quickly to watch). Every figure comes from the run's events."""
    out = []
    ref = runs[0]
    for p, r in zip(sc.plans, runs):
        if not r.finished:
            continue
        if r.ok is None:
            out.append(f'{p.title}: the final result was lost (events dropped).')
        elif sc.key == 'recovery':
            fails = sum(r.failures.values())
            what = ', '.join(f'{n} {k}' for k, n in r.failures.items()) or 'none'
            tail = ('stopped after the retry limit, as designed' if r.exhausted else
                    f'all {r.done}/{r.total} tasks done' + (', result identical to the reference'
                                                           if r.checksum == ref.checksum and r is not ref else ''))
            rec = f', recovered {r.recovered} in {sum(r.recover_ms) / len(r.recover_ms):.1f} ms' if r.recover_ms else ''
            out.append(f'{p.title}: failures {fails} ({what}), retries {r.retries}{rec}; {tail}.')
        elif sc.key == 'reset':
            out.append(f'{p.title}: {len(r.workers)} PID(s) ran {r.done} tasks; {leftover(r)} task(s) found leftover state; '
                       f'{r.reset_ok} reset(s) done.')
    return out
