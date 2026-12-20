#!/usr/bin/env python3
"""REACTOR live terminal dashboard. Python standard library only.

    python3 scripts/live_demo.py                      # all six scenarios, pausing between them
    python3 scripts/live_demo.py -s recycle           # one scenario (name or number; see --list)
    python3 scripts/live_demo.py --plain --no-pause   # plain text, for logs and redirected output

The dashboard starts the real engine executables (reactor_bench and the demo programs) with a
dedicated telemetry socket. Everything on screen comes from events the engine sends while it runs
(live), from /proc samples of the engine's own processes (sampled), or from totals after a run
ends (final). Nothing is simulated, replayed or slowed down. See README.md.
"""
import argparse
import csv
import datetime
import io
import json
import os
import platform
import select
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reactor_live import procs, scenarios as sc_mod, view          # noqa: E402
from reactor_live.state import RunState                            # noqa: E402

ABORT = threading.Event()


class Aborted(Exception):
    pass


def on_signal(signum, _frame):
    ABORT.set()


class Session:
    def __init__(self, args, root, build, out):
        self.args, self.root, self.build, self.out = args, root, build, out
        self.interactive = (sys.stdout.isatty() and not args.plain and
                            os.environ.get('TERM', 'dumb') != 'dumb')
        self.color = self.interactive and not args.no_color and 'NO_COLOR' not in os.environ
        self.ascii = args.ascii or 'utf' not in (sys.stdout.encoding or '').lower()
        self.screen = view.Screen(self.interactive)
        self.pause = args.pause if args.pause is not None else sys.stdin.isatty()
        self.interval = 1.0 / min(max(args.fps, 4), 10)
        self.commands = []
        self.tele_stats = (0, 0)
        self.summary = []
        self.session_start = time.monotonic()

    # ----- output helpers
    def say(self, text=''):
        if not self.interactive:
            print(text, flush=True)

    def term_size(self):
        size = shutil.get_terminal_size((100, 40))
        return size.columns, size.lines

    # ----- one process, driven live
    def launch(self, argv, base):
        tele = procs.Telemetry(self.out_dir / f'{base}.events.jsonl')
        fd = tele.child.fileno()
        proc = procs.spawn(argv, tele, self.out_dir / f'{base}.stdout.txt', self.out_dir / f'{base}.stderr.txt')
        self.commands.append({'argv': argv + ['--telemetry-fd', str(fd)], 'pid': proc.pid,
                              'started': datetime.datetime.now().isoformat(timespec='seconds')})
        return proc, tele

    def make_ctx(self, sc, runs, number, count, footer):
        ctx = SimpleNamespace(sc=sc, runs=runs, number=number, count=count, footer=footer,
                              st=view.Style(self.color), ascii=self.ascii, sample_ms=self.sample_ms(sc),
                              routine=self.routine_for(sc), now_ns=time.monotonic_ns(),
                              elapsed=time.monotonic() - self.scenario_start, focus=0,
                              tele_received=self.tele_stats[0], tele_lost=self.tele_stats[1])
        ctx.width, ctx.height = self.term_size()
        started = [i for i, r in enumerate(runs) if r.started]
        running = [i for i in started if not runs[i].finished]
        ctx.focus = running[0] if running else (started[-1] if started else 0)
        return ctx

    def sample_ms(self, sc):
        return self.args.sample_ms or sc.sample_ms or 50

    def routine_for(self, sc):
        return {'all': True, 'important': False}.get(self.args.events, sc.routine)

    def drive(self, sc, runs, proc, tele, number, count, route):
        """Runs the display loop until the engine process has ended and its events are all read."""
        self.cur = None
        next_sample = next_draw = next_plain = 0.0
        sample_every = self.sample_ms(sc) / 1000
        ended_at = None
        while True:
            if ABORT.is_set():
                raise Aborted
            for e in tele.drain():
                self.dispatch(sc, runs, e, route)
            now = time.monotonic()
            if now >= next_sample:
                self.sample(proc.pid)
                next_sample = now + sample_every
            if now >= next_draw:
                self.tele_stats = (tele.parsed, tele.lost_by_engine() if not tele.backlog() else 0)
                ctx = self.make_ctx(sc, runs, number, count, [])
                if self.interactive:
                    self.draw(ctx)
                elif now >= next_plain:
                    self.plain_status(ctx)
                    next_plain = now + self.args.plain_interval
                next_draw = now + self.interval
            if proc.poll() is not None:
                ended_at = ended_at or now
                # Events of the last workers can still be in flight: wait, bounded, for end of file.
                if (tele.finished.is_set() and not tele.backlog()) or now - ended_at > 3:
                    break
            time.sleep(0.01)
        for e in tele.drain(budget=5):
            self.dispatch(sc, runs, e, route)
        self.tele_stats = (tele.parsed, tele.lost_by_engine())
        return tele

    def draw(self, ctx):
        """Draws one frame. A drawing bug must not stop the engine run or the demonstration, so
        it is written to render_errors.txt and the frame is skipped."""
        try:
            self.screen.draw(view.frame(ctx), ctx.height)
        except Exception:   # noqa: BLE001
            import traceback
            with open(self.out / 'render_errors.txt', 'a') as f:
                f.write(traceback.format_exc() + '\n')

    def dispatch(self, sc, runs, e, route):
        if e['ev'] == 'run_start':
            run = route(e)
            if run is None:
                return
            self.cur = run
            run.sink = self.sink
            run.apply(e)
            return
        if self.cur is not None:
            self.cur.apply(e)

    def sample(self, pid):
        run = self.cur
        if run is None or not run.started or run.finished:
            return
        mem = procs.sample_tree(pid)
        if not mem:
            return
        for p, (rss, _pss) in mem.items():
            w = run.workers.get(p)
            if w is not None:
                w.rss = rss
        ms = (time.monotonic_ns() - run.t0) / 1e6
        run.samples.append((ms, sum(m[1] for m in mem.values()), sum(m[0] for m in mem.values()), run.done, len(mem)))

    # ----- plain-text mode
    def sink(self, run, ms, kind, text):
        if self.interactive or run.printed > 400:
            return
        if kind == 'important' or self.args.events == 'all':
            run.printed += 1
            print(f'  t+{ms / 1000:6.2f}s  {text}', flush=True)
            if run.printed > 400:
                print('  (further events are not printed; see events.jsonl)', flush=True)

    def plain_status(self, ctx):
        run = ctx.runs[ctx.focus]
        if not run.started:
            return
        rate = run.rate()
        mem = run.memory_now()
        print(f"[{ctx.sc.key} {ctx.elapsed:5.1f}s] {ctx.sc.plans[ctx.focus].title}: {run.done:,}/{run.total:,} tasks, "
              f"{run.children:,} processes created, {run.alive} alive ({run.busy()} busy), "
              f"{f'{rate:,.0f} tasks/s' if rate else 'rate pending'}, memory "
              f"{view.kib_text(mem) if mem else 'n/a'} (sampled)", flush=True)

    # ----- a scenario
    def run_scenario(self, sc, number, count):
        self.cur_sc = sc
        sdir = self.out_dir = self.out / f'{number:02d}-{sc.key}'
        sdir.mkdir(parents=True, exist_ok=True)
        runs = [RunState(p) for p in sc.plans]
        for r in runs:
            r.sink, r.printed = None, 0
        self.scenario_start = time.monotonic()
        self.say(f'\n=== Scenario {number}/{count}: {sc.title}\n    {sc.purpose}')
        exits = []
        survivors = []
        try:
            if sc.tool:
                proc, tele = self.launch(sc.tool, 'tool')
                pending = {p.label: r for p, r in zip(sc.plans, runs)}

                def route(e):
                    run = pending.pop(e.get('label'), None)
                    return run
                try:
                    self.drive(sc, runs, proc, tele, number, count, route)
                finally:
                    survivors += procs.stop_group(proc)
                    tele.close()
                exits.append((sc.tool[0], proc.returncode))
                dropped = self.engine_dropped(sdir / 'tool.stderr.txt')
                for r in runs:   # one process made all the runs, so a drop cannot be pinned on one
                    r.lost = max(tele.lost_by_engine(), dropped)
                    if r.started:
                        r.finalize_unknown(dropped)
                self.tele_stats = (tele.parsed, max(tele.lost_by_engine(), dropped))
            else:
                for i, plan in enumerate(sc.plans):
                    if i and self.args.pause_runs and self.pause:
                        self.wait_enter(sc, runs, number, count, f'Press Enter to start run {i + 1}: {plan.title}')
                    proc, tele = self.launch(plan.argv, f'run{i + 1}-{plan.key}')
                    run = runs[i]
                    try:
                        self.drive(sc, runs, proc, tele, number, count, lambda e, r=run: r)
                    finally:
                        survivors += procs.stop_group(proc)
                        tele.close()
                    exits.append((plan.argv[0], proc.returncode))
                    self.load_csv(run, sdir / f'run{i + 1}-{plan.key}.stdout.txt')
                    dropped = self.engine_dropped(sdir / f'run{i + 1}-{plan.key}.stderr.txt')
                    run.lost = max(tele.lost_by_engine(), dropped)
                    run.reconcile(run.csv, dropped)   # the benchmark's own totals are authoritative
                    self.tele_stats = (tele.parsed, run.lost)
        except Aborted:
            self.interrupted(sc, runs, sdir)
            raise
        return runs, exits, survivors

    @staticmethod
    def engine_dropped(path):
        """Events the engine says it dropped: its last line on stderr, written at exit. Unlike the
        sequence numbers this also counts events lost at the very end of a run."""
        try:
            for line in path.read_text().splitlines():
                if line.startswith('reactor telemetry: '):
                    return int(line.split()[2])
        except (OSError, ValueError, IndexError):
            pass
        return 0

    def load_csv(self, run, path):
        try:
            rows = list(csv.DictReader(io.StringIO(path.read_text())))
            run.csv = rows[0] if rows else None
        except OSError:
            run.csv = None

    def interrupted(self, sc, runs, sdir):
        self.screen.leave()
        print('\nInterrupted: engine processes stopped and reaped.', flush=True)
        (sdir / 'INTERRUPTED.txt').write_text('The run was interrupted with Ctrl+C; results are partial.\n')

    # ----- checks, repeat benchmarks, footer
    def checks(self, sc, runs, exits, survivors):
        out = []
        for p, r in zip(sc.plans, runs):
            if r.csv and r.finished and r.ok:
                fixed = [x for x in r.reasons if x.startswith('counters corrected')]
                out.append(('ok' if not fixed else 'warn',
                            f'{p.key}: event counters equal the benchmark totals (tasks {r.done:,}, processes '
                            f'{r.children:,})' if not fixed else f'{p.key}: {fixed[0]}'))
        for p, r in zip(sc.plans, runs):
            if r.csv and r.csv.get('mean_workers') and r.finished and r.ok:
                theirs, ours = float(r.csv['mean_workers']), r.mean_workers()
                close = ours is not None and abs(ours - theirs) <= max(0.25, 0.1 * theirs)
                out.append(('ok' if close else 'warn', f"{p.key}: average workers from events {ours:.2f} vs the engine's own "
                                                      f"time-weighted figure {theirs:.2f}"))
        bad_exit = [(a, c) for a, c in exits if c not in (0, None)]
        out.append(('ok' if not bad_exit else 'bad',
                    'every engine process exited normally' if not bad_exit else f'non-zero exit: {bad_exit}'))
        out.append(('ok' if not survivors else 'bad',
                    'no worker or zombie left after the run' if not survivors else f'workers left over: {survivors}'))
        lost = max((getattr(r, 'lost', 0) for r in runs), default=0)
        out.append(('ok' if not lost else 'bad', 'telemetry events dropped: 0' if not lost else
                    f'telemetry events DROPPED: {lost:,}. Affected runs: totals come from the benchmark, worker states '
                    f'and average workers are marked incomplete'))
        for p, r in zip(sc.plans, runs):
            for reason in r.reasons:
                out.append(('warn', f'{p.key}: incomplete: {reason}'))
        return out

    def repeat_benchmark(self, sc, runs, n):
        """Runs the baseline and optimized benchmarks n times without telemetry, alternating order."""
        plans = [p for p in sc.plans if p.argv]
        walls = {p.key: [] for p in plans}
        sums = set()
        step = 0
        for rep in range(n):
            for p in (plans if rep % 2 == 0 else plans[::-1]):
                if ABORT.is_set():
                    raise Aborted
                argv = [a for a in p.argv if a != '--latency']
                step += 1
                self.progress_line(f'Repeat benchmark without telemetry: run {step}/{n * len(plans)} ({p.key})')
                proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                                        stdin=subprocess.DEVNULL, start_new_session=True)
                try:
                    text, _ = proc.communicate(timeout=300)
                except subprocess.TimeoutExpired:
                    procs.stop_group(proc)
                    raise
                finally:
                    procs.stop_group(proc)
                row = next(csv.DictReader(io.StringIO(text)))
                walls[p.key].append(float(row['wall_ms']))
                sums.add(row['checksum'])
        lines = [('info', f'Repeat benchmark: {n} runs each, alternating order, no telemetry, no memory sampling. '
                          f'Checksums {"all equal" if len(sums) == 1 else "DIFFER"}.')]
        med = {k: statistics.median(v) for k, v in walls.items()}
        for p in plans:
            v = walls[p.key]
            lines.append(('', f'  {p.title:<34} median {med[p.key]:9.1f} ms   min {min(v):9.1f}   max {max(v):9.1f}'))
        b, o = plans[0].key, plans[1].key
        ratio = med[b] / med[o]
        lines.append(('ok' if ratio > 1.02 else 'warn' if ratio > 0.98 else 'bad',
                      f'  Median elapsed time: REACTOR {"is " + format(ratio, ".2f") + "x as fast as" if ratio >= 1 else "is slower than"} '
                      f'the baseline ({(med[o] - med[b]) / med[b] * 100:+.1f}% time). One machine, {n} runs: not universal.'))
        return lines, {k: {'ms': v, 'median': med[k]} for k, v in walls.items()}

    def progress_line(self, text):
        if self.interactive:
            width, height = self.term_size()
            sys.stdout.write(f'\x1b[{height};1H\x1b[K' + text[:width - 1])
            sys.stdout.flush()
        else:
            print(text, flush=True)

    def footer(self, sc, checks, repeat_lines, prompt):
        st = view.Style(self.color)
        out = []
        for line in sc.notes:
            out.append(st('Note: ', 'head') + line)
        for line in sc.tradeoffs:
            out.append(st('Trade-off: ', 'warn') + line)
        for kind, text in checks:
            out.append(st('check ', 'dim') + st(text, kind if kind != 'ok' else ''))
        for kind, text in repeat_lines:
            out.append(st(text, kind))
        if prompt:
            out.append(st(prompt, 'head'))
        return out

    # ----- waiting for the presenter
    def wait_enter(self, sc, runs, number, count, prompt, footer=None):
        """Waits for Enter between experiments; the engine is not running. Bounded to 10 minutes."""
        if not self.pause:
            return 'continue'
        ctx = self.make_ctx(sc, runs, number, count, (footer or []) + [prompt])
        if self.interactive:
            self.draw(ctx)
        else:
            print(prompt, flush=True)
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            if ABORT.is_set():
                raise Aborted
            ready, _, _ = select.select([sys.stdin], [], [], 0.2)
            if ready:
                line = sys.stdin.readline()
                return 'quit' if line.strip().lower() == 'q' else 'continue'
            if self.interactive and self.term_size() != (ctx.width, ctx.height):
                ctx = self.make_ctx(sc, runs, number, count, (footer or []) + [prompt])
                self.draw(ctx)
        return 'continue'

    def conclude(self, sc, runs, number, count, footer, prompt):
        """Shows the finished scenario, then waits for Enter or holds the screen briefly."""
        if self.interactive:
            if self.pause:
                return self.wait_enter(sc, runs, number, count, prompt, footer)
            ctx = self.make_ctx(sc, runs, number, count, footer)
            self.draw(ctx)
            end = time.monotonic() + self.args.hold
            while time.monotonic() < end:
                if ABORT.is_set():
                    raise Aborted
                time.sleep(0.1)
            return 'continue'
        ctx = self.make_ctx(sc, runs, number, count, footer)
        ctx.height = 400
        print('\n'.join(view.frame(ctx)), flush=True)
        return self.wait_enter(sc, runs, number, count, prompt, footer) if self.pause else 'continue'

    # ----- saving
    def save_scenario(self, sc, runs, exits, survivors, checks, repeat_data, number, count):
        sdir = self.out / f'{number:02d}-{sc.key}'
        ctx = self.make_ctx(sc, runs, number, count, [])
        ctx.st, ctx.width, ctx.height, ctx.now_ns = view.Style(False), 130, 200, time.monotonic_ns()
        text = '\n'.join(view.ANSI.sub('', line) for line in view.frame(ctx))
        (sdir / 'final_screen.txt').write_text(text + '\n')
        data = {
            'scenario': sc.key, 'title': sc.title, 'purpose': sc.purpose,
            'runs': [{'key': p.key, 'title': p.title, 'role': p.role, 'finished': r.finished, 'ok': r.ok,
                      'tasks_done': r.done, 'tasks_total': r.total, 'processes_created': r.children,
                      'wall_ms': r.wall_ms() if r.finished else None, 'checksum': (r.csv or {}).get('checksum') or r.checksum,
                      'mean_workers_from_events': r.mean_workers(), 'peak_workers': r.peak_alive,
                      'input_bytes_socket': r.sock, 'input_bytes_shared_memory': r.shm,
                      'failures': dict(r.failures), 'retries': r.retries, 'recovered': r.recovered,
                      'memory_samples': len(r.samples), 'memory_peak_pss_kib': r.memory_peak(),
                      'memory_samples_series': [[round(s[0], 1), s[1], s[2], s[3]] for s in r.samples],
                      'checkpoint_rss_kib': {str(k): v for k, v in r.task_rss.items() if k in (6, 14, 15, 22)},
                      'benchmark_row': r.csv, 'events_dropped': r.lost, 'incomplete_reasons': r.reasons, 'error': r.error}
                     for p, r in zip(sc.plans, runs)],
            'benefit': [list(row) for row in (sc_mod.benefit_rows(sc, runs) or [])],
            'correctness': [list(c) for c in sc_mod.correctness(sc, runs)],
            'checks': [list(c) for c in checks], 'exit_codes': exits, 'surviving_processes': survivors,
            'repeat': repeat_data}
        (sdir / 'result.json').write_text(json.dumps(data, indent=1))
        self.summary.append((sc, data, text))
        return data


def environment(args, build):
    def run(*cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=10).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ''
    mem = ''
    try:
        mem = next(l for l in open('/proc/meminfo') if l.startswith('MemTotal')).split(':')[1].strip()
    except (OSError, StopIteration):
        pass
    exes = {n: {'path': str(Path(build) / n), 'modified': datetime.datetime.fromtimestamp((Path(build) / n).stat().st_mtime).isoformat(timespec='seconds')}
            for n in ('reactor_bench', 'reactor_demo', 'reactor_reclaim_demo', 'reactor_recovery_demo')
            if (Path(build) / n).exists()}
    return {'date': datetime.datetime.now().isoformat(timespec='seconds'), 'kernel': platform.release(),
            'machine': platform.machine(), 'cpus': os.cpu_count(), 'mem_total': mem,
            'python': sys.version.split()[0], 'git_commit': run('git', '-C', str(Path(build).parent), 'rev-parse', '--short', 'HEAD'),
            'git_dirty': bool(run('git', '-C', str(Path(build).parent), 'status', '--porcelain')),
            'executables': exes, 'arguments': vars(args),
            'transport': 'SOCK_SEQPACKET socketpair inherited by the engine; MSG_DONTWAIT sends, drops counted',
            'memory_sampling': '/proc/<pid>/smaps_rollup (Rss, Pss) of the engine and its children; 50 ms (10 ms in scenario 5) unless --sample-ms'}


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('-s', '--scenario', default='all', help='all, or a comma list of names/numbers (see --list)')
    ap.add_argument('--list', action='store_true', help='list the scenarios and exit')
    ap.add_argument('--build', default='build', help='build directory (default: build)')
    ap.add_argument('--tasks', type=int, help='tasks per run (scenarios 1-3; default depends on scenario)')
    ap.add_argument('--size', type=int, help='task size: compute iterations, or KiB of input (scenario 2)')
    ap.add_argument('--workers', type=int, help='pool workers for scenarios 1 and 2 (default 4)')
    ap.add_argument('--max-workers', type=int, help='worker limit for scenario 3 (default 8)')
    ap.add_argument('--stages', help='scenario 3 arrivals as COUNT@MS,... (default 8@0,240@800,8@2600,240@3400)')
    ap.add_argument('--fps', type=float, default=8, help='screen refreshes per second, 4-10 (default 8)')
    ap.add_argument('--sample-ms', type=int, default=0, help='memory sampling interval in ms (default 50; 10 for scenario 5)')
    ap.add_argument('--events', choices=('auto', 'all', 'important'), default='auto',
                    help='whether the events panel lists per-task events (default: by scenario)')
    ap.add_argument('--repeat', type=int, default=0, metavar='N',
                    help='after scenarios 1-3, run baseline and REACTOR N more times without telemetry')
    ap.add_argument('--pause', dest='pause', action='store_true', default=None, help='wait for Enter between scenarios (default on a terminal)')
    ap.add_argument('--no-pause', dest='pause', action='store_false', help='run straight through')
    ap.add_argument('--pause-runs', action='store_true', help='also wait before each run within a scenario')
    ap.add_argument('--hold', type=float, default=3.0, help='seconds to show a scenario result when not pausing')
    ap.add_argument('--no-color', action='store_true')
    ap.add_argument('--ascii', action='store_true', help='ASCII bars and sparklines')
    ap.add_argument('--plain', action='store_true', help='no cursor control; print status lines (automatic when redirected)')
    ap.add_argument('--plain-interval', type=float, default=1.0, help=argparse.SUPPRESS)
    ap.add_argument('--results', default='results', help='parent directory for the new results directory')
    return ap.parse_args()


def pick(all_scenarios, text):
    if text == 'all':
        return all_scenarios
    chosen = []
    for item in text.split(','):
        item = item.strip()
        found = [s for i, s in enumerate(all_scenarios, 1) if item in (s.key, str(i))]
        if not found:
            raise SystemExit(f'unknown scenario "{item}"; use --list')
        chosen += found
    return chosen


def main():
    args = parse_args()
    root = Path(__file__).resolve().parent.parent
    build = Path(args.build) if os.path.isabs(args.build) else root / args.build
    all_scenarios = sc_mod.scenarios(str(build), args)
    if args.list:
        for i, s in enumerate(all_scenarios, 1):
            print(f'{i}  {s.key:<10} {s.title}: {s.purpose}')
        return 0
    chosen = pick(all_scenarios, args.scenario)

    needed = ['reactor_bench', 'reactor_demo', 'reactor_reclaim_demo', 'reactor_recovery_demo']
    missing = [n for n in needed if not (build / n).is_file()]
    if missing:
        print(f'error: missing in {build}: {", ".join(missing)}\nBuild first:\n'
              f'  cmake -S {root} -B {build} -G Ninja -DCMAKE_BUILD_TYPE=Release\n  cmake --build {build}', file=sys.stderr)
        return 1
    help_text = subprocess.run([str(build / 'reactor_bench'), '--help'], capture_output=True, text=True).stdout
    if '--telemetry-fd' not in help_text:
        print(f'error: {build}/reactor_bench was built before telemetry existed. Rebuild:\n  cmake --build {build}', file=sys.stderr)
        return 1

    stamp = datetime.datetime.now().strftime('%Y%m%d-%H%M%S')
    parent = Path(args.results) if os.path.isabs(args.results) else root / args.results
    out, n = parent / f'live-{stamp}', 1
    while out.exists():   # two runs in the same second must not share a directory
        n += 1
        out = parent / f'live-{stamp}-{n}'
    out.mkdir(parents=True)
    session = Session(args, root, str(build), out)
    (out / 'environment.json').write_text(json.dumps(environment(args, build), indent=1))

    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, on_signal)
    sys.setswitchinterval(0.001)   # lets the telemetry thread run promptly while the screen redraws
    status = 0
    try:
        session.screen.enter()
        for number, sc in enumerate(chosen, 1):
            runs, exits, survivors = session.run_scenario(sc, number, len(chosen))
            checks = session.checks(sc, runs, exits, survivors)
            repeat_lines, repeat_data = [], None
            if args.repeat and sc.repeat:
                repeat_lines, repeat_data = session.repeat_benchmark(sc, runs, args.repeat)
            last = number == len(chosen)
            prompt = 'Done. Press Enter to see the summary.' if last else 'Press Enter for the next scenario (q to quit).'
            footer = session.footer(sc, checks, repeat_lines, '')
            session.save_scenario(sc, runs, exits, survivors, checks, repeat_data, number, len(chosen))
            if session.conclude(sc, runs, number, len(chosen), footer, prompt) == 'quit':
                break
    except Aborted:
        status = 130
    finally:
        session.screen.leave()
    write_summary(session, out)
    print(f'\nResults saved in {out}', flush=True)
    return status


def write_summary(session, out):
    lines = ['REACTOR live demonstration summary', '=' * 34, '',
             'Values are demonstration measurements from instrumented runs unless marked as a repeat benchmark.', '']
    for sc, data, _ in session.summary:
        lines += [f'## {sc.title}', sc.purpose, '']
        for r in data['runs']:
            wall = f"{r['wall_ms'] / 1000:.2f} s" if r['wall_ms'] else 'not finished'
            lines.append(f"  {r['title']:<32} {r['tasks_done']:>7,}/{r['tasks_total']:<7,} tasks  {wall:>10}  "
                         f"{r['processes_created']:>6,} processes")
        for row in data['benefit']:
            lines.append(f'  benefit: {row[0]}: baseline {row[1]}, REACTOR {row[2]}, {row[3]}')
        for kind, text in data['correctness']:
            lines.append(f'  correctness: {text}')
        for kind, text in data['checks']:
            lines.append(f'  check: {text}')
        for kind, text in (data['repeat'] and []) or []:
            lines.append(text)
        lines.append('')
    (out / 'summary.txt').write_text('\n'.join(lines))
    (out / 'commands.json').write_text(json.dumps(session.commands, indent=1))
    print('\n'.join(lines))


if __name__ == '__main__':
    sys.exit(main())
