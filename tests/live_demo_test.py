#!/usr/bin/env python3
"""Tests of the telemetry and the live dashboard, against the real built engine.

    REACTOR_BUILD=build python3 tests/live_demo_test.py       (CTest runs it as live.dashboard)

Python standard library only. Each test starts real processes; none sleeps to wait for the engine.
"""
import collections
import csv
import io
import json
import os
import pty
import select
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import termios
import time
import unittest
import fcntl
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BUILD = Path(os.environ.get('REACTOR_BUILD', ROOT / 'build')).resolve()
sys.path.insert(0, str(ROOT / 'scripts'))
from reactor_live import procs, scenarios as sc_mod             # noqa: E402
from reactor_live.state import RunState                          # noqa: E402

BENCH = str(BUILD / 'reactor_bench')


def bench_args(model, *extra, tasks=400, size=20000, workers=4):
    limit = ['--max-workers' if model == 'adaptive' else '--workers', str(workers)]
    return [BENCH, '--model', model, '--workload', 'compute', '--tasks', str(tasks), '--size', str(size),
            *limit, '--reps', '1', '--warmup', '0', '--csv', *extra]


def run_with_events(argv, tmp, name='t'):
    """Runs the engine with telemetry; returns (events, csv row or None, exit code, process group)."""
    tele = procs.Telemetry(Path(tmp) / f'{name}.jsonl')
    proc = procs.spawn(argv, tele, Path(tmp) / f'{name}.out', Path(tmp) / f'{name}.err')
    proc.wait(timeout=120)
    tele.finished.wait(timeout=5)
    events = tele.drain(budget=30)
    left = procs.stop_group(proc)
    lost = tele.lost_by_engine()
    tele.close()
    try:
        row = next(csv.DictReader(io.StringIO((Path(tmp) / f'{name}.out').read_text())))
    except StopIteration:
        row = None
    return events, row, proc.returncode, left, lost


class Telemetry(unittest.TestCase):
    def test_off_output_is_unchanged(self):
        """Without --telemetry-fd the benchmark output has the same columns and checksum."""
        argv = bench_args('pool')
        plain = subprocess.run(argv, capture_output=True, text=True, check=True).stdout
        with tempfile.TemporaryDirectory() as tmp:
            _, row, code, _, _ = run_with_events(argv, tmp)
        rows = list(csv.DictReader(io.StringIO(plain)))
        self.assertEqual(code, 0)
        self.assertEqual(list(rows[0].keys()), list(row.keys()))
        self.assertEqual(rows[0]['checksum'], row['checksum'])

    def test_events_agree_with_totals(self):
        """Completed tasks and processes created, counted from events, equal the benchmark's own."""
        for model in ('fork', 'pool', 'shm', 'adaptive'):
            with self.subTest(model=model), tempfile.TemporaryDirectory() as tmp:
                events, row, code, left, lost = run_with_events(bench_args(model), tmp)
                self.assertEqual(code, 0)
                self.assertEqual(left, [])
                self.assertEqual(lost, 0)
                done = [e for e in events if e['ev'] == 'task_done']
                self.assertEqual(len(done), 400)
                self.assertEqual(len({e['task'] for e in done}), 400)       # each task exactly once
                self.assertEqual(sum(e['ev'] == 'worker_start' for e in events), int(row['processes']))
                end = next(e for e in events if e['ev'] == 'run_end')
                self.assertEqual(end['checksum'], row['checksum'])
                self.assertEqual(max(e['done'] for e in done), 400)

    def test_timestamps_and_sequence(self):
        """Per process, sequence numbers and the monotonic clock never go backwards, and no event
        number is missing."""
        with tempfile.TemporaryDirectory() as tmp:
            events, _, _, _, lost = run_with_events(bench_args('adaptive', tasks=300), tmp)
        self.assertEqual(sorted(e['n'] for e in events), list(range(len(events))))
        last = {}
        for e in events:                       # arrival order
            prev = last.get(e['src'])
            if prev:
                self.assertGreater(e['n'], prev['n'])
                self.assertGreaterEqual(e['t'], prev['t'])
            last[e['src']] = e

    def test_pid_reuse_is_observed(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool, _, _, _, _ = run_with_events(bench_args('pool'), tmp, 'pool')
            fork, _, _, _, _ = run_with_events(bench_args('fork', tasks=60), tmp, 'fork')
        per_pid = collections.Counter(e['pid'] for e in pool if e['ev'] == 'task_done')
        self.assertEqual(len(per_pid), 4)
        self.assertGreater(min(per_pid.values()), 1)
        fork_pids = collections.Counter(e['pid'] for e in fork if e['ev'] == 'task_done')
        self.assertEqual(set(fork_pids.values()), {1})

    def test_consumer_that_closes_does_not_block_engine(self):
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        a.close()                              # the dashboard "went away" before the run
        start = time.monotonic()
        out = subprocess.run([*bench_args('fork', tasks=2000), '--telemetry-fd', str(b.fileno())],
                             pass_fds=[b.fileno()], capture_output=True, text=True, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertLess(time.monotonic() - start, 30)
        self.assertEqual(list(csv.DictReader(io.StringIO(out.stdout)))[0]['completed'], '2000')
        b.close()

    def test_consumer_that_never_reads_does_not_block_engine(self):
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        start = time.monotonic()
        out = subprocess.run([*bench_args('fork', tasks=3000), '--telemetry-fd', str(b.fileno())],
                             pass_fds=[b.fileno()], capture_output=True, text=True, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertLess(time.monotonic() - start, 30)    # the buffer fills: events are dropped
        a.close()

    def test_bad_descriptor_is_rejected(self):
        out = subprocess.run([*bench_args('pool'), '--telemetry-fd', '3'], capture_output=True, text=True)
        self.assertEqual(out.returncode, 2)

    def test_recovery_events_and_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            events, row, code, left, _ = run_with_events(
                [BENCH, '--model', 'adaptive', '--workload', 'compute', '--tasks', '48', '--size', '100000',
                 '--max-workers', '4', '--recover', '--fault', 'crash:17', '--reps', '1', '--warmup', '0', '--csv'], tmp)
        kinds = [e['ev'] for e in events]
        for needed in ('fault', 'failure', 'retry', 'recovered'):
            self.assertIn(needed, kinds)
        failure = next(e for e in events if e['ev'] == 'failure')
        self.assertEqual(failure['kind'], 'crash')
        dead = failure['pid']
        self.assertTrue(any(e['ev'] == 'worker_exit' and e['pid'] == dead and e['why'] == 'failed' for e in events))
        self.assertEqual((code, left), (0, []))
        self.assertFalse(Path(f'/proc/{dead}').exists())                  # reaped, not a zombie
        ref = subprocess.run([BENCH, '--model', 'adaptive', '--workload', 'compute', '--tasks', '48', '--size',
                              '100000', '--max-workers', '4', '--reps', '1', '--warmup', '0', '--csv'],
                             capture_output=True, text=True).stdout
        self.assertEqual(list(csv.DictReader(io.StringIO(ref)))[0]['checksum'], row['checksum'])

    def test_state_reset_events(self):
        with tempfile.TemporaryDirectory() as tmp:
            events, _, code, left, _ = run_with_events([str(BUILD / 'reactor_demo')], tmp)
        self.assertEqual((code, left), (0, []))
        runs = [e['label'] for e in events if e['ev'] == 'run_start']
        self.assertEqual(runs, ['fresh', 'noreset', 'reset'])
        states = [e for e in events if e['ev'] == 'state']
        reset = [e for e in states if e['mode'] == 'reset']
        keep = [e for e in states if e['mode'] == 'none']
        self.assertEqual((len(reset), len(keep)), (5, 5))
        self.assertEqual(len({e['pid'] for e in reset}), 1)                # one PID ran every task
        for e in reset:
            self.assertEqual((e['before']['fds'], e['after']['fds']), (1, 0))
            self.assertEqual((e['before']['umask'], e['after']['umask']), (0, 0o22))
            self.assertTrue(e['before']['sig'] and not e['after']['sig'])
        self.assertEqual([e['after']['fds'] for e in keep], [1, 2, 3, 4, 5])   # leaked without reset

    def test_reclaim_events_distinguish_requested_from_observed(self):
        with tempfile.TemporaryDirectory() as tmp:
            events, _, code, _, _ = run_with_events([str(BUILD / 'reactor_reclaim_demo')], tmp)
        self.assertEqual(code, 0)
        reclaims = [e for e in events if e['ev'] == 'reclaim']
        self.assertTrue(reclaims)
        big = max(reclaims, key=lambda e: e['advised_kib'])
        self.assertGreater(big['advised_kib'], 1024)
        self.assertLess(big['rss_kib'], big['rss_before_kib'])             # observed, not assumed


class Sampling(unittest.TestCase):
    def test_memory_comes_from_the_engine_processes(self):
        with tempfile.TemporaryDirectory() as tmp:
            tele = procs.Telemetry(Path(tmp) / 'e.jsonl')
            proc = procs.spawn(bench_args('pool', tasks=2000, size=2_000_000), tele, Path(tmp) / 'o', Path(tmp) / 'e')
            seen, workers = {}, set()
            deadline = time.monotonic() + 30
            while proc.poll() is None and time.monotonic() < deadline:
                for e in tele.drain(0.02):
                    if e['ev'] == 'worker_start':
                        workers.add(e['pid'])
                seen.update(procs.sample_tree(proc.pid))
                time.sleep(0.01)
            procs.stop_group(proc)
            tele.close()
        self.assertIn(proc.pid, seen)
        self.assertEqual(len(workers), 4)
        self.assertLessEqual(set(seen), workers | {proc.pid})              # nothing else was measured
        self.assertTrue(workers <= set(seen))
        for rss, pss in seen.values():
            self.assertGreater(rss, 0)
            self.assertLessEqual(pss, rss)


class DroppedEvents(unittest.TestCase):
    """What the dashboard does when events, including the last ones, are lost."""

    def run_starved(self, tmp):
        """A run whose consumer reads nothing until the end, through a tiny socket buffer."""
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        b.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        out = subprocess.run([*bench_args('pool', tasks=3000, size=2000), '--telemetry-fd', str(b.fileno())],
                             pass_fds=[b.fileno()], capture_output=True, text=True, timeout=60)
        b.close()
        a.setblocking(False)
        events = []
        while True:
            try:
                data = a.recv(65536)
            except BlockingIOError:
                break
            if not data:
                break
            events.append(json.loads(data))
        a.close()
        return events, out

    def test_lost_tail_is_reconciled_and_marked_incomplete(self):
        with tempfile.TemporaryDirectory() as tmp:
            events, out = self.run_starved(tmp)
        row = next(csv.DictReader(io.StringIO(out.stdout)))
        self.assertFalse(any(e['ev'] == 'run_end' for e in events))          # the last events were lost
        self.assertIn('events dropped', out.stderr)                          # and the engine says so itself
        run = RunState(sc_mod.Plan('x', 'x', 'baseline'))
        for e in events:
            if e['ev'] == 'run_start' or run.started:
                run.apply(e)
        self.assertLess(run.done, 3000)                                      # events alone were wrong
        run.reconcile(row, int(out.stderr.split()[2]))
        self.assertEqual((run.done, run.children, run.finished, run.ok), (3000, 4, True, True))
        self.assertEqual(run.checksum, row['checksum'])
        self.assertTrue(run.incomplete)
        self.assertIsNone(run.mean_workers())                                # not shown as if it were known
        self.assertEqual(sc_mod.cell('avg', run, run.plan, 0)[0], 'incomplete (events lost)')
        self.assertEqual(sc_mod.cell('alive', run, run.plan, 0)[0], 'incomplete')
        self.assertIsNone(run.task_results_match(run))                       # per-task comparison refused

    def test_complete_run_is_not_marked_incomplete(self):
        with tempfile.TemporaryDirectory() as tmp:
            events, row, _, _, lost = run_with_events(bench_args('pool', tasks=300), tmp)
        run = RunState(sc_mod.Plan('x', 'x', 'baseline'))
        for e in events:
            if e['ev'] == 'run_start' or run.started:
                run.apply(e)
        run.reconcile(row, 0)
        self.assertEqual((lost, run.incomplete, run.reasons), (0, False, []))
        self.assertIsNotNone(run.mean_workers())

    def test_lost_run_end_of_a_tool_run_is_unknown(self):
        run = RunState(sc_mod.Plan('x', 'x', 'baseline'))
        run.apply({'n': 0, 't': 1000, 'ev': 'run_start', 'tasks': 5, 'model': 'adaptive', 'workers': 1, 'label': 'x'})
        run.finalize_unknown(7)
        self.assertEqual((run.finished, run.ok, run.incomplete), (True, None, True))
        scs = sc_mod.scenarios(str(BUILD), type('O', (), dict(tasks=None, size=None, workers=None,
                                                              max_workers=None, stages=None))())
        sc = scs[3]
        runs = [RunState(p) for p in sc.plans]
        for r in runs:
            r.finished, r.ok, r.checksum = True, True, 'aa'
        runs[1].ok = None
        self.assertEqual(sc_mod.correctness(sc, runs)[0][0], 'bad')         # never PASS on a lost result


class Model(unittest.TestCase):
    def test_out_of_order_arrival_counts_a_worker_once(self):
        """A child's own event can reach the dashboard before the parent's worker_start."""
        run = RunState(sc_mod.Plan('x', 'x', 'baseline'))
        run.apply({'n': 0, 't': 1000, 'ev': 'run_start', 'tasks': 2, 'model': 'fork', 'workers': 1, 'label': 'x'})
        run.apply({'n': 1, 't': 2000, 'ev': 'task_start', 'pid': 7, 'task': 0})
        run.apply({'n': 2, 't': 1500, 'ev': 'worker_start', 'pid': 7, 'why': 'fork per task', 'children': 1})
        self.assertEqual(run.alive, 1)
        run.apply({'n': 3, 't': 3000, 'ev': 'worker_exit', 'pid': 7, 'why': 'finished its one task'})
        run.apply({'n': 4, 't': 4000, 'ev': 'run_end', 'ok': True, 'ms': 0.003, 'checksum': '0'})
        self.assertEqual((run.alive, run.peak_alive), (0, 1))
        self.assertAlmostEqual(run.mean_workers(), 1500 / 3000, places=3)  # alive from 1500 to 3000 of 3000

    def test_no_pass_before_verification(self):
        scs = sc_mod.scenarios(str(BUILD), type('O', (), dict(tasks=None, size=None, workers=None,
                                                              max_workers=None, stages=None))())
        for sc in scs:
            runs = [RunState(p) for p in sc.plans]
            lines = sc_mod.correctness(sc, runs)
            self.assertEqual(lines, [('pending', 'Result verification pending.')])
            self.assertIsNone(sc_mod.benefit_rows(sc, runs))
        sc = scs[0]                                                          # one run finished: still pending
        runs = [RunState(p) for p in sc.plans]
        runs[0].finished, runs[0].ok = True, True
        self.assertEqual(sc_mod.correctness(sc, runs)[0][0], 'pending')


class Dashboard(unittest.TestCase):
    def live(self, *args):
        return [sys.executable, str(ROOT / 'scripts' / 'live_demo.py'), '--build', str(BUILD), *args]

    def engine_processes(self, tmp_marker):
        found = []
        for name in os.listdir('/proc'):
            if name.isdigit():
                try:
                    cmd = Path(f'/proc/{name}/cmdline').read_bytes().split(b'\0')
                    state = Path(f'/proc/{name}/stat').read_text().rsplit(')', 1)[1].split()[0]
                except OSError:
                    continue
                if state != 'Z' and cmd and cmd[0].decode(errors='replace') == str(tmp_marker):
                    found.append(int(name))
        return found

    def test_plain_run_saves_results(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = subprocess.run(self.live('-s', 'recycle', '--plain', '--no-pause', '--tasks', '3000',
                                           '--results', tmp), capture_output=True, text=True, timeout=120)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertNotIn('\x1b[H', out.stdout)                           # no cursor control when redirected
            self.assertIn('PASS Baseline vs REACTOR: MATCH', out.stdout)
            result = next(Path(tmp).glob('live-*/01-recycle/result.json'))
            data = json.loads(result.read_text())
            self.assertEqual([r['processes_created'] for r in data['runs']], [3000, 4])
            self.assertEqual({r['checksum'] for r in data['runs']}.__len__(), 1)
            for name in ('environment.json', 'commands.json', 'summary.txt'):
                self.assertTrue(next(Path(tmp).glob(f'live-*/{name}')).exists())

    def test_interrupt_leaves_no_orphans(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = subprocess.Popen(self.live('-s', 'recycle', '--plain', '--no-pause', '--tasks', '100000',
                                              '--results', tmp), stdout=subprocess.PIPE, text=True)
            proc.stdout.readline()
            time.sleep(1.0)
            self.assertTrue(self.engine_processes(BENCH), 'engine should be running before the interrupt')
            proc.send_signal(signal.SIGINT)
            proc.communicate(timeout=30)
            self.assertEqual(proc.returncode, 130)
            deadline = time.monotonic() + 3
            while self.engine_processes(BENCH) and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertEqual(self.engine_processes(BENCH), [])
            self.assertTrue(next(Path(tmp).glob('live-*/01-recycle/INTERRUPTED.txt')).exists())

    def test_terminal_is_restored_after_interrupt(self):
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 40, 120, 0, 0))
        before = termios.tcgetattr(slave)
        with tempfile.TemporaryDirectory() as tmp:
            proc = subprocess.Popen(self.live('-s', 'recycle', '--no-pause', '--tasks', '100000', '--results', tmp),
                                    stdin=slave, stdout=slave, stderr=slave,
                                    env=dict(os.environ, TERM='xterm', LANG='C.UTF-8'))
            data, start, sent = b'', time.monotonic(), False
            while proc.poll() is None and time.monotonic() - start < 60:
                if select.select([master], [], [], 0.1)[0]:
                    data += os.read(master, 65536)
                if not sent and time.monotonic() - start > 1.5:
                    proc.send_signal(signal.SIGINT)
                    sent = True
            while select.select([master], [], [], 0.2)[0]:
                try:
                    chunk = os.read(master, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                data += chunk
            after = termios.tcgetattr(slave)
        text = data.decode(errors='replace')
        self.assertEqual(proc.returncode, 130)
        self.assertIn('\x1b[?1049h', text)                                   # it did draw a full-screen dashboard
        self.assertLess(text.rindex('\x1b[?1049h'), text.rindex('\x1b[?1049l'))   # and left it
        self.assertLess(text.rindex('\x1b[?25l'), text.rindex('\x1b[?25h'))       # cursor shown again
        self.assertEqual(before[3] & termios.ECHO, after[3] & termios.ECHO)       # echo restored
        os.close(master)
        os.close(slave)


if __name__ == '__main__':
    unittest.main(verbosity=2)
