"""Drawing: colours, tables, panels and the full-screen frame. No engine knowledge beyond RunState."""
import atexit
import os
import re
import sys

from . import scenarios as sc_mod
from .state import kib_text

ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]')
CODES = {'bold': '1', 'dim': '2', 'red': '31', 'green': '32', 'yellow': '33', 'cyan': '36',
         'magenta': '35', 'inv': '7'}
KIND_STYLE = {'ok': 'green', 'warn': 'yellow', 'bad': 'red', 'dim': 'dim', 'head': 'bold',
              'accent': 'cyan', 'info': 'cyan', 'pending': 'yellow', 'better': 'green',
              'worse': 'red', 'same': 'dim', 'none': 'dim', '': ''}


class Style:
    def __init__(self, color):
        self.color = color

    def __call__(self, text, kind):
        name = KIND_STYLE.get(kind, kind)
        if not self.color or not name:
            return text
        return f'\x1b[{CODES[name]}m{text}\x1b[0m'


def vlen(text):
    return len(ANSI.sub('', text))


def clip(text, width, ascii_only=False):
    """Cuts a possibly coloured line to `width` visible characters."""
    if vlen(text) <= width:
        return text
    out, seen, pos = [], 0, 0
    for m in ANSI.finditer(text):
        for ch in text[pos:m.start()]:
            if seen < width - 1:
                out.append(ch)
            seen += 1
        out.append(m.group())
        pos = m.end()
    for ch in text[pos:]:
        if seen < width - 1:
            out.append(ch)
        seen += 1
    return ''.join(out) + ('~' if ascii_only else '…') + ('\x1b[0m' if '\x1b' in text else '')


def fit(text, width, ascii_only=False):
    if len(text) <= width:
        return text
    return text[:max(width - 1, 0)] + ('~' if ascii_only else '…')


def pad(text, width):
    return text + ' ' * max(width - vlen(text), 0)


def bar(fraction, width, ascii_only=False):
    width = max(width, 4)
    full = int(max(0.0, min(fraction, 1.0)) * width)
    on, off = ('#', '-') if ascii_only else ('█', '░')
    return on * full + off * (width - full)


def side_by_side(left, right, left_width, gap=2):
    rows = max(len(left), len(right))
    left = left + [''] * (rows - len(left))
    right = right + [''] * (rows - len(right))
    return [pad(clip(a, left_width), left_width) + ' ' * gap + b for a, b in zip(left, right)]


class Screen:
    """Full-screen drawing with guaranteed restoration of the terminal."""

    def __init__(self, enabled):
        self.enabled = enabled
        self.active = False
        self.saved = None

    def enter(self):
        if not self.enabled or self.active:
            return
        self.active = True
        try:
            import termios
            self.saved = termios.tcgetattr(sys.stdin.fileno())
            attrs = termios.tcgetattr(sys.stdin.fileno())
            attrs[3] &= ~termios.ECHO          # typed keys must not scribble over the dashboard
            termios.tcsetattr(sys.stdin.fileno(), termios.TCSADRAIN, attrs)
        except (ImportError, OSError, ValueError):
            self.saved = None
        sys.stdout.write('\x1b[?1049h\x1b[?25l\x1b[2J')   # alternate screen, hide cursor
        sys.stdout.flush()
        atexit.register(self.leave)

    def leave(self):
        if not self.active:
            return
        self.active = False
        sys.stdout.write('\x1b[0m\x1b[?25h\x1b[?1049l')
        sys.stdout.flush()
        if self.saved is not None:
            try:
                import termios
                termios.tcsetattr(sys.stdin.fileno(), termios.TCSADRAIN, self.saved)
            except (ImportError, OSError, ValueError):
                pass

    def draw(self, lines, height):
        """One write per frame: home, each line cleared to its end, then clear below."""
        body = '\r\n'.join(line + '\x1b[K' for line in lines[:max(height - 1, 1)])
        sys.stdout.write('\x1b[H' + body + '\x1b[J')
        sys.stdout.flush()


# ----- panels

def title_line(text, width, st):
    rule = '─' * max(width - vlen(text) - 3, 2)
    return st(f'── {text} ', 'head') + st(rule, 'dim')


def comparison(ctx, width, st):
    sc, runs = ctx.sc, ctx.runs
    label_w = 31 if width >= 100 else 25 if width >= 70 else 20
    k = max((width - label_w - 1) // 17, 1)
    shown = list(range(len(runs)))
    if len(shown) > k:   # keep the baseline and the runs nearest the one in progress
        keep = [0] + [i for i in shown[max(ctx.focus - k + 2, 1):ctx.focus + 1]][-(k - 1):] if k > 1 else [ctx.focus]
        shown = sorted(set(keep))
    colw = (width - label_w - 1) // len(shown) - 1
    vmax = max((s[1] for r in runs for s in r.samples), default=1)   # one memory scale for all runs
    out = []
    head = pad('', label_w)
    sub = pad('', label_w)
    for i in shown:
        r, p = runs[i], sc.plans[i]
        role = {'baseline': 'cyan', 'optimized': 'green', 'reference': 'dim', 'variant': 'magenta'}[p.role]
        tag = 'waiting' if not r.started else 'FINAL' if r.finished else 'LIVE'
        head += ' ' + st(pad(fit(p.title, colw, ctx.ascii), colw), role)
        sub += ' ' + st(pad(f'[{tag}]', colw), 'ok' if tag == 'FINAL' else 'warn' if tag == 'LIVE' else 'dim')
    out += [head, sub]
    for row in sc.rows:
        line = st(pad(fit(sc_mod.ROW_LABELS[row], label_w, ctx.ascii), label_w), 'dim')
        for i in shown:
            text, kind = sc_mod.cell(row, runs[i], sc.plans[i], ctx.now_ns, ctx.ascii, colw - 1, runs[0], vmax)
            line += ' ' + st(pad(fit(text, colw, ctx.ascii), colw), kind)
        out.append(line)
    if len(shown) < len(runs):
        out.append(st(f'(narrow terminal: {len(runs) - len(shown)} column(s) hidden; the saved results have them all)', 'dim'))
    return out


def worker_state(w):
    if w.state == 'running':
        return f'Running task {w.task}', 'warn'
    return {'idle': ('Idle', 'ok'), 'failed': ('Failed', 'bad'), 'retired': ('Retired', 'dim'),
            'exited': ('Exited', 'dim')}[w.state]


def workers_panel(run, width, rows, st, ascii_only):
    out = []
    if run.incomplete:
        out.append(st('Some events were lost: worker states below may be incomplete.', 'warn'))
        rows -= 1
    ws = list(run.workers.values())
    if not ws:
        return [st('No worker has started yet.', 'dim')]
    live = sorted((w for w in ws if w.alive), key=lambda w: w.pid)
    gone = sorted((w for w in ws if not w.alive), key=lambda w: -(w.died or 0))
    per_task = run.model in ('fork', 'exec')
    wide = width >= 78
    cols = [('PID', 8), ('State', 19), ('Done', 6), ('Mem sampled', 11)] + ([('Last event', width - 8 - 19 - 6 - 11 - 5)] if wide else [])
    out.append(st(' '.join(pad(c, w) for c, w in cols), 'dim'))
    room = max(rows - 2, 1)
    shown = (live + gone)[:room]
    for w in shown:
        text, kind = worker_state(w)
        mem = w.rss if w.rss is not None else w.rss_self
        cells = [pad(str(w.pid), 8), st(pad(fit(text, 19, ascii_only), 19), kind), pad(str(w.done), 6),
                 pad(kib_text(mem) if mem is not None else '–', 11)]
        if wide:
            cells.append(fit(w.last, cols[-1][1], ascii_only))
        out.append(' '.join(cells))
    more = len(ws) - len(shown)
    alive = len(live)
    summary = f'{len(ws):,} processes seen, {alive} alive'
    if per_task:
        summary += '; each ran exactly one task'
    elif ws:
        summary += f'; most tasks on one PID: {max(w.done for w in ws):,}'
    if more > 0:
        summary = f'+{more:,} more not listed; ' + summary
    out.append(st(summary, 'dim'))
    return out


def events_panel(run, width, rows, st, show_routine, ascii_only):
    items = run.history if show_routine else run.important
    out = []
    for ms, kind, text in list(items)[-rows:]:
        stamp = f't+{ms / 1000:6.2f}s '
        out.append(st(stamp, 'dim') + fit(text, width - len(stamp), ascii_only))
    if not out:
        out.append(st('No events yet.', 'dim'))
    hidden = run.hidden_routine if not show_routine else 0
    if hidden:
        out.append(st(f'({hidden:,} routine task events not listed; all are saved in events.jsonl)', 'dim'))
    return out


def benefit_panel(ctx, width, st):
    sc, runs = ctx.sc, ctx.runs
    rows = sc_mod.benefit_rows(sc, runs)
    out = []
    if rows is None and all(r.finished for r in runs):
        return [st('No comparison: a run failed or lost its final result (see CORRECTNESS).', 'warn')]
    if rows is None:
        done = [p.title for p, r in zip(sc.plans, runs) if r.finished]
        live = [(p, r) for p, r in zip(sc.plans, runs) if r.started and not r.finished]
        msg = 'Final comparison appears only after the runs being compared have finished.'
        if done:
            msg += ' Finished: ' + '; '.join(done) + '.'
        if live:
            p, r = live[0]
            rate = r.rate()
            msg += f' In progress: {p.title}, {r.done:,}/{r.total:,} tasks' + \
                   (f', {rate:,.0f} tasks/s now.' if rate else '.')
        return [st(msg, 'dim')]
    name_w = max(min(max(len(r[0]) for r in rows), 46), 18)
    val_w = max((width - name_w - 3) // 3 - 1, 10)
    out.append(st(pad('Measure', name_w) + ' ' + pad('Baseline', val_w) + ' ' + pad('REACTOR', val_w) + ' Difference', 'dim'))
    for name, b, o, diff, verdict in rows:
        tag = {'better': ' (better)', 'worse': ' (WORSE)', 'same': '', 'none': ''}[verdict]
        out.append(pad(fit(name, name_w, ctx.ascii), name_w) + ' ' + pad(fit(b, val_w, ctx.ascii), val_w) + ' ' +
                   pad(fit(o, val_w, ctx.ascii), val_w) + ' ' + st(diff + tag, verdict))
    out.append(st('Elapsed times come from an instrumented demonstration run. For performance claims use '
                  '--repeat (runs without telemetry).', 'dim'))
    return out


def correctness_panel(ctx, width, st):
    lines = sc_mod.correctness(ctx.sc, ctx.runs)
    out = []
    for kind, text in lines:
        label = {'ok': 'PASS ', 'bad': 'FAIL ', 'pending': '', 'info': 'NOTE '}[kind]
        out.append(st(label, kind) + st(fit(text, width - len(label), ctx.ascii), kind if kind != 'ok' else ''))
    return out


def state_panel(ctx, width, st):
    """S4: what the worker's process looked like after each task, before and after the reset."""
    out = []
    head = f"{'run':<12}{'t+ ms':<8}{'task':<5}{'PID':<8}{'umask':<10}{'working dir':<24}{'sig blocked':<13}{'tracked fds':<12}leftover seen by task"
    out.append(st(clip(head, width), 'dim'))
    for p, r in zip(ctx.sc.plans, ctx.runs):
        if p.key == 'fresh':
            if r.started:
                out.append(f"{'new process':<12}each task ran in its own new process: {len(r.workers)} PIDs, "
                           f"{sc_mod.leftover(r)} tasks saw leftover state")
            continue
        rows = {e['task']: e for e in r.state_rows}   # one row per task, with its real timestamp
        for task in sorted(rows):
            e = rows[task]
            b, a = e['before'], e['after']
            res = r.results.get(task)
            left = ''
            if res is not None:
                v = int(res, 16)
                bits = [n for n, m in (('umask', 1), ('cwd', 2), ('sigmask', 4), ('arena', 8)) if v & m]
                if (v & 0xffff) >> 8:
                    bits.append(f'{(v & 0xffff) >> 8} fd')
                left = ', '.join(bits) or 'none'
            cwd = lambda s: fit(os.path.basename(s) or '/', 9, ctx.ascii)
            yn = lambda x: 'yes' if x else 'no'
            line = (f"{('reset' if e['mode'] == 'reset' else 'no reset'):<12}{e['ms']:<8.2f}{task:<5}{e['pid']:<8}"
                    f"{b['umask']:03o}->{a['umask']:03o}   {cwd(b['cwd']) + '->' + cwd(a['cwd']):<24}"
                    f"{yn(b['sig']) + '->' + yn(a['sig']):<13}{str(b['fds']) + '->' + str(a['fds']):<12}")
            bad = left not in ('', 'none')
            out.append(clip(line, width - 1) + st(left, 'bad' if bad else 'ok'))
    out += [st('Outcome: ', 'head') + line for line in sc_mod.outcome_lines(ctx.sc, ctx.runs)]
    out.append(st('Reset covers tracked descriptors, working directory, signal mask, umask and arena. '
                  'Not a sandbox.', 'dim'))
    return out


def timeline_panel(ctx, width, st):
    """S6: the key events of every run with their real timestamps, then a short outcome summary.
    The runs end in milliseconds, so this table is the readable record of what happened."""
    out = [st(f"{'run':<16}{'t+ ms':>9}  event", 'dim')]
    room = 40 if ctx.height >= 100 else 12
    rows = [(p.title, ms, text) for p, r in zip(ctx.sc.plans, ctx.runs) for ms, text in r.key]
    for title, ms, text in rows[-room:]:
        out.append(clip(f'{fit(title, 15, ctx.ascii):<16}{ms:>9.2f}  {text}', width))
    if len(rows) > room:
        out.append(st(f'({len(rows) - room} earlier events: see events.jsonl)', 'dim'))
    out += [st('Outcome: ', 'head') + line for line in sc_mod.outcome_lines(ctx.sc, ctx.runs)]
    return out


CHECKPOINTS = [('after the first large burst', 6), ('after the small tasks', 14),
               ('after the idle gap', 15), ('after the second large burst', 22)]


def checkpoint_panel(ctx, width, st):
    """S5: resident memory that the worker read itself just before a given task (same task ids
    in every policy, so the phases line up)."""
    out = []
    plans = [(p, r) for p, r in zip(ctx.sc.plans, ctx.runs) if p.key != 'fresh']
    head = f"{'resident memory just before task':<38}" + ''.join(f'{p.key:>12}' for p, _ in plans)
    out.append(st(clip(head, width), 'dim'))
    for name, task in CHECKPOINTS:
        line = f'{name + f" (task {task})":<38}'
        for p, r in plans:
            v = r.task_rss.get(task)
            line += f"{(kib_text(v) if v is not None else ('–' if r.started else '')):>12}"
        out.append(clip(line, width))
    out.append(st('Read by the worker itself (KiB-accurate), only at task boundaries. The sampled trend above '
                  'covers the time between.', 'dim'))
    return out


def header(ctx, width, st):
    sc = ctx.sc
    cur = ctx.runs[ctx.focus]
    out = [st(f' REACTOR live demo  ·  scenario {ctx.number}/{ctx.count}: {sc.title} ', 'inv')]
    out.append(st('Purpose: ', 'head') + fit(sc.purpose, width - 9, ctx.ascii))
    base = next((p.title for p in sc.plans if p.role == 'baseline'), sc.plans[0].title)
    opt = next((p.title for p in sc.plans if p.role == 'optimized'), sc.plans[-1].title)
    out.append(st('Comparing: ', 'head') + fit(f'{base}   versus   {opt}', width - 11, ctx.ascii))
    frac = cur.done / cur.total if cur.total else 0
    elapsed = ctx.elapsed
    step = f'run {ctx.focus + 1}/{len(ctx.runs)}: {sc.plans[ctx.focus].title}'
    label = f' {cur.done:,}/{cur.total:,} tasks ({frac * 100:.0f}%)' if cur.total else ' starting'
    barw = max(min(width - len(step) - len(label) - 22, 40), 8)
    out.append(st('Now: ', 'head') + fit(step, width - 6, ctx.ascii))
    out.append(f'Progress {bar(frac, barw, ctx.ascii)}{label}   elapsed {elapsed:.1f} s')
    out.append(st('Data: ', 'head') + fit('LIVE = events as the engine sends them; SAMPLED = /proc every '
                                          f'{ctx.sample_ms} ms; FINAL = after a run ends. '
                                          f'Telemetry: {ctx.tele_received:,} events received.',
                                          width - 6, ctx.ascii))
    lost = max(ctx.tele_lost, sum(r.lost for r in ctx.runs))
    if lost or any(r.incomplete for r in ctx.runs):
        out.append(st(fit((f'WARNING: {lost:,} telemetry events were dropped. ' if lost else 'WARNING: telemetry events are missing. ') + 'Worker states and average '
                          'workers are marked incomplete; final counters come from the benchmark totals.',
                          width, ctx.ascii), 'bad'))
    return out


def frame(ctx):
    """All lines of the dashboard for the terminal size in ctx."""
    width, height = ctx.width, ctx.height
    st = ctx.st
    focus = ctx.runs[ctx.focus]
    hdr = header(ctx, width, st)
    wide = width >= 140 or (width >= 100 and height < 42)   # two columns when it saves rows

    def build(n_workers, n_events, compact):
        left_w = int(width * (0.62 if len(ctx.runs) > 2 else 0.56)) if wide else width
        right_w = width - left_w - 2 if wide else width
        left = [title_line('COMPARISON (baseline stays visible)', left_w, st)] + comparison(ctx, left_w, st)
        right = []
        if ctx.sc.extra == 'state':
            right += [title_line('STATE BEFORE / AFTER EACH TASK (recorded by the worker)', right_w, st)] + state_panel(ctx, right_w, st)
        if ctx.sc.extra == 'timeline':
            right += [title_line('KEY EVENTS WITH REAL TIMESTAMPS (runs end in milliseconds)', right_w, st)] + timeline_panel(ctx, right_w, st)
        if ctx.sc.extra == 'checkpoints':
            right += [title_line('MEMORY AT MATCHING CHECKPOINTS', right_w, st)] + checkpoint_panel(ctx, right_w, st)
        if n_workers:
            right += [title_line(f'WORKERS ({ctx.sc.plans[ctx.focus].title})', right_w, st)] + \
                workers_panel(focus, right_w, n_workers, st, ctx.ascii)
        if n_events:
            right += [title_line('RECENT EVENTS', right_w, st)] + events_panel(focus, right_w, n_events, st, ctx.routine, ctx.ascii)
        lower = [title_line('MEASURED BENEFIT', left_w, st)] + benefit_panel(ctx, left_w, st) if not compact else []
        corr = [title_line('CORRECTNESS', left_w, st)] + correctness_panel(ctx, left_w, st)
        if wide:
            return hdr + [''] + side_by_side(left + [''] + lower + [''] + corr, right, left_w)
        return hdr + [''] + left + [''] + right + ([''] + lower if lower else []) + [''] + corr

    foot = [''] + ctx.footer if ctx.footer else []
    budget = max(height - 2 - len(foot), 10)
    # Candidate layouts, best first: (workers rows, events rows, hide the benefit panel). While a
    # run is live the benefit panel only says "pending", so it goes first; once every run has
    # finished it is the result, so the worker and event panels go first instead.
    sizes = [(w, e) for w in range(8, 2, -1) for e in range(8, 2, -1) if abs(w - e) <= 1 or w == e]
    if all(r.finished for r in ctx.runs):
        options = [(w, e, False) for w, e in sizes] + [(0, 3, False), (0, 0, False), (0, 0, True)]
    else:
        options = [(w, e, False) for w, e in sizes if min(w, e) >= 5] + \
                  [(w, e, True) for w, e in sizes] + [(3, 0, True), (0, 3, True), (0, 0, True)]
    for n_workers, n_events, compact in options:
        lines = build(n_workers, n_events, compact)
        if len(lines) <= budget:
            break
    lines = lines[:budget] + foot   # the footer (notes, checks, prompt) appears when a scenario ends
    return [clip(line, width, ctx.ascii) for line in lines]
