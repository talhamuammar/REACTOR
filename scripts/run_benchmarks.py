#!/usr/bin/env python3
"""REACTOR benchmark runner. Python standard library only.

    scripts/run_benchmarks.py --mode smoke      # about a minute: every case, tiny sizes
    scripts/run_benchmarks.py --mode full       # the demonstration suite
    scripts/run_benchmarks.py --analyze DIR     # rebuild summary, report and charts from raw files

Each case is one invocation of an existing executable. reactor_bench repeats its own measured
runs (--reps), so nothing here loops around it. Plain timing cases carry no tracing, latency or
memory sampling; those run as separate, labelled cases. Results go to a new directory under
results/ and are never overwritten.
"""
import argparse, csv, datetime, html, json, os, platform, re, shutil, signal, statistics
import subprocess, sys, time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# ---------------------------------------------------------------- case definitions

def bench(cid, group, label, model, workload, extra, reps, check, cpus=None, instr="none"):
    argv = ["reactor_bench", "--model", model, "--workload", workload, *map(str, extra),
            "--reps", str(reps), "--warmup", "1", "--csv"]
    return dict(id=cid, group=group, label=label, kind="bench", argv=argv, cpus=cpus,
                check=check, instr=instr, reps=reps, model=model, workload=workload)

def demo(cid, group, label, exe, run):
    return dict(id=cid, group=group, label=label, kind="demo", argv=[exe], cpus=None,
                check=None, instr="none", reps=1, run=run)

def build_cases(mode, cpus):
    """The suite. `cpus` is the two-CPU pair for the affinity subset, or None."""
    full = mode == "full"
    v = lambda f, s: f if full else s
    reps, W = v(7, 2), v(8, 4)
    cases = []

    # A. Process recycling: light tasks are all startup cost, compute tasks mostly real work.
    lt, ct, cs = v(1000, 100), v(200, 20), v(2000000, 100000)
    for m in ("sequential", "fork", "exec", "pool", "threads"):
        cases.append(bench(f"A-light-{m}", "A", f"light, {m}", m, "light",
                           ["--tasks", lt, "--workers", W], reps, "A-light"))
    for m in ("sequential", "fork", "exec", "pool", "threads"):
        cases.append(bench(f"A-compute-{m}", "A", f"compute, {m}", m, "compute",
                           ["--tasks", ct, "--size", cs, "--workers", W], reps, "A-compute"))

    # B. Shared-memory IPC: only pool and shm transfer the same input, so only they are compared.
    dt = v(200, 20)
    for kib in v((64, 1024, 4096), (64, 1024)):
        for m in ("pool", "shm"):
            cases.append(bench(f"B-{kib}k-{m}", "B", f"{kib} KiB, {m}", m, "data",
                               ["--tasks", dt, "--size", kib, "--workers", 4], reps, f"B-{kib}"))

    # C. Worker adaptation: identical staged arrivals; fixed pool and adaptive share the cap W.
    st = v("4@0,200@300,4@1500,200@2000", "4@0,20@100,4@300,20@400")
    cz = v(5000000, 100000)
    for name, model, cap in (("fixed", "shm", "--workers"), ("adaptive", "adaptive", "--max-workers")):
        base = ["--stages", st, "--size", cz, cap, W]
        creps = v(5, 2)
        cases.append(bench(f"C-{name}", "C", f"{name}", model, "compute", base, creps, "C"))
        cases.append(bench(f"C-{name}-lat", "C", f"{name}, latency run", model, "compute",
                           [*base, "--latency"], creps, "C", instr="latency"))

    # D. Arena reuse: equal worker counts; adaptive with retain adds only the arena (and reset).
    mt = v(400, 40)
    mem = ["--tasks", mt, "--size", 4096]
    cases.append(bench("D-shm", "D", "shm (malloc per task)", "shm", "memory",
                       [*mem, "--workers", 4], reps, "D"))
    cases.append(bench("D-retain", "D", "adaptive, retain (arena)", "adaptive", "memory",
                       [*mem, "--max-workers", 4, "--reclaim", "retain"], reps, "D"))

    # E. Reclamation on variable-size tasks; sampled memory runs are separate from timing runs.
    sizes = v("100@4096,300@128", "10@4096,30@128")
    for p in ("retain", "immediate", "adaptive"):
        e = ["--sizes", sizes, "--max-workers", 4, "--reclaim", p]
        cases.append(bench(f"E-{p}", "E", f"{p}", "adaptive", "memory", e, reps, "E"))
        cases.append(bench(f"E-{p}-mem", "E", f"{p}, memory-sampled run", "adaptive", "memory",
                           [*e, "--memory", "--sample-ms", 1], v(3, 2), "E", instr="memory"))
    for r in range(v(3, 1)):
        cases.append(demo(f"E-demo-r{r + 1}", "E", "reclamation demo", "reactor_reclaim_demo", r + 1))

    # F. Recovery: correctness first. The injected crash is not a speed experiment.
    rt, rs = v(400, 60), v(200000, 50000)
    rec = ["--tasks", rt, "--size", rs, "--max-workers", 4, "--recover"]
    cases.append(bench("F-nofault", "F", "recover, no fault", "adaptive", "compute", rec, v(5, 2), "F"))
    cases.append(bench("F-crash", "F", "recover, crash in one task", "adaptive", "compute",
                       [*rec, "--fault", f"crash:{v(100, 10)}"], v(5, 2), "F"))
    for r in range(v(3, 1)):
        cases.append(demo(f"F-demo-r{r + 1}", "F", "recovery demo", "reactor_recovery_demo", r + 1))

    # T. Two permitted CPUs: limited CPU availability, not a slower processor.
    if cpus:
        pair, tl = cpus["ids"], ("--workers", 2)
        tm = ["--tasks", v(200, 20), "--size", 4096]
        for m in ("fork", "exec", "pool", "threads"):
            cases.append(bench(f"T-light-{m}", "T", f"light, {m}", m, "light",
                               ["--tasks", lt, *tl], reps, "T-light", cpus=pair))
        for m in ("fork", "pool", "threads"):
            cases.append(bench(f"T-compute-{m}", "T", f"compute, {m}", m, "compute",
                               ["--tasks", ct, "--size", cs, *tl], reps, "T-compute", cpus=pair))
        for m in ("pool", "shm"):
            cases.append(bench(f"T-data-{m}", "T", f"1 MiB data, {m}", m, "data",
                               ["--tasks", dt, "--size", 1024, *tl], reps, "T-data", cpus=pair))
        cases.append(bench("T-mem-shm", "T", "memory, shm", "shm", "memory", [*tm, *tl], reps,
                           "T-mem", cpus=pair))
        cases.append(bench("T-mem-retain", "T", "memory, adaptive retain", "adaptive", "memory",
                           [*tm, "--max-workers", 2, "--reclaim", "retain"], reps, "T-mem", cpus=pair))
        cases.append(bench("T-mem-budget", "T", "memory, adaptive, 64 MiB advisory budget",
                           "adaptive", "memory", [*tm, "--max-workers", 2, "--memory-budget", 64],
                           reps, "T-mem", cpus=pair))
    return cases

# ---------------------------------------------------------------- environment

def sh(argv, cwd=ROOT):
    try:
        return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=20).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""

def cpu_set(text):
    out = set()
    for part in text.strip().split(","):
        if "-" in part:
            a, b = part.split("-")
            out.update(range(int(a), int(b) + 1))
        elif part:
            out.add(int(part))
    return out

def pick_cpus():
    """Two permitted CPUs, preferably on different physical cores (per sysfs, if present)."""
    allowed = sorted(os.sched_getaffinity(0))
    def siblings(c):
        try:
            return cpu_set(Path(f"/sys/devices/system/cpu/cpu{c}/topology/thread_siblings_list").read_text())
        except (OSError, ValueError):
            return None
    if len(allowed) < 2:
        return None
    a = allowed[0]
    sa = siblings(a)
    for b in allowed[1:]:
        if sa is not None and b not in sa:
            return dict(ids=[a, b], shares_core=False)
    return dict(ids=[a, allowed[1]], shares_core=None if sa is None else allowed[1] in sa)

def environment(binDir, mode, cpus, reps):
    cache = {}
    try:
        for line in (binDir / "CMakeCache.txt").read_text().splitlines():
            if "=" in line and not line.startswith(("//", "#")):
                k, _, val = line.partition("=")
                cache[k.split(":")[0]] = val
    except OSError:
        pass
    cxx = cache.get("CMAKE_CXX_COMPILER", "")
    model = next((l.split(":", 1)[1].strip() for l in Path("/proc/cpuinfo").read_text().splitlines()
                  if l.startswith("model name")), "") if Path("/proc/cpuinfo").exists() else ""
    dirty = sh(["git", "status", "--porcelain", "--", ".", ":!results"])
    return dict(
        mode=mode, started=datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        git_commit=sh(["git", "rev-parse", "HEAD"]), git_describe=sh(["git", "describe", "--tags", "--always"]),
        git_dirty=bool(dirty), git_dirty_files=dirty.splitlines(),
        compiler=(sh([cxx, "--version"]).splitlines() or [""])[0] if cxx else "",
        build_type=cache.get("CMAKE_BUILD_TYPE", ""), kernel=platform.release(), os=platform.platform(),
        cpu_model=model, logical_cpus=os.cpu_count(), affinity=sorted(os.sched_getaffinity(0)),
        two_cpu_subset=cpus, loadavg=os.getloadavg(), python=platform.python_version(),
        measured_repetitions=reps)

# ---------------------------------------------------------------- running

def run_case(case, binDir, outDir, timeout):
    argv = [str(binDir / case["argv"][0]), *case["argv"][1:]]
    if case["cpus"]:
        argv = ["taskset", "-c", ",".join(map(str, case["cpus"])), *argv]
    t0 = time.monotonic()
    p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                         start_new_session=True)
    try:
        out, err = p.communicate(timeout=timeout)
        status = "ok" if p.returncode == 0 else "failed"
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)  # the whole group: workers and sampler too
        out, err = p.communicate()
        status = "timeout"
    res = dict(id=case["id"], status=status, returncode=p.returncode, seconds=round(time.monotonic() - t0, 3),
               command=" ".join(argv))
    (outDir / "raw" / f"{case['id']}.out").write_text(out or "")
    (outDir / "raw" / f"{case['id']}.err").write_text(err or "")
    (outDir / "raw" / f"{case['id']}.json").write_text(json.dumps(res, indent=1))
    return res

def new_dir(root, mode):
    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    root.mkdir(exist_ok=True)
    for n in range(100):
        d = root / (f"{stamp}-{mode}" + (f"-{n}" if n else ""))
        try:
            d.mkdir()
            return d
        except FileExistsError:
            continue
    sys.exit("error: cannot create a fresh result directory")

# ---------------------------------------------------------------- analysis

NUM = ["wall_ms", "tasks", "workers", "processes", "lat_mean_us", "lat_p50_us", "lat_p95_us",
       "lat_p99_us", "peak_rss_kib", "peak_pss_kib", "socket_payload_bytes", "shm_payload_bytes",
       "peak_workers", "mean_workers", "child_minflt", "self_minflt", "reclaims", "advised_kib",
       "arena_touched_kib", "arena_virtual_kib", "worker_failures", "tasks_retried",
       "replacement_workers", "recovery_mean_ms", "resets", "completed"]

def med(rows, k):
    vals = [float(r[k]) for r in rows if r.get(k) not in (None, "")]
    return statistics.median(vals) if vals else None

def fnum(x, d=1):
    if x is None:
        return "n/a"
    return f"{x:,.{d}f}"

def parse_bench(case, res, outDir):
    """One summary row for a bench case, with a list of problems found."""
    row = dict(group=case["group"], case=case["id"], label=case["label"], instr=case["instr"],
               status=res["status"], reps=case["reps"], command=res["command"], problems=[])
    if res["status"] != "ok":
        row["problems"].append(f"{res['status']} (exit {res['returncode']})")
        return row
    rows = list(csv.DictReader((outDir / "raw" / f"{case['id']}.out").read_text().splitlines()))
    if len(rows) != case["reps"]:
        row["problems"].append(f"expected {case['reps']} repetitions, got {len(rows)}")
    if any(r["completed"] != r["tasks"] for r in rows):
        row["problems"].append("not every task completed")
    sums = {r["checksum"] for r in rows}
    row["checksum"] = ",".join(sorted(sums))
    if len(sums) != 1:
        row["problems"].append("checksum changed between repetitions")
    walls = [float(r["wall_ms"]) for r in rows] or [0.0]
    row.update(wall_med=statistics.median(walls), wall_min=min(walls), wall_max=max(walls))
    for k in NUM:
        if k != "wall_ms":
            row[k] = med(rows, k)
    # Fixed pools have a constant worker count; adaptive reports its own.
    if row.get("mean_workers") is None and case["model"] in ("pool", "shm"):
        row["mean_workers"] = row["peak_workers"] = row["workers"]
    cpu = [med(rows, "child_user_ms"), med(rows, "child_sys_ms")]
    row["child_cpu_ms"] = sum(c for c in cpu if c is not None) if any(c is not None for c in cpu) else None
    row["model"], row["workload"] = case["model"], case["workload"]
    return row

def parse_reclaim(text):
    pol = {}
    for m in re.finditer(r"^(retain|immediate|adaptive)\s+((?:\d+\s+){8})(yes|NO)\s*$", text, re.M):
        n = list(map(int, m.group(2).split()))
        pol[m.group(1)] = dict(rss_kib=n[:4], madvise=n[4], advised_kib=n[5], minflt=n[6],
                               cpu_ms=n[7], same_results=m.group(3) == "yes")
    flags = re.findall(r"^(.+?): (yes|NO)\b", text, re.M)
    return dict(policies=pol, checks={k: v == "yes" for k, v in flags})

def parse_recovery(text):
    secs = re.split(r"^(?=\d\. )", text, flags=re.M)
    out = []
    for s in secs:
        if not re.match(r"\d\. ", s):
            continue
        m = re.search(r"checksum (\w+), (\d+) processes(?:, (\d+) tasks completed)?", s)
        out.append(dict(title=s.splitlines()[0], checksum=m.group(1) if m else None,
                        processes=int(m.group(2)) if m else None,
                        retries=len(re.findall(r"requeued, retry", s)),
                        replacements=len(re.findall(r"replacement pid", s)),
                        ok=len(re.findall(r"\[ok\]", s)), failed=len(re.findall(r"\[FAILED\]", s)),
                        ended=(re.search(r"run ended with: (.*)", s) or [None, None])[1]))
    return out

def analyze(outDir):
    meta = json.loads((outDir / "environment.json").read_text())
    cases = json.loads((outDir / "cases.json").read_text())
    summary, demos, failed = [], {}, []
    for c in cases:
        rp = outDir / "raw" / f"{c['id']}.json"
        if not rp.exists():
            failed.append((c["id"], "not run"))
            continue
        res = json.loads(rp.read_text())
        text = (outDir / "raw" / f"{c['id']}.out").read_text()
        if c["kind"] == "bench":
            row = parse_bench(c, res, outDir)
            summary.append(row)
            problems = row["problems"]
        else:
            problems = [] if res["status"] == "ok" else [f"{res['status']} (exit {res['returncode']})"]
            d = parse_reclaim(text) if "reclaim" in c["argv"][0] else parse_recovery(text)
            demos.setdefault(c["argv"][0], []).append(d)
            if "reclaim" in c["argv"][0] and not all(d["checks"].values()):
                problems.append("a demo check printed NO")
            if "recovery" in c["argv"][0] and any(s["failed"] for s in d):
                problems.append("a demo check FAILED")
        failed += [(c["id"], p) for p in problems]
    # Checksums must agree within each equivalent workload.
    byCheck = {}
    for r in summary:
        c = next(c for c in cases if c["id"] == r["case"])
        if r.get("checksum"):
            byCheck.setdefault(c["check"], {}).setdefault(r["checksum"], []).append(r["case"])
    agree = {k: len(v) == 1 for k, v in byCheck.items()}
    for k, ok in agree.items():
        if not ok:
            failed.append((k, "checksums differ within an equivalent workload: " +
                           "; ".join(f"{s}: {' '.join(c)}" for s, c in byCheck[k].items())))
    cols = ["group", "case", "label", "instr", "status", "reps", "model", "workload", "tasks", "workers",
            "wall_med", "wall_min", "wall_max", "checksum", "processes", "mean_workers", "peak_workers",
            "lat_p50_us", "lat_p95_us", "lat_mean_us", "child_minflt", "child_cpu_ms", "reclaims",
            "advised_kib", "arena_touched_kib", "peak_rss_kib", "peak_pss_kib", "socket_payload_bytes",
            "shm_payload_bytes", "worker_failures", "tasks_retried", "replacement_workers",
            "recovery_mean_ms", "problems", "command"]
    with open(outDir / "summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, cols, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        for r in summary:
            w.writerow({**r, "problems": "; ".join(r["problems"])})
    (outDir / "demos.json").write_text(json.dumps(demos, indent=1))
    S = {r["case"]: r for r in summary}
    charts = make_charts(outDir, meta, S, demos)
    (outDir / "report.md").write_text(make_report(meta, cases, S, demos, failed, agree, charts))
    return failed

# ---------------------------------------------------------------- report

def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(out) + "\n"

def wall(r):
    return "n/a" if "wall_med" not in r else f"{r['wall_med']:.2f} ({r['wall_min']:.2f}-{r['wall_max']:.2f})"

def make_report(meta, cases, S, demos, failed, agree, charts):
    L = [f"# REACTOR benchmark report ({meta['mode']})\n"]
    cpus = meta["two_cpu_subset"]
    L.append(table(["Item", "Value"], [
        ["Commit", f"{meta['git_describe']} (`{meta['git_commit'][:12]}`), working tree "
                   f"{'DIRTY' if meta['git_dirty'] else 'clean'}"],
        ["Started (UTC)", meta["started"]], ["Compiler / build", f"{meta['compiler']} / {meta['build_type']}"],
        ["Kernel", meta["kernel"]], ["CPU", f"{meta['cpu_model']}, {meta['logical_cpus']} logical"],
        ["Process affinity", f"{len(meta['affinity'])} CPUs permitted"],
        ["Two-CPU subset", "none" if not cpus else f"CPUs {cpus['ids']}, share a physical core: "
                           f"{ {True: 'yes', False: 'no', None: 'unknown'}[cpus['shares_core']] } (per sysfs)"],
        ["Load average at start", " ".join(f"{x:.2f}" for x in meta["loadavg"])],
        ["Measured repetitions", meta["measured_repetitions"] + " (1 unreported warmup each)"]]))
    L.append("Wall times are median ms with (min-max) over the repetitions of one invocation.\n")
    if failed:
        L.append("## FAILED CASES\n")
        L += [f"- `{i}`: {p}" for i, p in failed]
        L.append("")
    else:
        L.append("All cases ran to completion; every case and equivalent-workload checksum agrees.\n")
    L.append("Checksum agreement: " + ", ".join(f"{k}: {'yes' if v else 'NO'}" for k, v in agree.items()) + "\n")

    def sect(title, ids, head, fn, note=""):
        rows = [fn(S[i]) for i in ids if i in S]
        if rows:
            L.append(f"## {title}\n")
            L.append(table(head, rows))
            if note:
                L.append(note + "\n")
    base = lambda r: [r["label"], wall(r), fnum(r.get("processes"), 0), r.get("checksum", "n/a")]
    sect("A. Process recycling, light tasks", [i for i in S if i.startswith("A-light")],
         ["Model", "Wall ms", "Processes created", "Checksum"], base,
         "Processes created: fork/exec one per task, pool one per worker, threads none.")
    sect("A. Process recycling, compute tasks", [i for i in S if i.startswith("A-compute")],
         ["Model", "Wall ms", "Processes created", "Checksum"], base,
         "Compute tasks do real work, so process startup is a smaller share of the time.")
    sect("B. Shared-memory IPC (data tasks, pool vs shm)", [i for i in S if i.startswith("B-")],
         ["Case", "Wall ms", "Socket payload MiB", "Shm payload MiB", "Checksum"],
         lambda r: [r["label"], wall(r), fnum((r.get("socket_payload_bytes") or 0) / 2**20),
                    fnum((r.get("shm_payload_bytes") or 0) / 2**20), r.get("checksum", "n/a")])
    sect("C. Worker adaptation (identical staged arrivals)", ["C-fixed", "C-adaptive"],
         ["Case", "Wall ms (includes waiting)", "Mean workers", "Peak workers", "Processes created"],
         lambda r: [r["label"], wall(r), fnum(r.get("mean_workers"), 2), fnum(r.get("peak_workers"), 0),
                    fnum(r.get("processes"), 0)])
    sect("C. Latency (separate instrumented runs, from each task's arrival)", ["C-fixed-lat", "C-adaptive-lat"],
         ["Case", "Mean ms", "p50 ms", "p95 ms", "p99 ms"],
         lambda r: [r["label"]] + [fnum((r.get(k) or 0) / 1000, 1) for k in
                                    ("lat_mean_us", "lat_p50_us", "lat_p95_us", "lat_p99_us")])
    sect("D. Arena reuse (equal workers)", ["D-shm", "D-retain"],
         ["Case", "Wall ms", "Worker minor faults", "Worker CPU ms", "Checksum"],
         lambda r: [r["label"], wall(r), fnum(r.get("child_minflt"), 0), fnum(r.get("child_cpu_ms")),
                    r.get("checksum", "n/a")])
    sect("E. Reclamation (variable-size tasks)", [f"E-{p}" for p in ("retain", "immediate", "adaptive")],
         ["Policy", "Wall ms", "Worker minor faults", "madvise calls", "KiB advised", "Est. arena KiB resident at end",
          "Checksum"],
         lambda r: [r["label"], wall(r), fnum(r.get("child_minflt"), 0), fnum(r.get("reclaims"), 0),
                    fnum(r.get("advised_kib"), 0), fnum(r.get("arena_touched_kib"), 0), r.get("checksum", "n/a")])
    sect("E. Sampled peak memory (separate runs; sampled, 1 ms)", [f"E-{p}-mem" for p in ("retain", "immediate", "adaptive")],
         ["Policy", "Peak RSS MiB", "Peak PSS MiB"],
         lambda r: [r["label"], fnum((r.get("peak_rss_kib") or 0) / 1024), fnum((r.get("peak_pss_kib") or 0) / 1024)],
         "Reclamation does not lower the sampled peak: a running task's working set is resident.")
    rd = demos.get("reactor_reclaim_demo", [])
    if rd:
        L.append("## E. Reclamation demo: worker RSS (MiB) at four checkpoints, median over runs\n")
        rows = []
        for p in ("retain", "immediate", "adaptive"):
            rs = [d["policies"][p] for d in rd if p in d["policies"]]
            if rs:
                rows.append([p] + [fnum(statistics.median(r["rss_kib"][i] for r in rs) / 1024) for i in range(4)] +
                            [fnum(statistics.median(r["madvise"] for r in rs), 0),
                             fnum(statistics.median(r["advised_kib"] for r in rs) / 1024),
                             fnum(statistics.median(r["minflt"] for r in rs), 0)])
        L.append(table(["Policy", "After burst", "After small tasks", "After idle", "After 2nd burst",
                        "madvise", "Advised MiB", "Minor faults"], rows))
        L.append(f"{len(rd)} run(s). RSS is observed from /proc by the worker itself; advised MiB is what "
                 "madvise was asked to drop, not freed memory.\n")
    sect("F. Recovery (not a speed experiment)", ["F-nofault", "F-crash"],
         ["Case", "Wall ms", "Failures", "Retried", "Replacements", "Checksum"],
         lambda r: [r["label"], wall(r), fnum(r.get("worker_failures"), 0), fnum(r.get("tasks_retried"), 0),
                    fnum(r.get("replacement_workers"), 0), r.get("checksum", "n/a")])
    fd = demos.get("reactor_recovery_demo", [])
    if fd:
        L.append("## F. Recovery demo (first run)\n")
        L.append(table(["Scenario", "Checksum", "Processes", "Retries", "Replacements", "Checks ok / failed"],
                       [[s["title"], s["checksum"] or (s["ended"] or "n/a"), fnum(s["processes"], 0),
                         str(s["retries"]), str(s["replacements"]), f"{s['ok']} / {s['failed']}"] for s in fd[0]]))
        L.append(f"{len(fd)} run(s); checksums above are equal for the reference and recovered runs; the "
                 "exhausted case ends with a bounded error.\n")
    sect("T. Two permitted CPUs", [i for i in S if i.startswith("T-")],
         ["Case", "Wall ms", "Processes created", "Worker minor faults", "Checksum"],
         lambda r: [r["label"], wall(r), fnum(r.get("processes"), 0),
                    fnum(r.get("child_minflt"), 0), r.get("checksum", "n/a")],
         "CPU affinity limits CPU availability only; it does not reproduce the speed of an old processor. "
         "The 64 MiB memory budget is advisory, not kernel-enforced.")
    if charts:
        L.append("## Charts\n")
        L += [f"- [{c}](charts/{c})" for c in charts]
        L.append("")
    return "\n".join(L)

# ---------------------------------------------------------------- SVG charts (stdlib only)

PALETTE = ["#4C78A8", "#F58518", "#54A24B", "#B279A2", "#E45756"]

def nice_max(x):
    import math
    if x <= 0:
        return 1.0
    e = 10 ** math.floor(math.log10(x))
    for m in (1, 2, 2.5, 5, 10):
        if x <= m * e:
            return m * e

def svg_chart(path, title, config, ylabel, cats, series):
    """Grouped bars. series: {name: [(value, lo, hi) or None per category]}; lo/hi are min/max."""
    W, H, ml, mr, mt, mb = 880, 420, 70, 20, 70, 70
    top = nice_max(max((p[2] if p[2] is not None else p[0]) for s in series.values() for p in s if p))
    pw, ph = W - ml - mr, H - mt - mb
    y = lambda val: mt + ph * (1 - val / top)
    o = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="sans-serif" '
         f'font-size="12"><rect width="{W}" height="{H}" fill="white"/>',
         f'<text x="{ml}" y="24" font-size="16" font-weight="bold">{html.escape(title)}</text>',
         f'<text x="{ml}" y="44" fill="#555">{html.escape(config)}</text>',
         f'<text x="16" y="{mt + ph / 2}" transform="rotate(-90 16 {mt + ph / 2})" text-anchor="middle">'
         f'{html.escape(ylabel)}</text>']
    for i in range(6):
        val = top * i / 5
        o.append(f'<line x1="{ml}" x2="{W - mr}" y1="{y(val):.1f}" y2="{y(val):.1f}" stroke="#ddd"/>'
                 f'<text x="{ml - 6}" y="{y(val) + 4:.1f}" text-anchor="end">{val:g}</text>')
    gw = pw / len(cats)
    bw = gw * 0.7 / len(series)
    for ci, cat in enumerate(cats):
        gx = ml + ci * gw + gw * 0.15
        o.append(f'<text x="{ml + ci * gw + gw / 2:.1f}" y="{H - mb + 18}" text-anchor="middle">{html.escape(cat)}</text>')
        for si, (name, pts) in enumerate(series.items()):
            if not pts[ci]:
                continue
            val, lo, hi = pts[ci]
            x = gx + si * bw
            o.append(f'<rect x="{x:.1f}" y="{y(val):.1f}" width="{bw - 2:.1f}" height="{y(0) - y(val):.1f}" '
                     f'fill="{PALETTE[si % 5]}"/>')
            if lo is not None and hi is not None:  # min-max whisker
                cx = x + (bw - 2) / 2
                o.append(f'<line x1="{cx:.1f}" x2="{cx:.1f}" y1="{y(lo):.1f}" y2="{y(hi):.1f}" stroke="#222"/>'
                         f'<line x1="{cx - 3:.1f}" x2="{cx + 3:.1f}" y1="{y(hi):.1f}" y2="{y(hi):.1f}" stroke="#222"/>')
            ty = y(hi if hi is not None else val) - 5
            o.append(f'<text x="{x + (bw - 2) / 2:.1f}" y="{ty:.1f}" text-anchor="middle" font-size="11">{val:.4g}</text>')
    o.append(f'<line x1="{ml}" x2="{W - mr}" y1="{y(0):.1f}" y2="{y(0):.1f}" stroke="#222"/>')
    if len(series) > 1:
        for si, name in enumerate(series):
            lx = ml + si * 150
            o.append(f'<rect x="{lx}" y="{H - 24}" width="12" height="12" fill="{PALETTE[si % 5]}"/>'
                     f'<text x="{lx + 17}" y="{H - 14}">{html.escape(name)}</text>')
    o.append("</svg>")
    path.write_text("\n".join(o))

def make_charts(outDir, meta, S, demos):
    d = outDir / "charts"
    made = []
    def pt(r, k="wall"):
        if not r or "wall_med" not in r:
            return None
        return (r["wall_med"], r["wall_min"], r["wall_max"])
    def cfg(r, extra=""):
        # Configuration comes from the saved command line, so it cannot drift from what ran.
        t = r["command"].split()
        keep = ("--tasks", "--size", "--sizes", "--workers", "--max-workers", "--stages", "--reps")
        opts = " ".join(f"{k[2:]}={t[i + 1]}" for i, k in enumerate(t[:-1]) if k in keep)
        return f"{meta['git_describe']}{'+dirty' if meta['git_dirty'] else ''}, {r['workload']}: {opts}; {extra}median, whiskers min-max"
    def emit(name, *args):
        d.mkdir(exist_ok=True)
        svg_chart(d / name, *args)
        made.append(name)
    for wl, ttl in (("light", "Light tasks"), ("compute", "Compute tasks")):
        ms = [m for m in ("sequential", "fork", "exec", "pool", "threads") if f"A-{wl}-{m}" in S]
        if len(ms) == 5 and all(pt(S[f"A-{wl}-{m}"]) for m in ms):
            r = S[f"A-{wl}-fork"]
            emit(f"A_{wl}.svg", f"{ttl}: wall time by execution model", cfg(r),
                 "wall time (ms), lower is better", ms, {"wall": [pt(S[f"A-{wl}-{m}"]) for m in ms]})
    sizes = sorted({int(i.split("-")[1][:-1]) for i in S if i.startswith("B-")})
    if sizes and all(f"B-{k}k-{m}" in S and pt(S[f"B-{k}k-{m}"]) for k in sizes for m in ("pool", "shm")):
        emit("B_ipc.svg", "Data tasks: socket pool vs shared-memory pool",
             cfg(S[f"B-{sizes[0]}k-pool"], "size varies; "), "wall time (ms), lower is better",
             [f"{k} KiB" if k < 1024 else f"{k // 1024} MiB" for k in sizes],
             {m: [pt(S[f"B-{k}k-{m}"]) for k in sizes] for m in ("pool", "shm")})
    if all(k in S for k in ("C-fixed", "C-adaptive")) and S["C-fixed"].get("mean_workers") is not None:
        emit("C_workers.svg", "Staged arrivals: workers in use",
             cfg(S["C-fixed"], "same cap for both; "), "workers", ["mean", "peak"],
             {n: [(S[f"C-{n}"][k], None, None) for k in ("mean_workers", "peak_workers")] for n in ("fixed", "adaptive")})
    if all(S.get(k, {}).get("lat_p50_us") for k in ("C-fixed-lat", "C-adaptive-lat")):
        emit("C_latency.svg", "Staged arrivals: task latency from arrival",
             cfg(S["C-fixed-lat"], "latency runs; "), "latency (ms), lower is better", ["p50", "p95"],
             {n: [(S[f"C-{n}-lat"][k] / 1000, None, None) for k in ("lat_p50_us", "lat_p95_us")]
              for n in ("fixed", "adaptive")})
    if all(pt(S.get(k)) for k in ("D-shm", "D-retain")):
        emit("D_arena.svg", "Memory tasks, 4 workers: malloc per task vs reused arena",
             cfg(S["D-shm"]), "wall time (ms), lower is better", ["wall"],
             {"shm (malloc per task)": [pt(S["D-shm"])], "adaptive retain (arena)": [pt(S["D-retain"])]})
    pols = ("retain", "immediate", "adaptive")
    if all(pt(S.get(f"E-{p}")) for p in pols):
        emit("E_reclaim_time.svg", "Variable-size memory tasks: wall time by reclaim policy",
             cfg(S["E-retain"]), "wall time (ms), lower is better", ["wall"],
             {p: [pt(S[f"E-{p}"])] for p in pols})
    rd = demos.get("reactor_reclaim_demo", [])
    if rd and all(p in d_["policies"] for d_ in rd for p in pols):
        emit("E_reclaim_rss.svg", "Reclamation demo: worker resident memory as demand changes",
             f"{meta['git_describe']}, 1 persistent worker, observed RSS from /proc, median of {len(rd)} runs",
             "worker RSS (MiB), lower is better", ["after burst", "after small tasks", "after idle", "after 2nd burst"],
             {p: [(statistics.median(d_["policies"][p]["rss_kib"][i] for d_ in rd) / 1024, None, None)
                  for i in range(4)] for p in pols})
    return made

# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=("smoke", "full"), default="smoke")
    ap.add_argument("--bin", default=str(ROOT / "build"), help="build directory (default: build)")
    ap.add_argument("--out", default=str(ROOT / "results"), help="parent of the new result directory")
    ap.add_argument("--timeout", type=int, default=None, help="seconds per command (default 120 smoke, 300 full)")
    ap.add_argument("--only", default="", help="comma-separated group letters, for example A,B,T")
    ap.add_argument("--list", action="store_true", help="print the cases and exit")
    ap.add_argument("--analyze", metavar="DIR", help="rebuild summary, report and charts from saved raw files")
    a = ap.parse_args()

    if a.analyze:
        failed = analyze(Path(a.analyze))
        print(f"report: {Path(a.analyze) / 'report.md'}; {len(failed)} problem(s)")
        return 1 if failed else 0

    binDir = Path(a.bin)
    cpus = pick_cpus() if shutil.which("taskset") else None
    cases = build_cases(a.mode, cpus)
    if a.only:
        cases = [c for c in cases if c["group"] in a.only.upper().split(",")]
    if a.list:
        for c in cases:
            print(c["id"], " ".join(c["argv"]), f"[cpus {c['cpus']}]" if c["cpus"] else "")
        return 0
    missing = [n for n in {c["argv"][0] for c in cases} if not (binDir / n).exists()]
    if missing:
        print(f"error: missing {', '.join(sorted(missing))} in {binDir}; build first", file=sys.stderr)
        return 2
    timeout = a.timeout or (300 if a.mode == "full" else 120)

    outDir = new_dir(Path(a.out), a.mode)
    (outDir / "raw").mkdir()
    reps = sorted({c["reps"] for c in cases if c["kind"] == "bench"})
    env = environment(binDir, a.mode, cpus, "/".join(map(str, reps)) + " (per case)")
    (outDir / "environment.json").write_text(json.dumps(env, indent=1))
    (outDir / "cases.json").write_text(json.dumps(cases, indent=1))
    print(f"results: {outDir}  ({len(cases)} cases, timeout {timeout} s each)")
    bad = 0
    for n, c in enumerate(cases, 1):
        res = run_case(c, binDir, outDir, timeout)
        bad += res["status"] != "ok"
        print(f"[{n}/{len(cases)}] {c['id']}: {res['status']} in {res['seconds']} s", flush=True)
    failed = analyze(outDir)
    print(f"report: {outDir / 'report.md'}")
    for i, p in failed:
        print(f"FAILED {i}: {p}", file=sys.stderr)
    return 1 if failed or bad else 0

if __name__ == "__main__":
    sys.exit(main())
