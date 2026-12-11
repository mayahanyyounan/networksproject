"""analyze.py - turns the archived runs in results/ into tables and plots.

Usage: python3 analyze.py [results_dir]

Reads every results/<scenario>_<YYYYMMDD_HHMMSS>_run<k>/ folder (server_summary.csv +
worker_*_summary.csv), groups the runs by scenario and writes to analysis/:
  all_runs.csv            one row per run (raw data)
  summary_stats.csv       min / median / max per scenario and metric
  *.png                   bar charts per scenario, plus loss-sweep line plots
Tip: move old results out of results/ first so they are not mixed into the statistics.
"""
import csv
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

BASE = Path(__file__).resolve().parent
RESULTS = Path(sys.argv[1]) if len(sys.argv) > 1 else BASE / "results"
OUT = BASE / "analysis"
RUN_RE = re.compile(r"^(?P<name>.+)_(?P<stamp>\d{8}_\d{6})_run(?P<k>\d+)$")
SWEEP_RE = re.compile(r"^sweep_loss(\d+)$")

# (key, label)
METRICS = [
    ("time_s", "total_completion_time (s)"),
    ("reassigned", "reassigned_task_count"),
    ("dup", "duplicate_results_dropped"),
    ("corrupt", "corrupt_packets"),
    ("retrans", "worker result retransmits"),
    ("gave_up", "worker gave up"),
    ("idle_ms", "worker_idle_time (ms, all workers)"),
    ("compute_ms", "worker compute time (ms, all workers)"),
    ("frags_sent", "fragments sent"),
    ("fragmented", "fragmented dispatches reassembled"),
]
BAR_PLOTS = ["time_s", "reassigned", "dup", "retrans"]
SWEEP_PLOTS = ["reassigned", "time_s", "dup", "retrans"]
PREFERRED_ORDER = ["baseline", "worker_crash", "loss10", "delayed_ack", "frag", "frag_loss10"]


def fnum(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def last_row(path):
    if not path.exists():
        return None
    with path.open("r", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return rows[-1] if rows else None


def load():
    data = defaultdict(list)
    if not RESULTS.exists():
        sys.exit(f"No results folder at {RESULTS}")
    for d in sorted(RESULTS.iterdir()):
        m = RUN_RE.match(d.name) if d.is_dir() else None
        if not m:
            continue
        row = last_row(d / "server_summary.csv")
        if not row:
            continue
        rec = {
            "scenario": m["name"], "stamp": m["stamp"], "run": int(m["k"]),
            "time_s": fnum(row.get("total_completion_time_s")),
            "reassigned": fnum(row.get("reassigned_task_count")),
            "dup": fnum(row.get("duplicate_results_dropped")),
            "corrupt": fnum(row.get("corrupt_packets")),
            "frags_sent": fnum(row.get("fragments_sent")),   # missing in old runs -> 0
            "retrans": 0.0, "gave_up": 0.0, "idle_ms": 0.0, "compute_ms": 0.0, "fragmented": 0.0,
            "pcap": int((d / "capture.pcap").exists()),
        }
        for wf in sorted(d.glob("worker_*_summary.csv")):
            w = last_row(wf)
            if w:
                rec["retrans"] += fnum(w.get("result_retransmits"))
                rec["gave_up"] += fnum(w.get("gave_up"))
                rec["idle_ms"] += fnum(w.get("idle_ms"))
                rec["compute_ms"] += fnum(w.get("compute_ms"))
                rec["fragmented"] += fnum(w.get("fragmented_dispatches"))
        data[m["name"]].append(rec)
    return data


def stats(values):
    return min(values), statistics.median(values), max(values)


def write_tables(data):
    OUT.mkdir(exist_ok=True)
    with (OUT / "all_runs.csv").open("w", newline="", encoding="utf-8") as f:
        cols = ["scenario", "stamp", "run", "pcap"] + [k for k, _ in METRICS]
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for name in sorted(data):
            for r in data[name]:
                w.writerow({c: r[c] for c in cols})

    header = ["scenario", "runs", "pcaps"]
    for k, _ in METRICS:
        header += [f"{k}_min", f"{k}_median", f"{k}_max"]
    with (OUT / "summary_stats.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        for name in ordered(data):
            recs = data[name]
            line = [name, len(recs), sum(r["pcap"] for r in recs)]
            for k, _ in METRICS:
                lo, med, hi = stats([r[k] for r in recs])
                line += [round(lo, 3), round(med, 3), round(hi, 3)]
            w.writerow(line)

    print(f"\n{'scenario':<18}{'runs':>5}{'pcaps':>6}   time_s (min/med/max)      reassigned (min/med/max)")
    for name in ordered(data):
        recs = data[name]
        t = stats([r["time_s"] for r in recs])
        re_ = stats([r["reassigned"] for r in recs])
        print(f"{name:<18}{len(recs):>5}{sum(r['pcap'] for r in recs):>6}   "
              f"{t[0]:6.2f}/{t[1]:6.2f}/{t[2]:6.2f}      {re_[0]:5.0f}/{re_[1]:5.0f}/{re_[2]:5.0f}")


def ordered(data):
    names = list(data)
    pref = [n for n in PREFERRED_ORDER if n in names]
    sweep = sorted((n for n in names if SWEEP_RE.match(n)), key=lambda n: int(SWEEP_RE.match(n)[1]))
    rest = sorted(n for n in names if n not in pref and n not in sweep)
    return pref + rest + sweep


def make_plots(data):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("\n[!] matplotlib not installed - tables written, plots skipped (pip install matplotlib).")
        return

    label = dict(METRICS)
    main = [n for n in ordered(data) if not SWEEP_RE.match(n)]

    # bar charts: median bar, whiskers = min..max, dots = individual runs
    for key in BAR_PLOTS:
        if not main:
            break
        fig, ax = plt.subplots(figsize=(max(6, 1.4 * len(main)), 4))
        for i, name in enumerate(main):
            vals = [r[key] for r in data[name]]
            lo, med, hi = stats(vals)
            ax.bar(i, med, color="#4C78A8", alpha=0.85)
            ax.errorbar(i, med, yerr=[[med - lo], [hi - med]], fmt="none", ecolor="black", capsize=5)
            ax.scatter([i] * len(vals), vals, color="black", s=10, zorder=3)
        ax.set_xticks(range(len(main)))
        ax.set_xticklabels(main, rotation=30, ha="right")
        ax.set_ylabel(label[key])
        ax.set_title(f"{label[key]} per scenario (median, min-max)")
        fig.tight_layout()
        fig.savefig(OUT / f"bar_{key}.png", dpi=150)
        plt.close(fig)

    # loss sweep line plots
    sweep = sorted((n for n in data if SWEEP_RE.match(n)), key=lambda n: int(SWEEP_RE.match(n)[1]))
    if sweep:
        xs = [int(SWEEP_RE.match(n)[1]) for n in sweep]
        for key in SWEEP_PLOTS:
            meds, los, his = [], [], []
            for n in sweep:
                lo, med, hi = stats([r[key] for r in data[n]])
                meds.append(med); los.append(med - lo); his.append(hi - med)
            fig, ax = plt.subplots(figsize=(6, 4))
            ax.errorbar(xs, meds, yerr=[los, his], marker="o", capsize=5, color="#E45756")
            for n, x in zip(sweep, xs):
                ax.scatter([x] * len(data[n]), [r[key] for r in data[n]], color="black", s=10, zorder=3)
            ax.set_xlabel("packet loss (%)")
            ax.set_ylabel(label[key])
            ax.set_title(f"Network loss vs {label[key]}")
            ax.grid(alpha=0.3)
            fig.tight_layout()
            fig.savefig(OUT / f"sweep_loss_vs_{key}.png", dpi=150)
            plt.close(fig)
    print(f"\nPlots saved in {OUT}/")


if __name__ == "__main__":
    data = load()
    if not data:
        sys.exit("No run folders found (expected results/<scenario>_<stamp>_run<k>/).")
    write_tables(data)
    make_plots(data)
