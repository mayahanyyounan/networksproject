"""Loss sweep: runs the full 1,000-task workload at 0, 5, 10, 15 and 20% packet loss.
Feeds the "Network Loss vs. Reassignment Count" plot (analyze.py).
Usage: sudo python3 test_loss_sweep.py [runs_per_level]     (default 1; 3-5 for the report)

Each level is archived as results/sweep_loss<N>_<stamp>_run<k>/ and gets its own summary CSV.
"""
import csv
import sys
import time
from datetime import datetime

from harness import BASE, SUMMARY_HEADER, TOTAL_TASKS, run_once

LEVELS = [0, 5, 10, 15, 20]
WORKER_QUIT = 5
SERVER_TIMEOUT = 600   # 20% loss can need several minutes per run


def check(m):
    return [
        (f"All {TOTAL_TASKS} tasks completed (unique ids)", m["all_done"]),
        ("No task result counted twice",
         len(m["done_ids"]) == len(set(m["done_ids"])) == TOTAL_TASKS),
        ("Workers survived (no tracebacks)", not m["crashed"]),
    ]


def main():
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    # optional 2nd argument: comma-separated loss levels, e.g.  sudo python3 test_loss_sweep.py 3 20
    levels = [int(x) for x in sys.argv[2].split(",")] if len(sys.argv) > 2 else LEVELS
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = BASE / "results"
    out_dir.mkdir(exist_ok=True)
    failed = 0

    for loss in levels:
        name = f"sweep_loss{loss}"
        netem = ["loss", f"{loss}%"] if loss else None
        rows = []
        for k in range(1, runs + 1):
            ok, m = run_once(name, k, stamp, netem, check, WORKER_QUIT, SERVER_TIMEOUT)
            failed += (not ok)
            if m:
                rows.append([k, int(ok), m["time"], m["reassigned"], m["dup"], m["corrupt"],
                             m["retrans"], m["gave_up"], m["computed"], m["frags_sent"],
                             m["fragmented"], round(m["idle_ms"], 1), round(m["compute_ms"], 1),
                             m["pad_bytes"]])
            time.sleep(1.0)

        path = out_dir / f"{name}_{stamp}_summary.csv"
        with path.open("w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(SUMMARY_HEADER)
            w.writerows(rows)
        print(f"\n[sweep] loss {loss}% done -> {path}")

    total = runs * len(levels)
    print(f"\n{total - failed}/{total} sweep runs passed.")
    sys.exit(0 if failed == 0 else 1)


if __name__ == "__main__":
    main()
