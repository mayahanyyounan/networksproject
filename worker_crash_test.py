"""
worker_crash_test.py
Automated Worker Crash scenario for Project 2: RJDAP

Scenario:
- 1 Command Hub server + 4 workers
- Worker 1 is hard-killed right after it receives a task
- Server must detect the failure, reassign the unfinished work to workers 2/3/4,
  and all 1,000 tasks must complete.

Usage:  sudo python3 worker_crash_test.py [runs]   (default 1 run; use 5 for the report)
Root + tcpdump are needed only for the pcap; without them the test still runs.
Every run is archived in results/worker_crash_<timestamp>_run<k>/ (incl. capture.pcap).
"""

import csv
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

BASE = Path(__file__).resolve().parent

SERVER_IP = "127.0.0.1"
SERVER_PORT = 12000
TOTAL_TASKS = 1000
NUM_WORKERS = 4
CRASH_WORKER_ID = 1
IFACE = "lo"

SERVER_TIMEOUT = 90          # max seconds for the whole workload
WORKER_QUIT_AFTER = 4        # worker exits this many seconds after the server goes quiet
WORKER_EXIT_TIMEOUT = 15     # must be > WORKER_QUIT_AFTER so workers exit by themselves
DISPATCH_WAIT_TIMEOUT = 15
CRASH_DELAY_SECONDS = 5
TEMP_WORKER_FILE = BASE / "_worker1_crash_temp.py"


def banner(msg):
    print("\n" + "=" * 65)
    print(f" {msg}")
    print("=" * 65)


def kill(process):
    if process is not None and process.poll() is None:
        process.kill()


def is_root():
    return hasattr(os, "geteuid") and os.geteuid() == 0


def create_delayed_worker():
    """Temporary copy of worker.py that sleeps just before computing, so the
    test can hard-kill Worker 1 while it is holding a task. worker.py itself
    is never modified."""
    source = BASE / "worker.py"
    if not source.exists():
        raise FileNotFoundError("worker.py was not found next to this script.")

    lines = source.read_text(encoding="utf-8").splitlines(keepends=True)
    for i, line in enumerate(lines):
        if "found, value = compute(start, end, prefix)" in line:
            indent = line[: len(line) - len(line.lstrip())]
            lines.insert(i, f"{indent}time.sleep({CRASH_DELAY_SECONDS})  # crash-test delay\n")
            TEMP_WORKER_FILE.write_text("".join(lines), encoding="utf-8")
            return
    raise RuntimeError("Could not find the compute line in worker.py.")


def worker1_dispatch_tasks():
    """Task ids that Worker 1 has received (from its own CSV log)."""
    tasks = set()
    path = BASE / "worker_1_log.csv"
    if not path.exists():
        return tasks
    try:
        with path.open("r", newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                if (row.get("direction", "").upper() == "RECV"
                        and row.get("type", "").upper() == "DISPATCH"):
                    tasks.add(int(row["task_id"]))
    except (OSError, csv.Error, ValueError, KeyError):
        pass
    return tasks


def read_task_results():
    """server_tasks.csv -> {task_id: completing_worker}"""
    results = {}
    path = BASE / "server_tasks.csv"
    if not path.exists():
        return results
    with path.open("r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            results[int(row["task_id"])] = int(row["completed_by_worker"])
    return results


def archive(run_dir):
    run_dir.mkdir(parents=True, exist_ok=True)
    names = ["server_log.csv", "server_summary.csv", "server_tasks.csv", "_run_capture.pcap"]
    names += [p.name for p in BASE.glob("worker_*_log.csv")]
    names += [p.name for p in BASE.glob("worker_*_summary.csv")]
    names += [p.name for p in BASE.glob("_run_*.txt")]
    for name in names:
        src = BASE / name
        if src.exists():
            dest = "capture.pcap" if name == "_run_capture.pcap" else name
            shutil.copy2(src, run_dir / dest)


def run_once(run_id, stamp):
    server = None
    capture = None
    workers = []
    handles = []
    temp_created = False
    crash_confirmed = False

    # remove leftovers from a previous run so we never read stale data
    for stale in ["server_tasks.csv", "server_summary.csv", "server_log.csv", "_run_capture.pcap"]:
        (BASE / stale).unlink(missing_ok=True)
    for pattern in ["_run_*.txt", "worker_*_log.csv", "worker_*_summary.csv"]:
        for p in BASE.glob(pattern):
            p.unlink()

    def spawn(args, outname):
        out = open(BASE / outname, "w", encoding="utf-8")
        handles.append(out)
        return subprocess.Popen([sys.executable, "-u", *args], stdout=out,
                                stderr=subprocess.STDOUT, cwd=BASE)

    try:
        banner(f"RJDAP WORKER CRASH TEST  (run {run_id})")

        create_delayed_worker()
        temp_created = True

        if is_root() and shutil.which("tcpdump"):
            capture = subprocess.Popen(
                ["tcpdump", "-i", IFACE, "-U", "-w", str(BASE / "_run_capture.pcap"),
                 "udp", "port", str(SERVER_PORT)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            time.sleep(0.7)
        else:
            print("  (no pcap: needs root + tcpdump -> run with sudo)")

        print("[1/4] Starting server...")
        server = spawn(["server.py", str(SERVER_PORT)], "_run_server.txt")
        time.sleep(0.5)
        if server.poll() is not None:
            print("[ERROR] Server failed to start (see _run_server.txt).")
            return False

        print(f"[2/4] Starting {NUM_WORKERS} workers...")
        for wid in range(1, NUM_WORKERS + 1):
            script = TEMP_WORKER_FILE.name if wid == CRASH_WORKER_ID else "worker.py"
            w = spawn([script, SERVER_IP, str(SERVER_PORT), str(wid),
                       str(WORKER_QUIT_AFTER)], f"_run_worker{wid}.txt")
            workers.append((wid, w))
            time.sleep(0.08)

        print("[3/4] Waiting for Worker 1 to receive a task, then killing it...")
        deadline = time.time() + DISPATCH_WAIT_TIMEOUT
        while time.time() < deadline and not worker1_dispatch_tasks():
            if workers[0][1].poll() is not None:
                break
            time.sleep(0.02)

        if worker1_dispatch_tasks() and workers[0][1].poll() is None:
            kill(workers[0][1])
            workers[0][1].wait(timeout=WORKER_EXIT_TIMEOUT)
            crash_confirmed = True
            print("  -> Worker 1 hard-killed while holding a task.")
        else:
            print("  -> [ERROR] Worker 1 never received a task; run is invalid.")

        print("[4/4] Waiting for the server to finish all tasks...")
        server_ok = True
        try:
            server.wait(timeout=SERVER_TIMEOUT)
        except subprocess.TimeoutExpired:
            print(f"  -> [ERROR] Server did not finish within {SERVER_TIMEOUT}s.")
            kill(server)
            server_ok = False

        for wid, w in workers[1:]:
            try:
                w.wait(timeout=WORKER_EXIT_TIMEOUT)
            except subprocess.TimeoutExpired:
                print(f"  -> [WARNING] Worker {wid} did not exit by itself; killing it.")
                kill(w)

        for h in handles:
            h.flush()

        srv_out = (BASE / "_run_server.txt").read_text(encoding="utf-8", errors="replace")

        banner("SERVER OUTPUT (last lines)")
        print("\n".join(srv_out.strip().splitlines()[-6:]))

        banner("ACCEPTANCE CRITERIA")
        completed_msg = f"All {TOTAL_TASKS} tasks completed" in srv_out
        results = read_task_results()
        all_done = server_ok and completed_msg and len(results) == TOTAL_TASKS \
            and set(results) == set(range(1, TOTAL_TASKS + 1))

        reassigned = None
        for line in srv_out.splitlines():
            if line.startswith("reassigned:"):
                try:
                    reassigned = int(line.split("reassigned:", 1)[1].split()[0])
                except (ValueError, IndexError):
                    pass
        reassigned_ok = reassigned is not None and reassigned > 0

        held = worker1_dispatch_tasks()
        taken_over = bool(held) and all(
            tid in results and results[tid] != CRASH_WORKER_ID
            and results[tid] in range(2, NUM_WORKERS + 1) for tid in held)

        split = {wid: sum(1 for v in results.values() if v == wid)
                 for wid in range(1, NUM_WORKERS + 1)}

        checks = [
            ("Worker 1 hard-killed mid-task", crash_confirmed),
            (f"All {TOTAL_TASKS} tasks completed (unique ids)", all_done),
            (f"Tasks reassigned (count: {reassigned})", reassigned_ok),
            (f"Worker 1's tasks {sorted(held)} finished by workers 2/3/4", taken_over),
        ]
        for text, ok in checks:
            print(f"  {'PASS' if ok else 'FAIL'}  {text}")
        print(f"  Tasks completed per worker: {split}")

        passed = all(ok for _, ok in checks)
        print(">>> RUN PASSED <<<" if passed else ">>> RUN FAILED <<<")
        return passed

    finally:
        kill(server)
        for _, w in workers:
            kill(w)
        if capture is not None:
            try:
                capture.terminate()
                capture.wait(timeout=5)
            except Exception:
                kill(capture)
        for h in handles:
            h.close()
        if temp_created:
            TEMP_WORKER_FILE.unlink(missing_ok=True)
        archive(BASE / "results" / f"worker_crash_{stamp}_run{run_id}")


if __name__ == "__main__":
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    passed = 0
    for k in range(1, runs + 1):
        if run_once(k, stamp):
            passed += 1
        time.sleep(1.0)  # let the port settle between runs
    print(f"\n{passed}/{runs} runs passed. Logs archived under results/")
    sys.exit(0 if passed == runs else 1)
