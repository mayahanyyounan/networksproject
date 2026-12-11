"""
harness.py - shared engine behind the RJDAP scenario tests (baseline, crash, loss,
delayed ACKs, fragmentation, loss sweep).

Run inside WSL2/Linux. Tests that use netem / tcpdump need root:  sudo python3 test_loss.py 5
Every run is archived in results/<scenario>_<timestamp>_run<k>/ (logs, CSVs, pcap) and a
per-scenario summary CSV (results/<scenario>_<timestamp>_summary.csv) gets one row per run.

run_scenario(name, check, netem=None, worker_quit=5, server_timeout=180,
             pad_bytes=0, crash=None)
  pad_bytes : passed to server.py as 2nd argument (forces fragmentation when > ~480)
  crash     : (worker_id, after_tasks_done) -> hard-kill that worker once the server
              has reported that many finished tasks (e.g. crash=(1, 300))
"""
import csv
import os
import re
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
IFACE = "lo"


def banner(msg):
    print("\n" + "=" * 65 + f"\n {msg}\n" + "=" * 65)


def is_root():
    return hasattr(os, "geteuid") and os.geteuid() == 0


def kill(p):
    if p is not None and p.poll() is None:
        p.kill()


def tc(*args):
    try:
        return subprocess.run(["tc", *args], capture_output=True, text=True)
    except FileNotFoundError:
        return subprocess.CompletedProcess(args, 127, "", "tc not found (sudo apt install iproute2)")


def netem_apply(opts):
    tc("qdisc", "del", "dev", IFACE, "root")  # clear leftovers
    # opts is either simple netem options (["loss", "10%"]) or a list of full tc commands
    cmds = opts if opts and isinstance(opts[0], list) else [["qdisc", "add", "dev", IFACE, "root", "netem", *opts]]
    for c in cmds:
        r = tc(*c)
        if r.returncode != 0:
            print("[ERROR] tc %s failed: %s" % (" ".join(c), r.stderr.strip()))
            netem_clear()
            return False
    return True


def netem_clear():
    tc("qdisc", "del", "dev", IFACE, "root")


def read(name):
    p = BASE / name
    return p.read_text(encoding="utf-8", errors="replace") if p.exists() else ""


def num(pattern, text, default=None):
    m = re.search(pattern, text)
    return int(m.group(1)) if m else default


def numf(pattern, text, default=0.0):
    m = re.search(pattern, text)
    return float(m.group(1)) if m else default


def read_task_results():
    results = {}
    p = BASE / "server_tasks.csv"
    if p.exists():
        with p.open("r", newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                results[int(row["task_id"])] = int(row["completed_by_worker"])
    return results


def last_summary_row():
    p = BASE / "server_summary.csv"
    if not p.exists():
        return None
    with p.open("r", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return rows[-1] if rows else None


def clean_stale():
    """Remove outputs of a previous run so nothing stale leaks into this one."""
    for stale in ["server_tasks.csv", "server_summary.csv", "server_log.csv", "_run_capture.pcap"]:
        (BASE / stale).unlink(missing_ok=True)
    for pattern in ["_run_*.txt", "worker_*_log.csv", "worker_*_summary.csv"]:
        for p in BASE.glob(pattern):
            p.unlink()


def archive(run_dir):
    run_dir.mkdir(parents=True, exist_ok=True)
    names = ["server_log.csv", "server_summary.csv", "server_tasks.csv", "_run_capture.pcap"]
    names += [p.name for p in BASE.glob("worker_*_log.csv")]
    names += [p.name for p in BASE.glob("worker_*_summary.csv")]
    names += [p.name for p in BASE.glob("_run_*.txt")]
    for n in names:
        if (BASE / n).exists():
            dest = "capture.pcap" if n == "_run_capture.pcap" else n
            shutil.copy2(BASE / n, run_dir / dest)


def run_once(name, run_id, stamp, netem, check, worker_quit, server_timeout,
             pad_bytes=0, crash=None):
    server, capture, workers, handles = None, None, [], []
    m = None
    passed = False

    clean_stale()

    def spawn(args, outname):
        out = open(BASE / outname, "w", encoding="utf-8")
        handles.append(out)
        return subprocess.Popen([sys.executable, "-u", *args], stdout=out,
                                stderr=subprocess.STDOUT, cwd=BASE)

    try:
        banner(f"RJDAP {name.upper()} TEST (run {run_id})")

        if netem:
            if not is_root():
                print("[ERROR] netem needs root. Run: sudo python3 <test>.py")
                return False, None
            if not netem_apply(netem):
                return False, None
            if isinstance(netem[0], list):
                for c in netem:
                    print("  netem: tc " + " ".join(c))
            else:
                print("  netem: tc qdisc add dev %s root netem %s" % (IFACE, " ".join(netem)))

        if is_root() and shutil.which("tcpdump"):
            capture = subprocess.Popen(
                ["tcpdump", "-i", IFACE, "-U", "-w", str(BASE / "_run_capture.pcap"),
                 "udp", "port", str(SERVER_PORT)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            time.sleep(0.7)
        else:
            print("  (no pcap: needs root + tcpdump)")

        print("[1/3] Starting server..." + (f" (pad {pad_bytes} bytes)" if pad_bytes else ""))
        server = spawn(["server.py", str(SERVER_PORT), str(pad_bytes)], "_run_server.txt")
        time.sleep(0.5)
        if server.poll() is not None:
            print("[ERROR] Server failed to start (see _run_server.txt).")
            return False, None

        print(f"[2/3] Starting {NUM_WORKERS} workers...")
        for wid in range(1, NUM_WORKERS + 1):
            w = spawn(["worker.py", SERVER_IP, str(SERVER_PORT), str(wid), str(worker_quit)],
                      f"_run_worker{wid}.txt")
            workers.append((wid, w))
            time.sleep(0.08)

        print("[3/3] Running the 1,000-task workload...")
        server_ok = True
        unclean = []
        crash_pending = crash is not None
        deadline = time.time() + server_timeout
        while server.poll() is None:
            if time.time() > deadline:
                print(f"  -> [ERROR] server did not finish within {server_timeout}s")
                kill(server)
                server_ok = False
                break
            if crash_pending:
                done_now = len(re.findall(r"^Task \d+ done by worker", read("_run_server.txt"), re.M))
                if done_now >= crash[1]:
                    victim = dict(workers)[crash[0]]
                    kill(victim)
                    crash_pending = False
                    print(f"  -> HARD-KILLED worker {crash[0]} after {done_now} tasks were done")
            time.sleep(0.1)

        for wid, w in workers:
            try:
                w.wait(timeout=worker_quit + 8)
            except subprocess.TimeoutExpired:
                print(f"  -> [WARNING] worker {wid} did not exit by itself; killing it")
                unclean.append(wid)
                kill(w)
        for h in handles:
            h.flush()

        server_out = read("_run_server.txt")
        worker_outs = [read(f"_run_worker{wid}.txt") for wid, _ in workers]
        results = read_task_results()
        row = last_summary_row() or {}

        def f(key, pattern):
            if row.get(key) not in (None, ""):
                return float(row[key])
            return num(pattern, server_out, -1)

        m = dict(
            all_done=server_ok and f"All {TOTAL_TASKS} tasks completed" in server_out
            and set(results) == set(range(1, TOTAL_TASKS + 1)),
            done_ids=[int(x) for x in re.findall(r"^Task (\d+) done by worker", server_out, re.M)],
            time=f("total_completion_time_s", r"total_completion_time:\s*([\d.]+)"),
            reassigned=int(f("reassigned_task_count", r"reassigned:\s*(\d+)")),
            dup=int(f("duplicate_results_dropped", r"duplicates dropped:\s*(\d+)")),
            corrupt=int(f("corrupt_packets", r"corrupt packets:\s*(\d+)")),
            frags_sent=int(f("fragments_sent", r"fragments_sent:\s*(\d+)")),
            computed=sum(num(r"tasks computed\s*:\s*(\d+)", o, 0) for o in worker_outs),
            retrans=sum(num(r"result retransmits\s*:\s*(\d+)", o, 0) for o in worker_outs),
            gave_up=sum(num(r"gave up on\s*:\s*(\d+)", o, 0) for o in worker_outs),
            fragmented=sum(num(r"fragmented dispatches\s*:\s*(\d+)", o, 0) for o in worker_outs),
            idle_ms=sum(numf(r"idle time \(ms\)\s*:\s*([\d.]+)", o) for o in worker_outs),
            compute_ms=sum(numf(r"compute time \(ms\)\s*:\s*([\d.]+)", o) for o in worker_outs),
            pad_bytes=pad_bytes,
            crash_done=(crash is not None and not crash_pending),
            crashed="Traceback" in (server_out + "".join(worker_outs)),
            clean_exit=server_ok and not unclean,
        )

        banner("RESULTS")
        print(f"  time {m['time']:.2f}s | reassigned {m['reassigned']} | duplicates dropped "
              f"{m['dup']} | corrupt {m['corrupt']} | worker retransmits {m['retrans']} | "
              f"gave up {m['gave_up']} | tasks computed {m['computed']}")
        print(f"  fragments sent {m['frags_sent']} | reassembled dispatches {m['fragmented']} | "
              f"idle {m['idle_ms']:.0f} ms | compute {m['compute_ms']:.0f} ms")
        banner("ACCEPTANCE CRITERIA")
        checks = check(m)
        for text, ok in checks:
            print(f"  {'PASS' if ok else 'FAIL'}  {text}")
        passed = all(ok for _, ok in checks)
        print(">>> RUN PASSED <<<" if passed else ">>> RUN FAILED <<<")
        return passed, m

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
        if netem:
            netem_clear()
        for h in handles:
            h.close()
        archive(BASE / "results" / f"{name}_{stamp}_run{run_id}")


SUMMARY_HEADER = ["run", "passed", "total_completion_time_s", "reassigned_task_count",
                  "duplicate_results_dropped", "corrupt_packets", "worker_retransmits",
                  "worker_gave_up", "tasks_computed", "fragments_sent",
                  "fragmented_dispatches", "worker_idle_time_ms", "worker_compute_time_ms",
                  "pad_bytes"]


def run_scenario(name, check, netem=None, worker_quit=5, server_timeout=180,
                 pad_bytes=0, crash=None):
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    rows, passed_runs = [], 0
    for k in range(1, runs + 1):
        ok, m = run_once(name, k, stamp, netem, check, worker_quit, server_timeout,
                         pad_bytes, crash)
        passed_runs += bool(ok)
        if m:
            rows.append([k, int(ok), m["time"], m["reassigned"], m["dup"], m["corrupt"],
                         m["retrans"], m["gave_up"], m["computed"], m["frags_sent"],
                         m["fragmented"], round(m["idle_ms"], 1), round(m["compute_ms"], 1),
                         m["pad_bytes"]])
        time.sleep(1.0)

    out = BASE / "results" / f"{name}_{stamp}_summary.csv"
    out.parent.mkdir(exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(SUMMARY_HEADER)
        w.writerows(rows)
    print(f"\n{passed_runs}/{runs} runs passed. Summary: {out}")
    sys.exit(0 if passed_runs == runs else 1)
