"""Scenario 1: Baseline LAN (no netem). Zero duplicate executions. Usage: python3 test_baseline.py [runs]"""
from harness import TOTAL_TASKS, run_scenario


def check(m):
    return [
        (f"All {TOTAL_TASKS} tasks completed (unique ids)", m["all_done"]),
        (f"Zero duplicate results ({m['dup']} dropped)", m["dup"] == 0),
        (f"Zero duplicate executions (workers computed {m['computed']})", m["computed"] == TOTAL_TASKS),
    ]


if __name__ == "__main__":
    run_scenario("baseline", check, netem=None, worker_quit=3)