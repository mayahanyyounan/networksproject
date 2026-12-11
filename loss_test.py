"""Scenario 3: Severe loss (netem loss 10%). Usage: sudo python3 test_loss.py [runs]"""
from harness import TOTAL_TASKS, run_scenario


def check(m):
    return [
        (f"All {TOTAL_TASKS} tasks completed (unique ids)", m["all_done"]),
        ("No task result counted twice",
         len(m["done_ids"]) == len(set(m["done_ids"])) == TOTAL_TASKS),
        (f"Duplicate suppression triggered ({m['dup']} dropped)", m["dup"] > 0),
        ("Workers survived (no tracebacks)", not m["crashed"]),
    ]


if __name__ == "__main__":
    run_scenario("loss10", check, netem=["loss", "10%"], worker_quit=5)
