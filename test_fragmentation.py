"""Scenario 5a: Fragmentation, normal network.
Every dispatch is padded with 1200 bytes -> 1212-byte payload -> 3 fragments of <=512-byte packets.
Usage: sudo python3 test_fragmentation.py [runs]
"""
from harness import TOTAL_TASKS, run_scenario

PAD_BYTES = 1200


def check(m):
    return [
        (f"All {TOTAL_TASKS} tasks completed (unique ids)", m["all_done"]),
        (f"Server sent fragments ({m['frags_sent']} >= {3 * TOTAL_TASKS})",
         m["frags_sent"] >= 3 * TOTAL_TASKS),
        (f"Workers reassembled fragmented dispatches ({m['fragmented']} >= {TOTAL_TASKS})",
         m["fragmented"] >= TOTAL_TASKS),
        ("No task result counted twice",
         len(m["done_ids"]) == len(set(m["done_ids"])) == TOTAL_TASKS),
        ("Workers survived (no tracebacks)", not m["crashed"]),
    ]


if __name__ == "__main__":
    run_scenario("frag", check, pad_bytes=PAD_BYTES, worker_quit=5)
