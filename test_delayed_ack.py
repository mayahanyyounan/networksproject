"""
Scenario 4: Delayed ACKs - netem delay 150ms on SERVER OUTBOUND traffic only.
Usage: sudo python3 test_delayed_ack.py [runs]

On loopback every packet goes through 'lo', so a plain netem would delay both directions.
Instead a prio qdisc sends only UDP packets whose SOURCE port is the server's (12000) into
a band that has the 150 ms netem delay; worker -> server packets are not delayed.
"""
from harness import IFACE, SERVER_PORT, TOTAL_TASKS, run_scenario

NETEM = [
    ["qdisc", "add", "dev", IFACE, "root", "handle", "1:", "prio", "bands", "3"],
    ["qdisc", "add", "dev", IFACE, "parent", "1:3", "handle", "30:", "netem", "delay", "150ms"],
    ["filter", "add", "dev", IFACE, "protocol", "ip", "parent", "1:", "prio", "1", "u32",
     "match", "ip", "protocol", "17", "0xff",
     "match", "ip", "sport", str(SERVER_PORT), "0xffff",
     "flowid", "1:3"],
]


def check(m):
    return [
        (f"All {TOTAL_TASKS} tasks completed (unique ids)", m["all_done"]),
        ("Workers did not crash (no tracebacks)", not m["crashed"]),
        ("Workers exited on their own (no endless retransmission)", m["clean_exit"]),
        (f"No worker gave up on a result ({m['gave_up']} gave up)", m["gave_up"] == 0),
    ]


if __name__ == "__main__":
    run_scenario("delayed_ack", check, netem=NETEM, worker_quit=5, server_timeout=240)
