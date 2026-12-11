# RJDAP_FLEET
## Reliable Job Dispatch & Aggregation Protocol (Distributed Fleet Defense)


Demo videos (access: "anyone with the link can view"):
- Phase 1 demo: https://drive.google.com/file/d/1G-AD2a-4aosKT6-YLWkZu9ea5ASJ9Vty/view?usp=drive_link
- Phase 3 final demo (<= 10 min): 

---

## 1. Project Overview

RJDAP_FLEET is a custom application-layer protocol over UDP that distributes stateless compute tasks from a central Command Hub (server) to a pool of worker nodes, with exactly-once result accounting despite loss, delay, duplication and worker crashes.

The workload is a SHA-256 search: each task gives a worker a numeric range [start, end) and a 16-bit target prefix. The worker returns the first n whose SHA-256 (of the 4-byte big-endian n) starts with that prefix, or "not found".

## 2. Project Files

| File | Purpose |
|---|---|
| `protocol.py` | Header layout, message types, CRC32 checksum, payload encode/decode, fragmentation helpers |
| `server.py` | Command Hub: registration, task queue, dispatch, timeouts, reassignment, duplicate suppression, CSV output |
| `worker.py` | Compute node: join, heartbeat thread, compute, result retransmission with backoff, fragment reassembly, dedup cache |
| `harness.py` | Shared test engine: netem setup/teardown, tcpdump capture, process launching, acceptance checks, archiving, summary CSV |
| `baseline_test.py` | Baseline scenario (no impairment) |
| `worker_crash_test.py` | Worker Crash scenario |
| `loss_test.py` | Severe Loss scenario (`loss 10%`) |
| ` test_delayed_ack.py` | Delayed ACKs scenario (`delay 150ms` on server outbound) |
| `run_experiments.sh` | Runs every scenario N times |
| `analyze.py` | Rebuilds all plots from the CSVs |

## 3. Protocol Design

**Name / version:** RJDAP_FLEET v1 | **Transport:** UDP only | **Max packet payload:** 512 bytes | **Header:** 20 bytes

### 3.1 Header (network byte order, `struct` format `!BBHIBBBIIB`)

| Offset | Field | Size | Description |
|---|---|---|---|
| 0 | Version | 1 B | Protocol version (1) |
| 1 | MsgType | 1 B | 1 JOIN, 2 HEARTBEAT, 3 DISPATCH, 4 RESULT, 5 ACK |
| 2 | Worker_ID | 2 B | Worker identity (0-65535) |
| 4 | Task_ID | 4 B | Task identity |
| 8 | Attempt_Num | 1 B | Dispatch attempt (0-255); echoed in the ACK |
| 9 | Frag_Index | 1 B | Fragment index |
| 10 | Frag_Total | 1 B | Total fragments (1 = unfragmented) |
| 11 | Payload_Checksum | 4 B | CRC32 over header (checksum field zeroed) + payload |
| 15 | Timestamp | 4 B | Sender time in ms, low 32 bits |
| 19 | Flags | 1 B | RETRANSMISSION 0x01, DUPLICATE_RESULT 0x02, WORKER_BUSY 0x04, JOIN_ACCEPTED 0x08 |

Payloads: DISPATCH = `!II4s` (range_start, range_end, target_prefix) = 12 B; RESULT = `!BI` (found, value) = 5 B. A typical dispatch packet is 32 B and a result packet is 25 B.

### 3.2 Message flow

1. Worker sends `WORKER_JOIN` (repeated every 0.5 s until answered). The Hub registers it and replies with `HEARTBEAT`, which carries the assigned Worker_ID.
2. Workers send `HEARTBEAT` periodically (every 0.8 s) from a separate thread.
3. When 4 workers are alive, the Hub starts the queue and sends `TASK_DISPATCH` to each idle worker.
4. The worker computes and sends `TASK_RESULT`; the Hub replies `ACK_RESULT` (task + attempt echoed).
5. If the ACK does not arrive, the worker retransmits the same result with exponential backoff.
6. If no result arrives within the Hub's timeout, the task is re-queued and sent to a different worker.

### 3.3 Reliability and timeouts

| Mechanism | Value | Where |
|---|---|---|
| Task timeout (reassignment) | 0.35 s, static | `server.py` `TIMEOUT` |
| Worker "suspect" threshold (no new tasks) | 1.0 s of silence | `SUSPECT_AFTER` |
| Worker "dead" threshold (tasks reassigned) | 3.0 s of silence | `DEAD_AFTER` |
| Result RTO | initial 0.3 s, doubles per retry, cap 2.0 s: `RTO_n = min(2 * RTO_(n-1), 2.0)` | `worker.py` |
| Max result retransmissions | 6 tries, then give up (Hub reassigns) | `MAX_TRIES` |
| Fragment reassembly TTL | 10 s, max 64 fragments | `worker.py` |

Duplicate suppression state machine (server, per task):
`QUEUED -> PENDING (dispatched) -> COMPLETED`.
- A `TASK_RESULT` for a task already in `COMPLETED` is ACKed again (the earlier ACK may have been lost) but not counted: `duplicate_results_dropped++`.
- A late result for a task that was reassigned and is back in the queue moves it to `COMPLETED` and removes it from the queue.
- Worker side: a `done` cache (task_id -> result) lets a worker answer a re-dispatched task without recomputing it.

### 3.4 Original mechanisms (originality requirement)

1. **Two-tier worker health (suspect / dead):** a worker silent for 1 s stops receiving new tasks; at 3 s its pending tasks are reassigned. This avoids feeding tasks to a crashed worker.
2. **Retry avoids the previous worker:** a re-queued task is not given back to the worker it timed out on (unless it is the only usable worker), so reassignment is a true second-worker reassignment.
3. **Always-ACK exactly-once accounting:** every result is ACKed, including duplicates, while it is counted only once. Attempt number is echoed in the ACK so late ACKs are matched to the right transmission.
4. **Attempt-bound CRC32 + fragment fields in the header:** the checksum covers the whole header, so a corrupted packet is dropped exactly like a lost one.

### 3.5 Differences from known protocols

[TODO: 3-4 sentences for the Mini-RFC justification section, for example: unlike TCP there is no byte stream or connection, reliability is per-task; unlike CoAP confirmable messages, ACKs are task+attempt scoped and the server performs reassignment.]

## 4. Requirements and Environment

- Python 3 (standard library only, no third-party networking libraries).
- Tested on: [TODO: OS, Python version, e.g. Ubuntu 22.04 on WSL2, Python 3.x].
- netem tests need Linux (or WSL2), root, `tc` (`sudo apt install iproute2`) and optionally `tcpdump` for pcap capture.
- Matplotlib for plots: [TODO: confirm].

## 5. How to Run

### 5.1 Manual run (any OS)

```
python server.py 12000
python worker.py 127.0.0.1 12000 1 5
python worker.py 127.0.0.1 12000 2 5
python worker.py 127.0.0.1 12000 3 5
python worker.py 127.0.0.1 12000 4 5
```
Arguments of `worker.py`: `<server_ip> <server_port> <worker_id> [quit_after_seconds]`.

### 5.2 Automated scenarios (Linux / WSL2)

Each script starts the server and 4 workers, runs 1,000 tasks, checks the acceptance criteria, and archives the logs. The optional number is how many repeated runs to do (we use 5).

```
python baseline_test.py 5              # no impairment, no root needed
sudo python3 test_loss.py 5            # loss 10%
sudo python3 test_crash.py 5           # [TODO confirm name] kill worker 1 mid-run
sudo python3 test_delay.py 5           # [TODO confirm name] delay 150ms on server outbound
./run_experiments.sh                   # [TODO confirm] all scenarios
```
Root is required for netem and for pcap capture. Without root, baseline still runs but no pcap is captured.

### 5.3 Exact netem commands

```
# Severe loss
sudo tc qdisc add dev lo root netem loss 10%
# Delayed ACKs (server outbound)   [TODO: paste the exact commands from test_delay.py]
# Remove
sudo tc qdisc del dev lo root
```
`harness.py` applies and removes these automatically (it clears any leftover qdisc before and after every run). Worker crash is done by [TODO: describe how, e.g. `kill()` on worker 1 after X seconds].

## 6. Test Scenarios and Acceptance Criteria

| Scenario | Impairment | Acceptance criteria |
|---|---|---|
| Baseline (LAN) | none | 1,000 tasks complete; zero duplicate executions/results dropped; workers compute exactly 1,000 tasks |
| Worker Crash | Hard kill worker 1 during execution | Server detects timeout, reassigns to workers 2/3/4; 100% of tasks complete |
| Severe Loss | `loss 10%` | Duplicate suppression triggers; no result counted twice; all tasks complete |
| Delayed ACKs | `delay 150ms` on server outbound | Workers handle delayed ACKs without crashing or retransmitting forever (capped at 6 tries) |

The exact pass/fail checks are in each test script and are printed as PASS/FAIL per criterion.

## 7. Metrics Collected

| Metric | Source |
|---|---|
| `total_completion_time` | `server_summary.csv` (`total_completion_time_s`) |
| `reassigned_task_count` | `server_summary.csv` |
| `duplicate_results_dropped` | `server_summary.csv` |
| `worker_idle_time_ms` | printed in each worker's summary (`_run_worker<N>.txt`); [TODO: confirm it is exported to CSV] |
| Extra: worker result retransmits, tasks given up, tasks computed, corrupt packets | per-run summary CSV |

## 8. Output Files and Reproducibility

Every run is archived in `results/<scenario>_<timestamp>_run<k>/` containing:
- `server_log.csv`: every packet sent/received by the Hub (timestamp, direction, type, worker, task, attempt)
- `worker_<id>_log.csv`: same for each worker
- `server_summary.csv`, `server_tasks.csv`: per-run totals and per-task distribution (attempts, completing worker, completion time)
- `_run_capture.pcap`: tcpdump capture of UDP port 12000 (at least two runs per scenario are kept for the report)
- `_run_server.txt`, `_run_worker<N>.txt`: console output

Per scenario, `results/<scenario>_<timestamp>_summary.csv` has one row per run. Each measurement is repeated 5 times; the report gives min / median / max.

To regenerate plots: `python plot_results.py` [TODO: confirm name/args]. Plots produced: []

Determinism: ]

## 9. Results Summary (median [min - max] over 5 runs)

| Scenario | Completion time (s) | Reassigned | Duplicates dropped | Worker retransmits | Result |
|---|---|---|---|---|---|
| Baseline | [TODO] | [TODO] | [TODO] | [TODO] | [TODO] |
| Worker Crash | [TODO] | [TODO] | [TODO] | [TODO] | [TODO] |
| Loss 10% | [TODO] | [TODO] | [TODO] | [TODO] | [TODO] |
| Delay 150ms | [TODO] | [TODO] | [TODO] | [TODO] | [TODO] |

Variance explanation: [TODO, 2-3 sentences once the numbers are in].

## 10. Limitations and Future Work

- Timeouts are static (0.35 s task timeout, fixed worker RTO backoff). An adaptive RTO (`SRTT + 4*RTTVAR`) would tune itself under delay.
- The Hub is single-threaded and keeps all state in memory; a Hub crash loses the queue.
- Dispatch payloads are 12 B, so the fragmentation/reassembly path is implemented and handled by workers but not exercised by the current workload. [TODO: say if you tested it separately]
- Results are not verified by the Hub (a worker could return a wrong value; the CRC only catches corruption in transit).
- No authentication or encryption: any host can send `WORKER_JOIN`.
- The timestamp field is 32-bit ms (wraps about every 49 days) and is informational only; workers send it truncated to 16 bits.
- All experiments run on the loopback interface, so results do not reflect real multi-host networks.
- Each task is short (500 hashes), so compute time is tiny compared with network timeouts, and completion time under loss is dominated by timeout waits.

## 11. References

- RFC 768 (UDP)
- Python `socket`, `struct`, `binascii`, `hashlib` standard library documentation
- Linux `tc-netem(8)`
- [TODO: any other papers/RFCs cited in the Mini-RFC]
