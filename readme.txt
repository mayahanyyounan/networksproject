RJDAP_FLEET
===========
Reliable Job Dispatch & Aggregation Protocol (Distributed Fleet Defense)
------------------------------------------------------------------------
 
Demo videos (access: "anyone with the link can view"):
- Phase 1 demo:
  https://drive.google.com/file/d/1G-AD2a-4aosKT6-YLWkZu9ea5ASJ9Vty/view?usp=drive_link
- Phase 3 final demo (<= 10 min): [ADD LINK]
 
1. PROJECT OVERVIEW
 
RJDAP_FLEET is a custom application-layer protocol over UDP that distributes stateless
compute tasks from a central Command Hub (server) to a pool of worker nodes. Each result
is counted exactly once despite loss, delay, duplication and worker crashes. A task may
still be computed more than once if it is reassigned.
 
The workload is a SHA-256 search. Task N covers the range [N*500, N*500+500) with the
16-bit target prefix 0x0019. The worker returns the first n in the range whose SHA-256 (of
n as 4 big-endian bytes) starts with that prefix, or "not found".
 
2. PROJECT FILES

File                   Purpose
---------------------  ---------------------------------------------------------------------------
protocol.py            Header layout, message types, CRC32 checksum, payload encode/decode,
                       fragmentation
server.py              Command Hub: registration, task queue, dispatch, timeouts, reassignment,
                       duplicate suppression, CSV output
worker.py              Compute node: join, heartbeats, compute, result retransmission, adaptive
                       RTO, fragment reassembly, result cache
harness.py             Test engine: netem, tcpdump capture, process launching, checks, archiving
baseline_test.py       Baseline (no impairment)
worker_crash_test.py   Worker crash
loss_test.py           10% loss
test_delayed_ack.py    150 ms delay on server outbound traffic
test_fragmentation.py  Fragmented dispatches
test_loss_sweep.py     0, 5, 10, 15 and 20% loss
run_experiments.sh     Runs all scenarios, then the analysis
analyze.py             Builds tables and plots from results
 
3. PROTOCOL DESIGN
 
Name / version: RJDAP_FLEET v1 | Transport: UDP only | Header: 20 bytes | Max packet: 512
bytes (492 bytes of payload)
 
3.1 Header (network byte order, !BBHIBBBIIB)
--------------------------------------------
 
Offset  Field             Size  Description
------  ----------------  ----  ------------------------------------------------------------------
0       Version           1 B   Protocol version (1)
1       MsgType           1 B   1 JOIN, 2 HEARTBEAT, 3 DISPATCH, 4 RESULT, 5 ACK
2       Worker_ID         2 B   Worker identity
4       Task_ID           4 B   Task identity
8       Attempt_Num       1 B   Dispatch attempt, echoed in the ACK
9       Frag_Index        1 B   Fragment index
10      Frag_Total        1 B   Total fragments (1 = unfragmented)
11      Payload_Checksum  4 B   CRC32 over header (checksum field zeroed) + payload
15      Timestamp         4 B   Milliseconds; workers send the low 16 bits, ACKs echo it
19      Flags             1 B   RETRANSMISSION 0x01, DUPLICATE_RESULT 0x02; WORKER_BUSY 0x04 and
                                JOIN_ACCEPTED 0x08 are reserved (unused)
 
Payloads: DISPATCH = !II4s (range_start, range_end, target_prefix), 12 B. RESULT = !BI
(found, value), 5 B. A dispatch packet is 32 B and a result packet is 25 B.
 
3.2 Message flow
----------------
 
1. A worker sends WORKER_JOIN every 0.5 s until answered. The Hub replies with HEARTBEAT
   carrying the Worker_ID.
2. Workers send HEARTBEAT every 0.8 s from a separate thread.
3. When 4 workers are alive, the Hub starts sending TASK_DISPATCH, one outstanding task
   per idle worker.
4. The worker computes and sends TASK_RESULT; the Hub replies ACK_RESULT.
5. Without an ACK, the worker retransmits the result with exponential backoff, without
   blocking new dispatches.
6. Without a result within the task timeout, the Hub requeues the task.
 
3.3 Reliability and timeouts
----------------------------
 
Mechanism                      Value
-----------------------------  -----------------------------------------------------------
Task timeout (reassignment)    0.35 s, static
Suspect worker (no new tasks)  1.0 s of silence
Dead worker                    3.0 s of silence
Initial result RTO             0.3 s
Adaptive result RTO            SRTT + 4*RTTVAR (alpha 1/8, beta 1/4), clamped to 0.2-2.0 s
Backoff                        RTO doubles per retry, capped at 2.0 s
Result transmissions           6 in total, then give up
Fragment reassembly expiry     10 s, at most 64 fragments
 
Duplicate suppression, per task: QUEUED -> PENDING -> COMPLETED, with PENDING -> QUEUED on
timeout.
- A result for a completed task is ACKed again but not counted
  (duplicate_results_dropped).
- A late result for a requeued task completes it and removes it from the queue.
- A worker caches its results, so it does not recompute a task it has already done.
 
3.4 Original mechanisms
-----------------------
 
1. Two-tier worker health: a suspect worker gets no new tasks before it is declared dead.
2. Retry on a different worker: a requeued task avoids its previous worker unless that is
   the only usable one.
3. Timestamp echo for RTT: the ACK returns the result's timestamp, so each RTT sample
   matches the transmission it answers.
4. Fragment fields in the fixed header: fragments are matched by task and attempt, and
   each has its own CRC32.
 
3.5 Differences from known protocols
------------------------------------
 
Unlike TCP, RJDAP has no byte stream: reliability is applied to individual tasks and
results. CoAP (RFC 7252) offers confirmable messages and acknowledgements, but RJDAP also
defines task assignment, worker liveness and reassignment to another worker. ACKs are
matched by task and attempt.
 
4. REQUIREMENTS AND ENVIRONMENT
 
- Python 3, standard library only for the protocol.
- netem tests need Linux or WSL2, root and tc (iproute2). tcpdump is needed for pcaps.
- matplotlib is needed for plots only.
- run_experiments.sh records the date, kernel, Python and tc versions in
  results/environment.txt.
- Measure on AC power from the Linux filesystem (not /mnt/c). Short timeouts make results
  sensitive to host timing.
 
5. HOW TO RUN
 
5.1 Manual run (any OS)
-----------------------
 
Run each command in its own terminal:
 
    python server.py 12000
    python worker.py 127.0.0.1 12000 1 5
    python worker.py 127.0.0.1 12000 2 5
    python worker.py 127.0.0.1 12000 3 5
    python worker.py 127.0.0.1 12000 4 5
 
Worker arguments: <server_ip> <server_port> <worker_id> [quit_after_seconds].
 
5.2 Automated scenarios (Linux / WSL2)
--------------------------------------
 
The optional number is the repeat count.
 
    sudo python3 baseline_test.py 5
    sudo python3 worker_crash_test.py 5
    sudo python3 loss_test.py 5
    sudo python3 test_delayed_ack.py 5
    sudo python3 test_fragmentation.py 5
    sudo python3 test_loss_sweep.py 5
    
    # everything, then analysis
    sudo RUNS=5 SWEEP_RUNS=5 FRAG_RUNS=5 ./run_experiments.sh
 
5.3 netem commands
------------------
 
    # Loss (10% shown; the sweep uses 5, 10, 15, 20)
    sudo tc qdisc add dev lo root netem loss 10%
    
    # Delay on server outbound only (source port 12000)
    sudo tc qdisc add dev lo root handle 1: prio bands 3
    sudo tc qdisc add dev lo parent 1:3 handle 30: netem delay 150ms
    sudo tc filter add dev lo protocol ip parent 1: prio 1 u32 match ip protocol 17 0xff match ip sport 12000 0xffff flowid 1:3
    
    # Remove
    sudo tc qdisc del dev lo root
 
The test scripts apply and remove these automatically.
 
Worker crash: the test adds a 5 s delay to a temporary copy of worker 1, then hard-kills
it once it receives a task.
 
6. SCENARIOS AND ACCEPTANCE CRITERIA
====================================
 
Scenario       Criteria checked
-------------  -----------------------------------------------------------------------------
Baseline       All 1000 tasks complete, zero duplicate results, exactly 1000 computations
Worker crash   Worker 1 killed, all tasks complete, its tasks finished by workers 2-4
10% loss       All tasks complete, none counted twice, duplicate suppression triggers
Delayed ACKs   All tasks complete, no crashes, workers exit, no result given up
Fragmentation  At least 3000 fragments sent, 1000 dispatches reassembled, none counted twice
Loss sweep     All tasks complete, none counted twice, no crashes
 
7. METRICS
==========
 
Metric                                                                        Source
----------------------------------------------------------------------------  ------------------------------
Total completion time, reassigned tasks, duplicates dropped, corrupt packets  server_summary.csv
Worker idle and compute time, retransmits, tasks given up                     worker_<id>_summary.csv
Task distribution and attempts                                                server_tasks.csv
 
8. OUTPUT FILES AND REPRODUCIBILITY
===================================
 
Each run is saved in results/<scenario>_<timestamp>_run<k>/ with server and worker logs,
summary CSVs, console output (_run_*.txt) and capture.pcap (when run as root with
tcpdump).
 
python3 analyze.py writes all_runs.csv, summary_stats.csv, per-scenario bar charts and
loss sweep line plots to analysis/. Move old results out of results/ first.
 
Task ranges and the target prefix are fixed. netem packet loss is random and not seeded,
so results vary between runs.
 
9. RESULTS: RUN OF 19 DECEMBER (FROM /MNT/C)
============================================
 
Median [min - max].
 
Scenario       Runs passed  Time (s)             Reassigned     Duplicates dropped  Retransmits
-------------  -----------  -------------------  -------------  ------------------  ------------------------------
Baseline       1/5          30.09 [26.96-34.81]  0 [0-0]        1 [0-4]             1 [0-4]
Worker crash   5/5          27.96 [26.96-30.71]  2 [2-3]        0 [0-1]             not recorded here
10% loss       5/5          36.63 [35.20-37.68]  121 [104-130]  124 [106-147]       240 [226-272]
Delayed ACKs   5/5          49.21 [49.04-50.42]  0 [0-1]        29 [19-31]          29 [18-31]
Fragmentation  2/2          32.90 [32.56-33.23]  0 [0-0]        0.5 [0-1]           0.5 [0-1]
 
Loss sweep (3 runs per level, all passed):
 
Loss  Time (s)                Reassigned     Duplicates dropped  Retransmits
----  ----------------------  -------------  ------------------  -------------
0%    29.40 [28.43-30.11]     0 [0-0]        4 [0-4]             4 [0-4]
5%    32.33 [30.54-32.57]     57 [50-67]     58 [50-77]          117 [107-132]
10%   49.39 [42.68-63.33]     132 [118-134]  116 [90-121]        230 [192-236]
15%   74.87 [51.05-100.45]    208 [185-212]  206 [204-218]       422 [388-435]
20%   164.41 [105.61-198.57]  303 [276-315]  291 [276-313]       576 [547-591]
 
A later baseline run on AC power from the Linux filesystem passed.
 
Variance: netem drops packets at random, so reassignment counts and completion times
differ between runs. Under high loss, workers can also exit early (see Limitations), which
lengthens some runs.
 
10. LIMITATIONS AND FUTURE WORK
===============================
 
- The task timeout is static (0.35 s); only the worker's RTO is adaptive.
- A worker exits after a period with nothing received. Under heavy loss this can leave
  fewer workers for the rest of the run.
- The Hub is single-threaded and keeps state in memory, so a Hub crash loses the queue.
- Losing one fragment means the whole task must be dispatched again.
- The Hub does not verify results; CRC32 only detects corruption.
- No authentication or encryption.
- All experiments use loopback, not a real multi-host network.
 
11. REFERENCES
==============
 
- RFC 768, User Datagram Protocol
- RFC 6298, Computing TCP's Retransmission Timer
- RFC 7252, The Constrained Application Protocol (CoAP)
- Python documentation: socket, struct, binascii, hashlib
- Linux tc-netem(8)
