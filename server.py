"""RJDAP server (Command Hub).

Usage: python server.py [port] [pad_bytes]
  pad_bytes (default 0): extra padding appended to every TASK_DISPATCH payload.
  With pad_bytes ~1200 each dispatch needs 3 fragments (used by the fragmentation test).
"""
import os
import sys
import time
from socket import *

import protocol

serverPort = int(sys.argv[1]) if len(sys.argv) > 1 else 12000
PAD_BYTES = max(0, int(sys.argv[2])) if len(sys.argv) > 2 else 0
serverSocket = socket(AF_INET, SOCK_DGRAM)
serverSocket.bind(('', serverPort))  # '': accept packets on any IPv4 interface
serverSocket.settimeout(0.02)  # wake every 20 ms so timeouts are checked even without packets

TOTAL = 1000          # number of tasks the project requires
REQUIRED_WORKERS = 4  # wait until all four workers are active before dispatching
TIMEOUT = 0.35        # seconds to wait for a result before reassigning the task
DEAD_AFTER = 3.0      # seconds of silence before a worker is considered crashed
SUSPECT_AFTER = 1.0   # silence (>1 missed heartbeat) after which we stop giving a worker NEW tasks
MAX_PACKET = protocol.MAX_PACKET  # project limit on a task packet (header + payload) = 512
MAX_WIRE_ATTEMPT = 255            # the header's attempt field is one byte

worker = {}      # worker id -> {"addr", "last_seen", "busy"}
addrToId = {}    # network address -> worker id
nextWorkerId = 1

queue = list(range(1, TOTAL + 1))  # task ids not yet dispatched
pending = {}       # taskid -> {"worker": id, "sent": time}
attempts = {}      # taskid -> number of dispatches
lastWorker = {}    # taskid -> worker it was last dispatched to (a retry avoids that worker)
completedTasks = set()
completedBy = {}   # taskid -> (worker id, seconds since start)
results = {}       # taskid -> (found, value)   [aggregation]

startTime = None
workloadStarted = False

stats = {"reassigned": 0, "dup_dropped": 0, "corrupt": 0, "fragments_sent": 0}

logFile = open("server_log.csv", "w")
logFile.write("time,direction,msg_type,worker_id,task_id,attempt\n")
logFile.flush()


def log(direction, msg_type, workerid, taskid, attempt):
    logFile.write("%.3f,%s,%d,%d,%d,%d\n" % (time.time(), direction, msg_type, workerid, taskid, attempt))
    logFile.flush()


def now_ms():
    return int(time.time() * 1000)


def is_alive(wid):
    return time.time() - worker[wid]["last_seen"] < DEAD_AFTER


def is_usable(wid):  # alive AND recently heard from: safe to hand new work to
    return time.time() - worker[wid]["last_seen"] < SUSPECT_AFTER


# flags: FLAG_RETRANSMISSION / FLAG_DUPLICATE_RESULT make retries visible in Wireshark.
# ts: ACK_RESULT echoes the worker's own timestamp so the worker can measure RTT.
def send(msg_type, workerid, taskid, attempt, payload=b'', flags=0, ts=None):
    message = protocol.pack_packet(msg_type, workerid, taskid, attempt,
                                   now_ms() if ts is None else ts, payload, flags)
    if len(message) > MAX_PACKET:  # enforce the <= 512 byte project limit
        raise ValueError("packet of %d bytes exceeds %d byte limit" % (len(message), MAX_PACKET))
    serverSocket.sendto(message, worker[workerid]["addr"])
    log("send", msg_type, workerid, taskid, attempt)


def send_task(taskid, workerid):
    attempts[taskid] = attempts.get(taskid, 0) + 1
    wire_attempt = min(attempts[taskid], MAX_WIRE_ATTEMPT)
    flags = protocol.FLAG_RETRANSMISSION if attempts[taskid] > 1 else protocol.FLAG_NONE
    lastWorker[taskid] = workerid
    start = taskid * 500
    payload = protocol.pack_dispatch_payload(start, start + 500, 25) + bytes(PAD_BYTES)

    if len(payload) > protocol.MAX_PAYLOAD:
        # Too big for one packet: split into fragments, send and log each one.
        packets = protocol.pack_fragmented_packets(
            protocol.TASK_DISPATCH, workerid, taskid, wire_attempt, payload, flags)
        for pkt in packets:
            if len(pkt) > MAX_PACKET:
                raise ValueError("fragment of %d bytes exceeds %d byte limit" % (len(pkt), MAX_PACKET))
            serverSocket.sendto(pkt, worker[workerid]["addr"])
            log("send", protocol.TASK_DISPATCH, workerid, taskid, wire_attempt)
            stats["fragments_sent"] += 1
    else:
        send(protocol.TASK_DISPATCH, workerid, taskid, wire_attempt, payload, flags)

    pending[taskid] = {"worker": workerid, "sent": time.time()}
    worker[workerid]["busy"] = taskid


def assign_idle():
    global workloadStarted, startTime

    if not workloadStarted:
        active_workers = sum(1 for wid in worker if is_alive(wid))
        if active_workers < REQUIRED_WORKERS:
            return
        workloadStarted = True
        startTime = time.time()
        print("All four workers connected. Starting task distribution.")

    # Only hand out work to workers we heard from recently.
    usable = [wid for wid in worker if is_usable(wid)]
    for wid in usable:
        if not queue:
            break
        if worker[wid]["busy"] is not None:
            continue
        # A retried task goes to a DIFFERENT worker, unless this is the only usable worker left.
        pick = None
        for t in queue:
            if lastWorker.get(t) != wid or len(usable) == 1:
                pick = t
                break
        if pick is None:
            continue
        queue.remove(pick)
        send_task(pick, wid)


def check_timeouts():
    # FIX: a worker is only really busy if pending[] says this worker holds that task.
    # Without this, a late result for a reassigned task pops the *other* worker's
    # pending entry and leaves that worker "busy" forever (deadlock under heavy loss).
    # The string "DEAD" is skipped on purpose.
    for wid, w in worker.items():
        b = w["busy"]
        if isinstance(b, int) and (b not in pending or pending[b]["worker"] != wid):
            w["busy"] = None

    for taskid, p in list(pending.items()):
        old = p["worker"]
        if time.time() - p["sent"] > TIMEOUT or not is_alive(old):
            print("Timeout: task", taskid, "from worker", old, "-> reassigning")
            del pending[taskid]
            if is_alive(old):
                worker[old]["busy"] = None
            else:
                worker[old]["busy"] = "DEAD"
            queue.insert(0, taskid)
            stats["reassigned"] += 1


if PAD_BYTES:
    print("Padding each dispatch with", PAD_BYTES, "bytes (fragmentation enabled)")

while not workloadStarted or len(completedTasks) < TOTAL:
    try:
        data, workerAddress = serverSocket.recvfrom(2048)
        packet = protocol.unpack_packet(data)
        if packet is None:
            stats["corrupt"] += 1
    except (timeout, ConnectionResetError):
        packet = None

    if packet is not None:
        log("recv", packet["msg_type"], packet["worker_id"], packet["task_id"], packet["attempt"])

        if packet["msg_type"] == protocol.WORKER_JOIN:
            if workerAddress in addrToId:
                workerid = addrToId[workerAddress]
            elif packet["worker_id"] > 0 and packet["worker_id"] not in worker:
                workerid = packet["worker_id"]
                addrToId[workerAddress] = workerid
            else:
                workerid = nextWorkerId
                while workerid in worker:
                    workerid += 1
                nextWorkerId = workerid + 1
                addrToId[workerAddress] = workerid
            if workerid in worker:
                worker[workerid]["addr"] = workerAddress
                worker[workerid]["last_seen"] = time.time()
                if worker[workerid]["busy"] == "DEAD":   # a returning worker is usable again
                    worker[workerid]["busy"] = None
            else:
                worker[workerid] = {"addr": workerAddress, "last_seen": time.time(), "busy": None}
            print("Worker registered:", workerid)
            send(protocol.HEARTBEAT, workerid, 0, 1)

        elif packet["worker_id"] in worker:
            workerid = packet["worker_id"]
            worker[workerid]["last_seen"] = time.time()
            # a worker wrongly marked DEAD that talks again becomes usable again
            if worker[workerid]["busy"] == "DEAD":
                worker[workerid]["busy"] = None

            if packet["msg_type"] == protocol.HEARTBEAT:
                pass

            elif packet["msg_type"] == protocol.TASK_RESULT:
                taskid = packet["task_id"]
                is_dup = taskid in completedTasks
                # always ACK, even duplicates, since our earlier ACK may have been lost;
                # echo the worker's timestamp (RTT measurement) and flag duplicates
                send(protocol.ACK_RESULT, workerid, taskid, packet["attempt"],
                     flags=protocol.FLAG_DUPLICATE_RESULT if is_dup else protocol.FLAG_NONE,
                     ts=packet["timestamp"])

                if is_dup:
                    stats["dup_dropped"] += 1
                else:
                    completedTasks.add(taskid)
                    completedBy[taskid] = (workerid, time.time() - (startTime or time.time()))
                    pending.pop(taskid, None)
                    # a late result for a reassigned task must be removed from the queue
                    if taskid in queue:
                        queue.remove(taskid)
                    res = protocol.unpack_result_payload(packet["payload"])
                    if res:
                        found, value = res
                        results[taskid] = (found, value)
                        print("Task", taskid, "done by worker", workerid, "found:", found, "value:", value)

                if worker[workerid]["busy"] == taskid:
                    worker[workerid]["busy"] = None

    check_timeouts()
    assign_idle()

totalTime = time.time() - startTime
print("All", TOTAL, "tasks completed")
print("total_completion_time: %.2f s" % totalTime)
print("reassigned:", stats["reassigned"], "duplicates dropped:", stats["dup_dropped"],
      "corrupt packets:", stats["corrupt"])
print("fragments_sent:", stats["fragments_sent"])

# Grace period: ACK trailing duplicate results so workers do not retransmit into a closed socket
grace_end = time.time() + 0.5
while time.time() < grace_end:
    try:
        data, addr = serverSocket.recvfrom(2048)
        pkt = protocol.unpack_packet(data)
        if pkt and pkt["msg_type"] == protocol.TASK_RESULT and pkt["worker_id"] in worker:
            send(protocol.ACK_RESULT, pkt["worker_id"], pkt["task_id"], pkt["attempt"],
                 flags=protocol.FLAG_DUPLICATE_RESULT, ts=pkt["timestamp"])
            stats["dup_dropped"] += 1
    except (timeout, ConnectionResetError):
        pass

# ---- summary CSV (one row per run, appended so repeated runs accumulate) ----
new_file = not os.path.exists("server_summary.csv")
with open("server_summary.csv", "a") as f:
    if new_file:
        f.write("timestamp,tasks_completed,total_completion_time_s,reassigned_task_count,"
                "duplicate_results_dropped,corrupt_packets,fragments_sent\n")
    f.write("%d,%d,%.3f,%d,%d,%d,%d\n" % (int(time.time()), len(completedTasks), totalTime,
                                           stats["reassigned"], stats["dup_dropped"],
                                           stats["corrupt"], stats["fragments_sent"]))

# ---- per-task distribution + aggregated results CSV (new columns appended at the end) ----
with open("server_tasks.csv", "w") as f:
    f.write("task_id,attempts,completed_by_worker,completed_at_s,found,value\n")
    for tid in sorted(completedBy):
        wid, t = completedBy[tid]
        found, value = results.get(tid, (False, 0))
        f.write("%d,%d,%d,%.3f,%d,%d\n" % (tid, attempts.get(tid, 1), wid, t, 1 if found else 0, value))

logFile.close()
