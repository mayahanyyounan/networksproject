"""RJDAP worker (compute node).

Usage: python worker.py <server_ip> <server_port> <worker_id> [quit_after_seconds]
Needs protocol.py in the same folder.
"""
import csv
import hashlib
import socket
import struct
import sys
import threading
import time
from collections import OrderedDict

from protocol import (
    VERSION, WORKER_JOIN, HEARTBEAT, TASK_DISPATCH, TASK_RESULT, ACK_RESULT,
    FLAG_RETRANSMISSION,
    pack_packet, unpack_packet,
    unpack_dispatch_payload, pack_result_payload,
)

TYPE_NAMES = {WORKER_JOIN: "JOIN", HEARTBEAT: "HEARTBEAT",
              TASK_DISPATCH: "DISPATCH", TASK_RESULT: "RESULT",
              ACK_RESULT: "ACK"}

HEARTBEAT_INTERVAL = 0.8    # seconds between heartbeats
INITIAL_RTO = 0.3           # RTO before any RTT sample exists
MIN_RTO = 0.2               # [NEW] lower clamp for the adaptive RTO
MAX_RTO = 2.0               # backoff / adaptive ceiling
MAX_TRIES = 6               # transmissions per result before giving up
MAX_FRAGMENTS = 64
FRAGMENT_TTL = 10.0
DONE_CACHE_LIMIT = 10000
RTT_ALPHA = 1 / 8           # [NEW] RFC 6298 smoothing constants
RTT_BETA = 1 / 4


def now_ms16():
    return int(time.time() * 1000) & 0xFFFF


def compute(range_start, range_end, target_prefix):
    """First n in [start, end) whose SHA-256 starts with the 16-bit target prefix."""
    if isinstance(target_prefix, bytes):
        target_prefix = int.from_bytes(target_prefix, 'big')
    prefix16 = target_prefix & 0xFFFF
    for n in range(range_start, range_end):
        digest = hashlib.sha256(struct.pack('!I', n)).digest()
        if int.from_bytes(digest[:2], 'big') == prefix16:
            return True, n
    return False, 0


class Worker:
    def __init__(self, server, worker_id, quit_after=10.0):
        self.server = server
        self.wid = worker_id
        self.quit_after = quit_after

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.settimeout(0.05)

        self.done = OrderedDict()        # task_id -> (found, value)
        self.pending = []                # dispatches received during join()
        self.fragment_buffers = {}
        # [NEW] results waiting for an ACK: (task_id, attempt) -> retransmit state.
        # Handled inside the main loop, so the worker never blocks while waiting.
        self.unacked = {}
        self.srtt = None                 # [NEW] smoothed RTT (seconds)
        self.rttvar = None
        self.stop = threading.Event()
        self.send_lock = threading.Lock()

        self.idle_ms = 0.0
        self.compute_ms = 0.0
        self.tasks_computed = 0
        self.duplicate_dispatches = 0
        self.retransmissions = 0
        self.gave_up = 0
        self.fragmented_dispatches = 0   # dispatches reassembled from >1 fragment

        self.log_file = open(f"worker_{worker_id}_log.csv", "w", newline="")
        self.log = csv.writer(self.log_file)
        self.log.writerow(["time", "direction", "type", "task_id", "attempt", "bytes"])
        self.log_lock = threading.Lock()

    # ---------- logging / socket helpers ----------

    def _log(self, direction, msg_type, task_id, attempt, size):
        with self.log_lock:
            self.log.writerow([f"{time.time():.6f}", direction,
                               TYPE_NAMES.get(msg_type, msg_type),
                               task_id, attempt, size])
            self.log_file.flush()

    def send(self, msg_type, task_id=0, attempt=0, payload=b'', flags=0):
        pkt = pack_packet(msg_type, self.wid, task_id, attempt,
                          now_ms16(), payload, flags)
        with self.send_lock:
            self.sock.sendto(pkt, self.server)
        self._log("SEND", msg_type, task_id, attempt, len(pkt))

    def recv(self):
        try:
            data, addr = self.sock.recvfrom(2048)
        except socket.timeout:
            return None
        except ConnectionResetError:
            return None
        if addr != self.server:
            return None
        pkt = unpack_packet(data)
        if pkt is None or pkt["version"] != VERSION:
            return None
        self._log("RECV", pkt["msg_type"], pkt["task_id"], pkt["attempt"], len(data))
        return pkt

    # ---------- protocol steps ----------

    def join(self):
        while True:
            self.send(WORKER_JOIN)
            deadline = time.time() + 0.5
            while time.time() < deadline:
                pkt = self.recv()
                if pkt and pkt["msg_type"] in (HEARTBEAT, TASK_DISPATCH):
                    self.wid = pkt["worker_id"]
                    if pkt["msg_type"] == TASK_DISPATCH:
                        self.pending.append(pkt)
                    return

    def heartbeat_loop(self):
        while not self.stop.is_set():
            self.send(HEARTBEAT)
            self.stop.wait(HEARTBEAT_INTERVAL)

    # ---------- [NEW] adaptive RTO (RFC 6298 style) ----------

    def update_rtt(self, echoed_ts):
        """ACK_RESULT echoes the timestamp of the TASK_RESULT it answers."""
        sample_ms = (now_ms16() - echoed_ts) & 0xFFFF
        if sample_ms > 5000:             # wrapped / stale: ignore
            return
        r = sample_ms / 1000.0
        if self.srtt is None:
            self.srtt, self.rttvar = r, r / 2
        else:
            self.rttvar = (1 - RTT_BETA) * self.rttvar + RTT_BETA * abs(self.srtt - r)
            self.srtt = (1 - RTT_ALPHA) * self.srtt + RTT_ALPHA * r

    def current_rto(self):
        if self.srtt is None:
            return INITIAL_RTO
        return min(max(self.srtt + 4 * self.rttvar, MIN_RTO), MAX_RTO)

    # ---------- [NEW] non-blocking result delivery ----------

    def queue_result(self, task_id, attempt, found, value):
        self.unacked[(task_id, attempt)] = {
            "payload": pack_result_payload(found, value),
            "tries": 0, "rto": self.current_rto(), "next": 0.0,
        }
        self.service_unacked()           # sends the first copy immediately

    def service_unacked(self):
        now = time.time()
        for key, e in list(self.unacked.items()):
            if now < e["next"]:
                continue
            if e["tries"] >= MAX_TRIES:
                self.gave_up += 1        # server will time out and reassign
                del self.unacked[key]
                continue
            flags = 0
            if e["tries"] > 0:
                self.retransmissions += 1
                flags = FLAG_RETRANSMISSION
            self.send(TASK_RESULT, key[0], key[1], e["payload"], flags)
            e["tries"] += 1
            e["next"] = now + e["rto"]
            e["rto"] = min(e["rto"] * 2, MAX_RTO)      # exponential backoff

    def handle_ack(self, pkt):
        if pkt["worker_id"] != self.wid:
            return
        e = self.unacked.pop((pkt["task_id"], pkt["attempt"]), None)
        if e is not None:
            self.update_rtt(pkt["timestamp"])

    # ---------- fragmentation / main loop ----------

    def reassemble_dispatch(self, pkt):
        if pkt["msg_type"] != TASK_DISPATCH:
            return pkt
        index, total = pkt["frag_index"], pkt["frag_total"]
        if total == 1:
            return pkt
        if total > MAX_FRAGMENTS or index >= total:
            return None

        now = time.time()
        for key, state in list(self.fragment_buffers.items()):
            if now - state["created"] > FRAGMENT_TTL:
                del self.fragment_buffers[key]

        key = (pkt["task_id"], pkt["attempt"])
        state = self.fragment_buffers.get(key)
        if state is None:
            state = {"total": total, "parts": {}, "created": now, "header": pkt}
            self.fragment_buffers[key] = state
        elif state["total"] != total:
            del self.fragment_buffers[key]
            return None

        state["parts"][index] = pkt["payload"]
        if len(state["parts"]) != total:
            return None

        try:
            payload = b"".join(state["parts"][i] for i in range(total))
        except KeyError:
            return None
        complete = dict(state["header"])
        complete["payload"] = payload
        complete["frag_index"] = 0
        complete["frag_total"] = 1
        del self.fragment_buffers[key]
        self.fragmented_dispatches += 1
        return complete

    def handle_dispatch(self, pkt):
        tid, att = pkt["task_id"], pkt["attempt"]

        if tid in self.done:
            self.duplicate_dispatches += 1       # already computed: do NOT recompute
            found, value = self.done[tid]
        else:
            try:
                unpacked = unpack_dispatch_payload(pkt["payload"])
                if unpacked is None:
                    return
                start, end, prefix = unpacked
            except struct.error:
                return
            t0 = time.time()
            found, value = compute(start, end, prefix)
            self.compute_ms += (time.time() - t0) * 1000
            self.tasks_computed += 1
            self.done[tid] = (found, value)
            self.done.move_to_end(tid)
            while len(self.done) > DONE_CACHE_LIMIT:
                self.done.popitem(last=False)

        self.queue_result(tid, att, found, value)   # [CHANGED] no blocking wait

    def run(self):
        self.join()
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()

        last_activity = time.time()
        idle_start = time.time()
        try:
            while True:
                if self.pending:
                    pkt = self.pending.pop(0)
                else:
                    pkt = self.recv()

                if pkt is not None and pkt["msg_type"] == ACK_RESULT:
                    last_activity = time.time()
                    self.handle_ack(pkt)
                    continue

                self.service_unacked()

                if pkt is None:
                    # do not quit while results are still waiting for an ACK
                    if not self.unacked and time.time() - last_activity > self.quit_after:
                        break
                    continue

                last_activity = time.time()
                if pkt["msg_type"] != TASK_DISPATCH:
                    continue

                self.idle_ms += (time.time() - idle_start) * 1000
                pkt = self.reassemble_dispatch(pkt)
                if pkt is not None:
                    self.handle_dispatch(pkt)
                idle_start = time.time()
        except KeyboardInterrupt:
            pass
        finally:
            self.stop.set()
            try:
                self.sock.close()
            finally:
                self.summary()
                self.log_file.close()

    def summary(self):
        print(f"[worker {self.wid}] tasks computed      : {self.tasks_computed}")
        print(f"[worker {self.wid}] duplicate dispatches: {self.duplicate_dispatches}")
        print(f"[worker {self.wid}] result retransmits  : {self.retransmissions}")
        print(f"[worker {self.wid}] gave up on          : {self.gave_up}")
        print(f"[worker {self.wid}] compute time (ms)   : {self.compute_ms:.1f}")
        print(f"[worker {self.wid}] idle time (ms)      : {self.idle_ms:.1f}")
        print(f"[worker {self.wid}] fragmented dispatches: {self.fragmented_dispatches}")
        if self.srtt is not None:
            print(f"[worker {self.wid}] SRTT / RTO (ms)     : {self.srtt*1000:.1f} / {self.current_rto()*1000:.1f}")

        with open(f"worker_{self.wid}_summary.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["worker_id", "tasks_computed", "duplicate_dispatches", "result_retransmits",
                        "gave_up", "compute_ms", "idle_ms", "fragmented_dispatches"])
            w.writerow([self.wid, self.tasks_computed, self.duplicate_dispatches, self.retransmissions,
                        self.gave_up, round(self.compute_ms, 1), round(self.idle_ms, 1),
                        self.fragmented_dispatches])


if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("usage: python worker.py <server_ip> <server_port> <worker_id> [quit_after_s]")
        sys.exit(1)
    quit_after = float(sys.argv[4]) if len(sys.argv) > 4 else 10.0
    Worker((sys.argv[1], int(sys.argv[2])), int(sys.argv[3]), quit_after).run()