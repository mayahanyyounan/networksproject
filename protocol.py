import struct, binascii, csv, os, time

PROTOCOL_NAME = "RJDAP_FLEET"
VERSION = 1

# Message types
WORKER_JOIN   = 1
HEARTBEAT     = 2
TASK_DISPATCH = 3
TASK_RESULT   = 4
ACK_RESULT    = 5

MSG_NAMES = {
    WORKER_JOIN: "WORKER_JOIN",
    HEARTBEAT: "HEARTBEAT",
    TASK_DISPATCH: "TASK_DISPATCH",
    TASK_RESULT: "TASK_RESULT",
    ACK_RESULT: "ACK_RESULT",
}

# Protocol flags
FLAG_NONE = 0x00
FLAG_RETRANSMISSION = 0x01
FLAG_DUPLICATE_RESULT = 0x02
FLAG_WORKER_BUSY = 0x04
FLAG_JOIN_ACCEPTED = 0x08

HEADER_FMT = '!BBHIBBBIIB'
HEADER_SIZE = struct.calcsize(HEADER_FMT)   # 20
# Whole UDP application packet (header + payload) must be <= 512 bytes
MAX_PACKET = 512
MAX_PAYLOAD = MAX_PACKET - HEADER_SIZE      # 492

# Project configuration
MIN_WORKERS = 4
TOTAL_TASKS = 1000

# Reliability configuration (real values used by server.py / worker.py)
HEARTBEAT_INTERVAL_MS = 800     # worker -> server heartbeat period
WORKER_DEAD_MS = 3000           # silence before a worker is considered crashed
TASK_TIMEOUT_MS = 350           # server waits this long for a result before reassigning
INITIAL_RTO_MS = 300            # worker's first wait for an ACK_RESULT
MAX_RTO_MS = 2000               # RTO backoff ceiling
MAX_RESULT_RETRIES = 6          # worker retransmit cap

# Fragmentation configuration
MAX_FRAGMENTS = 64
FRAGMENT_TIMEOUT_MS = 10000


def now_ms():
    return int(time.time() * 1000)


def monotonic_ms():
    return time.monotonic_ns() // 1_000_000


def now_ms16():
    return now_ms() & 0xFFFF


def pack_packet(msg_type, worker_id, task_id, attempt, timestamp,
                payload=b'', flags=0, frag_index=0, frag_total=1):
    if len(payload) > MAX_PAYLOAD:
        raise ValueError("payload too large")

    if not 0 <= flags <= 255:
        raise ValueError("flags must fit in one byte (0-255)")

    ts = timestamp & 0xFFFFFFFF        # keep it within 32 bits

    if msg_type not in MSG_NAMES:
        raise ValueError("Unknown message type")

    if not 0 <= worker_id <= 65535:
        raise ValueError("Invalid worker ID")

    if not 0 <= task_id <= 0xFFFFFFFF:
        raise ValueError("Invalid task ID")

    if not 0 <= attempt <= 255:
        raise ValueError("Invalid attempt number")

    if not 1 <= frag_total <= MAX_FRAGMENTS:
        raise ValueError("Invalid fragment total")

    if not 0 <= frag_index < frag_total:
        raise ValueError("Invalid fragment index")

    # 1) pack the header with checksum = 0
    header_zero = struct.pack(HEADER_FMT, VERSION, msg_type,
                              worker_id, task_id, attempt,
                              frag_index, frag_total, 0, ts, flags)

    # 2) CRC32 over header (checksum field = 0) + payload
    checksum = binascii.crc32(header_zero + payload) & 0xFFFFFFFF

    # 3) pack again with the real checksum
    header = struct.pack(HEADER_FMT, VERSION, msg_type,
                         worker_id, task_id, attempt,
                         frag_index, frag_total, checksum, ts, flags)

    return header + payload


def unpack_packet(data):
    if len(data) < HEADER_SIZE:
        return None

    (version, msg_type, worker_id, task_id, attempt,
     frag_index, frag_total, recv_checksum, ts, flags) = struct.unpack(
        HEADER_FMT, data[:HEADER_SIZE])

    payload = data[HEADER_SIZE:]

    if len(payload) > MAX_PAYLOAD:
        return None
    if version != VERSION:
        return None
    if msg_type not in MSG_NAMES:
        return None
    if frag_total < 1 or frag_index >= frag_total:
        return None

    header_zero = struct.pack(HEADER_FMT, version, msg_type, worker_id,
                              task_id, attempt, frag_index, frag_total,
                              0, ts, flags)
    expected = binascii.crc32(header_zero + payload) & 0xFFFFFFFF
    if expected != recv_checksum:
        return None

    return {
        "version": version, "msg_type": msg_type,
        "worker_id": worker_id, "task_id": task_id, "attempt": attempt,
        "frag_index": frag_index, "frag_total": frag_total,
        "timestamp": ts, "flags": flags, "payload": payload,
    }


PREFIX_LEN = 4

DISPATCH_FMT = '!II%ds' % PREFIX_LEN       # '!II4s'
RESULT_FMT = '!BI'

DISPATCH_SIZE = struct.calcsize(DISPATCH_FMT)   # 12
RESULT_SIZE = struct.calcsize(RESULT_FMT)       # 5


def pack_dispatch_payload(range_start, range_end, target_prefix):
    if isinstance(target_prefix, int):
        target_prefix = target_prefix.to_bytes(PREFIX_LEN, "big")
    if len(target_prefix) != PREFIX_LEN:
        raise ValueError("target_prefix must be %d bytes" % PREFIX_LEN)
    return struct.pack(DISPATCH_FMT, range_start, range_end, target_prefix)


def unpack_dispatch_payload(payload):
    # A dispatch may carry trailing padding (used to force fragmentation).
    if len(payload) < DISPATCH_SIZE:
        return None
    return struct.unpack(DISPATCH_FMT, payload[:DISPATCH_SIZE])    # (start, end, prefix_bytes)


def pack_result_payload(found, value):
    return struct.pack(RESULT_FMT, 1 if found else 0, value)


def unpack_result_payload(payload):
    if len(payload) != RESULT_SIZE:
        return None
    found, value = struct.unpack(RESULT_FMT, payload)
    return bool(found), value


LOG_FILE = "rjdap_fleet.csv"

CSV_COLUMNS = [
    "time_ms", "direction", "peer", "msg_type", "worker_id", "task_id",
    "attempt", "payload_bytes", "frag_index", "frag_total", "flags",
    "packet_bytes", "note"
]


def log_event(direction, addr, pkt, note="", log_file=LOG_FILE):
    t = int(time.time() * 1000)
    peer = f"{addr[0]}:{addr[1]}" if addr else ""

    if pkt is None:
        row = [t, direction, peer] + [""] * 9 + [note]
    else:
        name = MSG_NAMES.get(pkt["msg_type"], "UNKNOWN")
        row = [t, direction, peer, name, pkt["worker_id"], pkt["task_id"],
               pkt["attempt"], len(pkt["payload"]), pkt["frag_index"],
               pkt["frag_total"], pkt["flags"],
               HEADER_SIZE + len(pkt["payload"]), note]

    print(*row)

    new_file = not os.path.exists(log_file) or os.path.getsize(log_file) == 0

    with open(log_file, "a", newline="") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(CSV_COLUMNS)
        w.writerow(row)


def log_sent(addr, packet, note="", log_file=LOG_FILE):
    d = unpack_packet(packet)
    log_event("SEND", addr, d, note, log_file)


# ---------- payload fragmentation (sender side) ----------
# Reassembly is done by the receiver (see worker.py: reassemble_dispatch).
def fragment_payload(payload, max_chunk=MAX_PAYLOAD):
    if not 1 <= max_chunk <= MAX_PAYLOAD:
        raise ValueError("Invalid chunk size")

    if not payload:
        return [(b'', 0, 1)]

    chunks = [payload[i:i + max_chunk] for i in range(0, len(payload), max_chunk)]
    total = len(chunks)

    if total > MAX_FRAGMENTS:
        raise ValueError("Too many fragments")

    return [(chunk, idx, total) for idx, chunk in enumerate(chunks)]


def pack_fragmented_packets(msg_type, worker_id, task_id, attempt,
                            payload=b'', flags=0):
    packets = []
    timestamp = now_ms()

    for chunk, index, total in fragment_payload(payload):
        packets.append(pack_packet(
            msg_type=msg_type, worker_id=worker_id, task_id=task_id,
            attempt=attempt, timestamp=timestamp, payload=chunk,
            flags=flags, frag_index=index, frag_total=total))

    return packets
