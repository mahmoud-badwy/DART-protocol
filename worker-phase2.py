import argparse
import logging
import os
import signal
import socket
import struct
import threading
import time

import config
import protocol

JOIN_RTO_INITIAL = 0.300     # s, doubles each retry
JOIN_RTO_MAX     = 2.0
JOIN_MAX_TRIES   = 20
RTO_MIN          = 0.200     # s, bounds for the adaptive result timeout
RTO_MAX          = 2.0
MAX_CONN_ERRORS  = 10        # consecutive socket errors before giving up
IDLE_EXIT_AFTER  = 10.0      # s of server silence, only after the first task


# --------------------------------------------------------------------------
# CSV logging (format agreed in the DART guide, section 11)
# ts_us,node,event,msg_type,task_id,worker_id,attempt,bytes,note
# event is one of: SEND, RECV, DROP, STATE
# --------------------------------------------------------------------------
class CsvLog:
    HEADER = "ts_us,node,event,msg_type,task_id,worker_id,attempt,bytes,note"

    def __init__(self, path, node):
        self.node = node
        self.lock = threading.Lock()
        self.f = open(path, "w", encoding="utf-8", newline="", buffering=1)
        self.f.write(self.HEADER + "\n")

    def row(self, event, msg_type="", task_id="", worker_id="",
            attempt="", nbytes="", note=""):
        note = str(note).replace(",", ";").replace("\n", " ")
        line = ",".join(str(x) for x in (
            protocol.now_us(), self.node, event, msg_type,
            task_id, worker_id, attempt, nbytes, note
        ))
        with self.lock:
            if not self.f.closed:
                self.f.write(line + "\n")   # line-buffered: survives kill -9

    def close(self):
        with self.lock:
            if not self.f.closed:
                self.f.close()


class NullLog:
    def row(self, *a, **k):
        pass

    def close(self):
        pass


csvlog = NullLog()


class RtoEstimator:
    """RFC 6298 style: RTO = EstimatedRTT + 4 * DevRTT, clamped, doubled on timeout."""

    def __init__(self):
        self.EstimatedRTT = None
        self.DevRTT = 0.0
        self.TimeoutInterval = config.RESULT_RTO_INITIAL
        self.alpha = 0.125
        self.beta = 0.25

    def sample(self, SampleRTT):

        if self.EstimatedRTT is None:
            self.EstimatedRTT = SampleRTT
            self.DevRTT = SampleRTT / 2

        else:
            self.DevRTT = (
                (1 - self.beta) * self.DevRTT
                + self.beta * abs(SampleRTT - self.EstimatedRTT)
            )

            self.EstimatedRTT = (
                (1 - self.alpha) * self.EstimatedRTT
                + self.alpha * SampleRTT
            )

        self.TimeoutInterval = min(
            RTO_MAX,
            max(RTO_MIN, self.EstimatedRTT + 4 * self.DevRTT)
        )

    def backoff(self):
        self.TimeoutInterval = min(
            RTO_MAX,
            self.TimeoutInterval * 2
        )


def log_packet(direction, packet, addr, size):
    logging.info(
        "%s | %s | peer=%s | worker=%s | task=%s | attempt=%s | frag=%s/%s | bytes=%s",
        direction, protocol.MSG_NAMES[packet["type"]], addr,
        packet["worker_id"], packet["task_id"], packet["attempt"],
        packet["frag_index"], packet["frag_count"], size
    )
    csvlog.row(
        direction, protocol.MSG_NAMES[packet["type"]], packet["task_id"],
        packet["worker_id"], packet["attempt"], size
    )


def send_packet(sock, data, server_addr):

    try:
        sock.sendto(data, server_addr)
    except OSError as exc:
        logging.warning("SEND/FAIL | %s: %s", type(exc).__name__, exc)
        csvlog.row("DROP", nbytes=len(data), note=f"send_failed {type(exc).__name__}")
        return

    packet, _ = protocol.unpack(data)
    if packet is not None:
        log_packet("SEND", packet, server_addr, len(data))


def receive(sock, server_addr):

    try:
        data, addr = sock.recvfrom(65535)
    except socket.timeout:
        return None

    if addr != server_addr:
        reason = "unknown_sender"
    elif len(data) > config.MAX_PACKET:
        reason = "oversized"
    else:
        packet, reason = protocol.unpack(data)
        if packet is not None:
            log_packet("RECV", packet, addr, len(data))
            return packet

    logging.warning(
        "RECV/DROP | peer=%s | bytes=%s | reason=%s",
        addr, len(data), reason
    )
    csvlog.row("DROP", nbytes=len(data), note=reason)
    return None


def join(sock, server_addr):
    """It returns (worker_id, early_dispatches), or (None, []) if the server never answers."""

    request = protocol.pack(protocol.WORKER_JOIN, worker_id=0)
    rto = JOIN_RTO_INITIAL
    early = []

    for attempt in range(1, JOIN_MAX_TRIES + 1):
        logging.info(
            "JOIN | try=%s/%s | rto=%.3f",
            attempt, JOIN_MAX_TRIES, rto
        )

        send_packet(sock, request, server_addr)
        deadline = time.monotonic() + rto

        while time.monotonic() < deadline:
            try:
                packet = receive(sock, server_addr)
            except ConnectionError as exc:
                logging.warning(
                    "CONNECTION_ERROR | %s: %s",
                    type(exc).__name__, exc
                )
                time.sleep(max(0.0, deadline - time.monotonic()))
                break

            if packet is None:
                continue

            if packet["type"] == protocol.JOIN_ACK and packet["worker_id"] != 0:
                my_id = packet["worker_id"]
                return my_id, [
                    p for p in early if p["worker_id"] == my_id
                ]

            if packet["type"] == protocol.TASK_DISPATCH:
                early.append(packet)

        rto = min(JOIN_RTO_MAX, rto * 2)

    return None, []


def heartbeat_thread(sock, server_addr, my_id, stop):
    while not stop.is_set():
        data = protocol.pack(
            protocol.HEARTBEAT,
            worker_id=my_id,
            payload=protocol.heartbeat_payload()
        )

        send_packet(sock, data, server_addr)
        stop.wait(config.HEARTBEAT_INTERVAL)


class Worker:

    def __init__(self, sock, server_addr, my_id):
        self.sock = sock
        self.server_addr = server_addr
        self.my_id = my_id

        self.rto = RtoEstimator()

        self.cache = {}        # task_id -> (dispatch payload, result)
        self.pending = {}      # task_id -> unacknowledged result
        self.fragments = {}    # (task_id, attempt) -> {index: bytes}

        self.last_heard = time.monotonic()

        # metrics
        self.compute_total = 0.0
        self.idle_total = 0.0
        self.last_result_sent = None   # idle = result sent -> next dispatch received
        self.executions = 0            # real solve() calls
        self.cache_hits = 0
        self.retransmissions = 0
        self.give_ups = 0
        self.acked = 0

    def handle(self, packet):

        if packet["worker_id"] != self.my_id:
            logging.warning(
                "DROP | packet for worker %s",
                packet["worker_id"]
            )
            csvlog.row(
                "DROP", protocol.MSG_NAMES[packet["type"]], packet["task_id"],
                packet["worker_id"], packet["attempt"], note="wrong_worker"
            )
            return

        self.last_heard = time.monotonic()

        if packet["type"] == protocol.TASK_DISPATCH:
            self.on_dispatch(packet)

        elif packet["type"] == protocol.ACK_RESULT:
            self.on_ack(packet)

    def reassemble(self, packet):
        """Return the full payload once every fragment has arrived, else None."""

        index, count = packet["frag_index"], packet["frag_count"]

        if count == 0 or index >= count:
            logging.warning("DROP | bad fragment %s/%s", index, count)
            csvlog.row(
                "DROP", protocol.MSG_NAMES[packet["type"]], packet["task_id"],
                packet["worker_id"], packet["attempt"],
                note=f"bad_fragment {index}/{count}"
            )
            return None

        if count == 1:
            return packet["payload"]

        key = (packet["task_id"], packet["attempt"])
        parts = self.fragments.setdefault(key, {})

        parts[index] = packet["payload"]

        if any(i not in parts for i in range(count)):
            return None

        del self.fragments[key]

        return b"".join(parts[i] for i in range(count))

    def on_dispatch(self, packet):

        task_id, attempt = packet["task_id"], packet["attempt"]

        payload = self.reassemble(packet)

        if payload is None:
            return

        cached = self.cache.get(task_id)
        is_cached = bool(cached and cached[0] == payload)

        # Validate first: an invalid dispatch is not a usable task, so it must
        # not end the idle period.
        if not is_cached:
            try:
                start, end, difficulty = protocol.parse_dispatch(payload)

            except struct.error:
                logging.warning(
                    "DROP | task=%s | invalid dispatch payload",
                    task_id
                )
                csvlog.row(
                    "DROP", "TASK_DISPATCH", task_id, self.my_id, attempt,
                    note="invalid_dispatch_payload"
                )
                return

            if start >= end or difficulty > 64:
                logging.warning(
                    "DROP | task=%s | impossible dispatch values",
                    task_id
                )
                csvlog.row(
                    "DROP", "TASK_DISPATCH", task_id, self.my_id, attempt,
                    note="impossible_dispatch_values"
                )
                return

        # idle time: from our last result being sent until a VALID dispatch arrived
        idle = 0.0
        if self.last_result_sent is not None:
            idle = time.monotonic() - self.last_result_sent
            self.idle_total += idle
            self.last_result_sent = None

        if is_cached:
            result = cached[1]
            self.cache_hits += 1

            logging.info(
                "TASK_CACHED | worker=%s | task=%s | attempt=%s",
                self.my_id, task_id, attempt
            )
            csvlog.row(
                "STATE", task_id=task_id, worker_id=self.my_id,
                attempt=attempt, note=f"TASK_CACHED;idle_ms={idle * 1000:.3f}"
            )

        else:
            result = self.compute(
                task_id, attempt, start, end, difficulty, idle
            )

            self.cache[task_id] = (payload, result)

        data = protocol.pack(
            protocol.TASK_RESULT,
            task_id=task_id,
            worker_id=self.my_id,
            attempt=attempt,
            payload=protocol.result_payload(*result)
        )

        send_packet(self.sock, data, self.server_addr)

        now = time.monotonic()
        self.last_result_sent = now

        # If a result for this task is already waiting for its ACK (the server
        # re-dispatched it to us), the next ACK is ambiguous: keep the try count
        # so Karn's rule excludes it from the RTT estimate.
        old = self.pending.get(task_id)
        tries = old["tries"] + 1 if old else 1

        self.pending[task_id] = {
            "data": data,
            "attempt": attempt,
            "tries": tries,
            "sent_at": now,
            "deadline": now + self.rto.TimeoutInterval
        }

    def compute(self, task_id, attempt, start, end, difficulty, idle):

        began = time.monotonic()
        result = protocol.solve(start, end, difficulty)
        took = time.monotonic() - began

        self.compute_total += took
        self.executions += 1

        logging.info(
            "TASK_DONE | worker=%s | task=%s | found=%s | nonce=%s | "
            "compute_ms=%.3f | idle_ms=%.3f | total_compute_ms=%.3f | total_idle_ms=%.3f",
            self.my_id, task_id, result[0], result[1],
            took * 1000, idle * 1000,
            self.compute_total * 1000, self.idle_total * 1000
        )
        csvlog.row(
            "STATE", task_id=task_id, worker_id=self.my_id, attempt=attempt,
            note=(f"TASK_DONE;found={result[0]};nonce={result[1]};"
                  f"compute_ms={took * 1000:.3f};idle_ms={idle * 1000:.3f}")
        )

        return result

    def on_ack(self, packet):

        task_id = packet["task_id"]
        entry = self.pending.get(task_id)

        if entry is None:
            logging.info(
                "ACK_IGNORED | task=%s | attempt=%s",
                task_id, packet["attempt"]
            )
            csvlog.row(
                "STATE", task_id=task_id, worker_id=self.my_id,
                attempt=packet["attempt"], note="ACK_IGNORED"
            )
            return

        # The result is deterministic, so an ACK for the task (whatever attempt it
        # names) means the server has it: stop retransmitting.
        del self.pending[task_id]
        self.acked += 1

        # Karn: only an unambiguous first-try ACK gives an RTT sample.
        if entry["tries"] == 1 and entry["attempt"] == packet["attempt"]:
            self.rto.sample(
                time.monotonic() - entry["sent_at"]
            )

        logging.info(
            "ACKED | task=%s | tries=%s | rto=%.3f",
            task_id, entry["tries"],
            self.rto.TimeoutInterval
        )
        csvlog.row(
            "STATE", task_id=task_id, worker_id=self.my_id,
            attempt=packet["attempt"],
            note=f"ACKED;tries={entry['tries']};rto_ms={self.rto.TimeoutInterval * 1000:.1f}"
        )

    def retransmit(self):

        now = time.monotonic()

        expired = [
            t for t, e in self.pending.items()
            if now >= e["deadline"]
        ]

        if not expired:
            return

        self.rto.backoff()

        for task_id in expired:

            entry = self.pending[task_id]

            if entry["tries"] >= config.RESULT_MAX_TRIES:
                logging.warning(
                    "GIVE_UP | task=%s | tries=%s",
                    task_id, entry["tries"]
                )
                csvlog.row(
                    "STATE", task_id=task_id, worker_id=self.my_id,
                    attempt=entry["attempt"],
                    note=f"GIVE_UP;tries={entry['tries']}"
                )
                self.give_ups += 1
                del self.pending[task_id]
                continue

            entry["tries"] += 1
            entry["deadline"] = now + self.rto.TimeoutInterval
            self.retransmissions += 1

            logging.info(
                "RETRANSMIT | task=%s | try=%s/%s | rto=%.3f",
                task_id, entry["tries"],
                config.RESULT_MAX_TRIES,
                self.rto.TimeoutInterval
            )
            csvlog.row(
                "STATE", task_id=task_id, worker_id=self.my_id,
                attempt=entry["attempt"],
                note=(f"RETRANSMIT;try={entry['tries']};"
                      f"rto_ms={self.rto.TimeoutInterval * 1000:.1f}")
            )

            send_packet(
                self.sock, entry["data"], self.server_addr
            )

    def run(self, early_dispatches):
        """Main loop of each alive worker."""

        for packet in early_dispatches:
            self.handle(packet)

        errors = 0

        while True:
            try:
                packet = receive(self.sock, self.server_addr)

            except ConnectionError as exc:
                errors += 1

                logging.warning(
                    "CONNECTION_ERROR | %s/%s | %s: %s",
                    errors, MAX_CONN_ERRORS,
                    type(exc).__name__, exc
                )

                if errors >= MAX_CONN_ERRORS:
                    return "server unreachable"

                time.sleep(config.RECV_TIMEOUT)
                packet = None

            if packet is not None:
                errors = 0
                self.handle(packet)

            self.retransmit()

            # Before the first task the server may still be waiting for other workers.
            if (
                self.cache
                and not self.pending
                and time.monotonic() - self.last_heard > IDLE_EXIT_AFTER
            ):
                return "idle timeout"

    def stats(self):
        return {
            "compute_ms": self.compute_total * 1000,
            "idle_ms": self.idle_total * 1000,
            "tasks_cached": len(self.cache),
            "executions": self.executions,
            "cache_hits": self.cache_hits,
            "retransmissions": self.retransmissions,
            "give_ups": self.give_ups,
            "acked": self.acked,
        }


def write_summary(path, name, my_id, reason, s):
    cols = ["worker", "worker_id", "stop_reason", "compute_ms", "idle_ms",
            "tasks_cached", "executions", "cache_hits", "retransmissions",
            "give_ups", "acked"]
    vals = [name, my_id, reason.replace(",", ";"),
            f"{s['compute_ms']:.3f}", f"{s['idle_ms']:.3f}",
            s["tasks_cached"], s["executions"], s["cache_hits"],
            s["retransmissions"], s["give_ups"], s["acked"]]
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(",".join(cols) + "\n")
        f.write(",".join(str(v) for v in vals) + "\n")


def _on_sigterm(signum, frame):
    # lets run_experiments.sh stop us with `kill` and still get the final stats
    raise KeyboardInterrupt


def main():
    global csvlog

    parser = argparse.ArgumentParser(description="DART worker (compute node)")
    parser.add_argument("--out", default=".", help="directory for logs / CSVs")
    parser.add_argument("--name", default=None, help="node name, e.g. worker_1")
    parser.add_argument("--host", default=config.SERVER_HOST)
    parser.add_argument("--port", type=int, default=config.SERVER_PORT)
    args = parser.parse_args()

    name = args.name or f"worker_{os.getpid()}"
    os.makedirs(args.out, exist_ok=True)
    log_file = os.path.join(args.out, f"{name}.log")
    csv_file = os.path.join(args.out, f"{name}.csv")
    summary_file = os.path.join(args.out, f"{name}_summary.csv")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(
                log_file, mode="w", encoding="utf-8"
            )
        ],
    )

    csvlog = globals()["csvlog"] = CsvLog(csv_file, name)

    try:
        signal.signal(signal.SIGTERM, _on_sigterm)
    except (ValueError, OSError, AttributeError):
        pass

    server_addr = (
        socket.gethostbyname(args.host),
        args.port
    )

    stop = threading.Event()
    heartbeat = None
    worker = None
    my_id = None
    reason = "unknown"

    logging.info(
        "START | server=%s | log=%s | csv=%s",
        server_addr, log_file, csv_file
    )

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:

            sock.settimeout(config.RECV_TIMEOUT)

            try:
                my_id, early = join(sock, server_addr)

                if my_id is None:
                    reason = "no JOIN_ACK from server"
                    logging.warning("STOP | %s", reason)
                    return

                logging.info("REGISTERED | worker=%s", my_id)
                csvlog.row("STATE", worker_id=my_id, note="REGISTERED")

                heartbeat = threading.Thread(
                    target=heartbeat_thread,
                    args=(sock, server_addr, my_id, stop),
                    daemon=True
                )

                heartbeat.start()

                worker = Worker(sock, server_addr, my_id)
                reason = worker.run(early)

            except KeyboardInterrupt:
                reason = "interrupted"
                logging.info("STOP | interrupted")

            finally:
                stop.set()

                if heartbeat:
                    heartbeat.join(timeout=1)

                if worker is not None:
                    s = worker.stats()
                    logging.info(
                        "STOP | %s | tasks=%s | executions=%s | cache_hits=%s | "
                        "retransmissions=%s | total_compute_ms=%.3f | total_idle_ms=%.3f",
                        reason, s["tasks_cached"], s["executions"],
                        s["cache_hits"], s["retransmissions"],
                        s["compute_ms"], s["idle_ms"]
                    )
                    csvlog.row(
                        "STATE", worker_id=my_id,
                        note=("STOP;" + reason + ";" +
                              ";".join(f"{k}={v:.3f}" if isinstance(v, float)
                                       else f"{k}={v}" for k, v in s.items()))
                    )
                    write_summary(summary_file, name, my_id, reason, s)
    finally:
        csvlog.close()


if __name__ == "__main__":
    main()
