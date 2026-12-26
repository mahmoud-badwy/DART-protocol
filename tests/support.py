"""Shared helpers for the DART state-machine tests (no real network needed)."""
import argparse
import csv
import io
import socket
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import config    # noqa: E402
import protocol  # noqa: E402

SERVER_ADDR = ("127.0.0.1", 9000)
WORKER_ADDRS = [("127.0.0.1", 50001 + i) for i in range(8)]


class Clock:
    """A fake time.monotonic() that only moves when told to."""

    def __init__(self, start=1000.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class FakeSocket:
    """Records sendto() calls; recvfrom() replays a queue, then times out.

    on_send(packet_dict, raw_bytes, addr) may queue replies.
    When the queue is empty, recvfrom() advances `clock` by RECV_TIMEOUT
    (like a real blocking socket would) and raises socket.timeout.
    """

    def __init__(self, clock=None, on_send=None):
        self.sent = []          # (raw bytes, addr)
        self.inbox = []         # (raw bytes, addr) or an exception instance
        self.clock = clock
        self.on_send = on_send

    def sendto(self, data, addr):
        self.sent.append((data, addr))
        if self.on_send:
            self.on_send(protocol.unpack(data)[0], data, addr)
        return len(data)

    def recvfrom(self, _size):
        if self.inbox:
            item = self.inbox.pop(0)
            if isinstance(item, BaseException):
                raise item
            return item
        if self.clock is not None:
            self.clock.advance(config.RECV_TIMEOUT)
        raise socket.timeout()

    def packets(self, kind=None):
        """Decoded packets sent so far, optionally filtered by message type."""
        out = []
        for data, addr in self.sent:
            packet, _ = protocol.unpack(data)
            if packet is not None and (kind is None or packet["type"] == kind):
                packet = dict(packet, addr=addr)
                out.append(packet)
        return out

    def clear(self):
        self.sent.clear()


def server_args(workers=4, fragment_bytes=protocol.MAX_PAYLOAD, drain_seconds=0.0):
    return argparse.Namespace(host="127.0.0.1", port=9000, out=".", workers=workers,
                              fragment_bytes=fragment_bytes, drain_seconds=drain_seconds)


def csv_rows(buffer):
    """Rows of a Coordinator's packet/state CSV written to a StringIO."""
    return list(csv.DictReader(io.StringIO(buffer.getvalue())))


def notes(buffer, event):
    return [r["note"] for r in csv_rows(buffer) if r["event"] == event]


def solved(task_id):
    """(found, nonce) the real solver returns for a task."""
    start, end = protocol.task_range(task_id, config.RANGE_SIZE)
    return protocol.solve(start, end, config.DIFFICULTY)


def result_packet(task_id, worker_id, attempt, found_nonce=None, **extra):
    found, nonce = found_nonce if found_nonce is not None else solved(task_id)
    return protocol.pack(protocol.TASK_RESULT, task_id=task_id, worker_id=worker_id,
                         attempt=attempt, payload=protocol.result_payload(found, nonce), **extra)


def join_packet():
    return protocol.pack(protocol.WORKER_JOIN)


def heartbeat_packet(worker_id):
    return protocol.pack(protocol.HEARTBEAT, worker_id=worker_id,
                         payload=protocol.heartbeat_payload())


def dispatch_packet(task_id, worker_id, attempt, **extra):
    start, end = protocol.task_range(task_id, config.RANGE_SIZE)
    return protocol.pack(protocol.TASK_DISPATCH, task_id=task_id, worker_id=worker_id,
                         attempt=attempt, payload=protocol.dispatch_payload(start, end, config.DIFFICULTY),
                         **extra)


def ack_packet(task_id, worker_id, attempt):
    return protocol.pack(protocol.ACK_RESULT, task_id=task_id, worker_id=worker_id, attempt=attempt)
