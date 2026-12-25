"""DART v1.0 Phase 2 coordinator; compatible with the existing DART worker.

Run: python server.py [--host HOST] [--port PORT] [--out DIR]
UDP only. Completion is committed once per logical Task_ID in server memory.
"""
import argparse
import csv
import hashlib
import logging
import math
import socket
import struct
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path

import config
import protocol

WORKER_COUNT = 4


@dataclass
class Worker:
    worker_id: int
    addr: tuple
    last_seen: float
    active: bool = True
    busy: object = None             # (task_id, attempt)
    assigned: int = 0
    accepted: int = 0


@dataclass
class Task:
    attempt: int = 0
    worker_id: object = None
    deadline: float = 0.0
    completed: bool = False
    history: dict = field(default_factory=dict)  # attempt -> authorized worker
    result: object = None


class Coordinator:
    def __init__(self, sock, args, log_file):
        self.sock = sock
        self.args = args
        self.csv = csv.writer(log_file)
        self.log_file = log_file
        self.csv.writerow(['ts_us', 'node', 'event', 'msg_type', 'task_id',
                           'worker_id', 'attempt', 'bytes', 'note'])
        self.workers = {}
        self.by_addr = {}
        self.tasks = [Task() for _ in range(config.NUM_TASKS)]
        self.queue = deque(range(config.NUM_TASKS))
        self.parts = {}  # (task_id, attempt) -> (count, fragment dict, expiry)
        self.started = None
        self.completed_at = None
        self.finished = 0
        self.reassignments = 0
        self.reassigned_tasks = set()
        self.timeouts = 0
        self.worker_failures = 0
        self.duplicates = 0
        self.stale_results = 0
        self.transmitted = 0
        self.received = 0

    def event(self, event, kind='', task='', worker='', attempt='', size='', note=''):
        self.csv.writerow([protocol.now_us(), 'server', event, kind, task,
                           worker, attempt, size, note])
        self.log_file.flush()

    def send(self, kind, worker, task_id=0, attempt=0, payload=b'', index=0, count=1):
        packet = protocol.pack(kind, task_id=task_id, worker_id=worker.worker_id,
                               attempt=attempt, payload=payload,
                               frag_index=index, frag_count=count)
        name = protocol.MSG_NAMES[kind]
        try:
            self.sock.sendto(packet, worker.addr)
        except OSError as exc:
            logging.warning('SEND/FAIL | %s | peer=%s | %s', name, worker.addr, exc)
            self.event('DROP', name, task_id, worker.worker_id, attempt, len(packet), 'send_failed')
            return
        self.transmitted += 1
        logging.info('SEND | %s | peer=%s | worker=%s | task=%s | bytes=%s | attempt=%s | frag=%s/%s',
                     name, worker.addr, worker.worker_id, task_id, len(packet), attempt, index, count)
        self.event('SEND', name, task_id, worker.worker_id, attempt, len(packet), f'frag={index}/{count}')

    def drop(self, reason, packet=None, addr=None, size=''):
        logging.warning('DROP | peer=%s | reason=%s', addr, reason)
        packet = packet or {}
        kind = packet.get('type')
        self.event('DROP', protocol.MSG_NAMES[kind] if kind is not None else '',
                   packet.get('task_id', ''), packet.get('worker_id', ''),
                   packet.get('attempt', ''), size, reason)

    def register(self, packet, addr, now):
        if (packet['worker_id'] != 0 or packet['task_id'] != 0 or packet['attempt'] != 0
                or packet['payload'] or packet['frag_count'] != 1 or packet['frag_index'] != 0):
            self.drop('invalid_join', packet, addr)
            return
        worker = self.by_addr.get(addr)
        if worker is None:
            if len(self.workers) >= self.args.workers:
                self.drop('worker_pool_full', packet, addr)
                return
            worker = Worker(len(self.workers) + 1, addr, now)
            self.by_addr[addr] = worker
            self.workers[worker.worker_id] = worker
            logging.info('REGISTERED | worker=%s | peer=%s', worker.worker_id, addr)
        self.touch(worker, now)
        self.send(protocol.JOIN_ACK, worker)
        if self.started is None and sum(w.active for w in self.workers.values()) >= self.args.workers:
            self.started = now
            self.event('STATE', note='START')

    def touch(self, worker, now):
        worker.last_seen = now
        if not worker.active:
            worker.active = True
            logging.info('WORKER_RECOVERED | worker=%s', worker.worker_id)
            self.event('STATE', worker=worker.worker_id, note='WORKER_RECOVERED')

    def assign(self, worker, task_id, now):
        task = self.tasks[task_id]
        if task.attempt >= 255:
            raise RuntimeError(f'Task {task_id} exhausted the 8-bit attempt field')
        if task.attempt:
            self.reassignments += 1
            if worker.worker_id != task.history[task.attempt]:
                self.reassigned_tasks.add(task_id)
            logging.info('REASSIGN | task=%s | from_worker=%s | to_worker=%s | attempt=%s',
                         task_id, task.history[task.attempt], worker.worker_id, task.attempt + 1)
            self.event('STATE', task=task_id, worker=worker.worker_id,
                       attempt=task.attempt + 1, note='REASSIGN')
        task.attempt += 1
        task.worker_id = worker.worker_id
        task.history[task.attempt] = worker.worker_id
        task.deadline = now + config.TASK_TIMEOUT
        worker.busy = (task_id, task.attempt)
        worker.assigned += 1
        start, end = protocol.task_range(task_id, config.RANGE_SIZE)
        payload = protocol.dispatch_payload(start, end, config.DIFFICULTY)
        chunks = [payload[i:i + self.args.fragment_bytes]
                  for i in range(0, len(payload), self.args.fragment_bytes)]
        for index, fragment in enumerate(chunks):
            self.send(protocol.TASK_DISPATCH, worker, task_id, task.attempt,
                      fragment, index, len(chunks))

    def release(self, worker, task_id, attempt):
        if worker.busy == (task_id, attempt):
            worker.busy = None

    def requeue(self, worker, reason):
        if worker.busy is None:
            return
        task_id, attempt = worker.busy
        worker.busy = None
        task = self.tasks[task_id]
        if not task.completed and task.worker_id == worker.worker_id and task.attempt == attempt:
            task.worker_id = None
            self.queue.appendleft(task_id)
            logging.info('REQUEUE | task=%s | worker=%s | attempt=%s | reason=%s',
                         task_id, worker.worker_id, attempt, reason)
            self.event('STATE', task=task_id, worker=worker.worker_id, attempt=attempt,
                       note=f'REQUEUE;{reason}')

    def maintenance(self, now):
        for key, (_, _, expiry) in list(self.parts.items()):
            if now >= expiry:
                del self.parts[key]
        if self.completed_at is not None:
            return
        for worker in self.workers.values():
            if worker.active and now - worker.last_seen >= config.WORKER_DEAD_AFTER:
                worker.active = False
                self.worker_failures += 1
                logging.warning('WORKER_TIMEOUT | worker=%s', worker.worker_id)
                self.event('STATE', worker=worker.worker_id, note='WORKER_TIMEOUT')
                self.requeue(worker, 'worker_dead')
            elif worker.busy is not None:
                task_id, _ = worker.busy
                if now >= self.tasks[task_id].deadline:
                    self.timeouts += 1
                    self.requeue(worker, 'task_timeout')
        if self.started is None:
            return
        # Retry on a different live worker when possible. If that worker is
        # busy, defer the retry while assigning other queued work; with only
        # one live worker, allow it to retry its own task.
        for _ in range(len(self.queue)):
            pool = [w for w in self.workers.values() if w.active and w.busy is None]
            if not pool:
                break
            task_id = self.queue.popleft()
            task = self.tasks[task_id]
            if task.completed or task.worker_id is not None:
                continue
            previous = task.history.get(task.attempt)
            alternatives = [w for w in pool if w.worker_id != previous]
            if alternatives:
                pool = alternatives
            elif previous is not None and any(w.active and w.worker_id != previous for w in self.workers.values()):
                self.queue.append(task_id)
                continue
            worker = min(pool, key=lambda w: (w.assigned, w.worker_id))
            self.assign(worker, task_id, now)

    def result_payload(self, packet, now):
        count, index = packet['frag_count'], packet['frag_index']
        if count == 1:
            return packet['payload']
        key = (packet['task_id'], packet['attempt'])
        saved_count, parts, _ = self.parts.get(key, (count, {}, now + config.TASK_TIMEOUT))
        if saved_count != count or (index in parts and parts[index] != packet['payload']):
            self.parts.pop(key, None)
            raise ValueError('inconsistent_fragments')
        parts[index] = packet['payload']
        if sum(map(len, parts.values())) > struct.calcsize(protocol.RESULT_FMT):
            self.parts.pop(key, None)
            raise ValueError('oversized_result')
        if len(parts) == count:
            self.parts.pop(key, None)
            return b''.join(parts[i] for i in range(count))
        self.parts[key] = (count, parts, now + config.TASK_TIMEOUT)
        return None

    def receive_result(self, worker, packet, now):
        task_id, attempt = packet['task_id'], packet['attempt']
        if task_id >= len(self.tasks):
            self.drop('unknown_task', packet, worker.addr)
            return
        task = self.tasks[task_id]
        if task.history.get(attempt) != worker.worker_id:
            self.drop('unauthorized_attempt', packet, worker.addr)
            return
        try:
            payload = self.result_payload(packet, now)
            if payload is None:
                return
            found, nonce = protocol.parse_result(payload)
            start, end = protocol.task_range(task_id, config.RANGE_SIZE)
            if found not in (0, 1) or (not found and nonce != 0) or (found and
                    (not start <= nonce < end or not hashlib.sha256(str(nonce).encode()).hexdigest().startswith('0' * config.DIFFICULTY))):
                raise ValueError('invalid_result_values')
        except (ValueError, struct.error) as exc:
            self.drop(f'invalid_result:{exc}', packet, worker.addr)
            return
        if task.completed:
            if task.result != (found, nonce):
                self.drop('conflicting_duplicate_result', packet, worker.addr)
                return
            self.duplicates += 1
            logging.info('DUPLICATE_RESULT | task=%s | worker=%s | attempt=%s', task_id, worker.worker_id, attempt)
            self.event('STATE', task=task_id, worker=worker.worker_id, attempt=attempt, note='DUPLICATE_RESULT')
            self.send(protocol.ACK_RESULT, worker, task_id, attempt)
            return
        # Accept only the current assignment. A stale attempt is not ACKed until
        # the logical task is committed, so a valid retry can recover its ACK later.
        if task.worker_id != worker.worker_id or task.attempt != attempt:
            self.stale_results += 1
            self.drop('stale_attempt', packet, worker.addr)
            return
        task.completed = True
        task.result = found, nonce
        self.finished += 1
        worker.accepted += 1
        self.release(worker, task_id, attempt)
        logging.info('RESULT | task=%s | worker=%s | found=%s | nonce=%s | completed=%s/%s',
                     task_id, worker.worker_id, found, nonce, self.finished, config.NUM_TASKS)
        self.event('STATE', task=task_id, worker=worker.worker_id, attempt=attempt,
                   note=f'RESULT;found={found};nonce={nonce}')
        self.send(protocol.ACK_RESULT, worker, task_id, attempt)
        if self.finished == config.NUM_TASKS:
            self.completed_at = time.monotonic()
            logging.info('COMPLETE | tasks=%s | workers=%s | elapsed_seconds=%.3f',
                         self.finished, len(self.workers), self.completed_at - self.started)
            self.event('STATE', note='COMPLETE')

    def receive(self, data, addr, now):
        self.received += 1
        if len(data) > config.MAX_PACKET:
            self.drop('oversized', addr=addr, size=len(data))
            return
        packet, reason = protocol.unpack(data)
        if packet is None:
            self.drop(reason, addr=addr, size=len(data))
            return
        kind = packet['type']
        name = protocol.MSG_NAMES[kind]
        logging.info('RECV | %s | peer=%s | worker=%s | task=%s | bytes=%s | attempt=%s | frag=%s/%s',
                     name, addr, packet['worker_id'], packet['task_id'], len(data),
                     packet['attempt'], packet['frag_index'], packet['frag_count'])
        self.event('RECV', name, packet['task_id'], packet['worker_id'], packet['attempt'], len(data))
        if packet['flags'] or not 0 <= packet['frag_index'] < packet['frag_count']:
            self.drop('invalid_framing', packet, addr)
            return
        if kind == protocol.WORKER_JOIN:
            self.register(packet, addr, now)
            return
        worker = self.by_addr.get(addr)
        if worker is None or worker.worker_id != packet['worker_id']:
            self.drop('unknown_worker', packet, addr)
            return
        if kind == protocol.HEARTBEAT:
            if (len(packet['payload']) != struct.calcsize(protocol.HEARTBEAT_FMT) or
                    packet['frag_count'] != 1 or packet['task_id'] or packet['attempt']):
                self.drop('invalid_heartbeat', packet, addr)
                return
            self.touch(worker, now)
        elif kind == protocol.TASK_RESULT:
            self.touch(worker, now)
            self.receive_result(worker, packet, now)
        else:
            self.drop('unexpected_message_type', packet, addr)

    def run(self):
        while True:
            now = time.monotonic()
            if self.completed_at is not None and now - self.completed_at >= self.args.drain_seconds:
                return
            try:
                data, addr = self.sock.recvfrom(65535)
            except (socket.timeout, ConnectionResetError):
                pass
            else:
                self.receive(data, addr, time.monotonic())
            self.maintenance(time.monotonic())

    def summary(self, output):
        elapsed = '' if self.started is None else ((self.completed_at or time.monotonic()) - self.started)
        with (output / 'server_summary.csv').open('w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(['status', 'tasks_completed', 'workers', 'total_completion_time',
                             'reassigned_task_count', 'duplicate_results_dropped', 'stale_results',
                             'task_timeouts', 'worker_failures', 'packets_sent', 'packets_received', 'retry_dispatch_count'])
            writer.writerow(['PASS' if self.completed_at is not None else 'INCOMPLETE', self.finished,
                             len(self.workers), f'{elapsed:.6f}' if elapsed != '' else '', len(self.reassigned_tasks),
                             self.duplicates, self.stale_results, self.timeouts, self.worker_failures,
                             self.transmitted, self.received, self.reassignments])
        with (output / 'server_workers.csv').open('w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(['worker_id', 'address', 'assignments', 'accepted_results', 'active'])
            for worker in self.workers.values():
                writer.writerow([worker.worker_id, str(worker.addr), worker.assigned, worker.accepted, worker.active])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default=config.SERVER_HOST)
    parser.add_argument('--port', type=int, default=config.SERVER_PORT)
    parser.add_argument('--out', default='.')
    parser.add_argument('--workers', type=int, default=WORKER_COUNT)
    parser.add_argument('--fragment-bytes', type=int, default=protocol.MAX_PAYLOAD,
                        help='maximum fragment payload; use e.g. 8 to exercise fragmentation')
    parser.add_argument('--drain-seconds', type=float, default=10.5,
                        help='stay available after completion to ACK retransmissions')
    args = parser.parse_args()
    if not 4 <= args.workers <= 65535 or not 2 <= args.fragment_bytes <= protocol.MAX_PAYLOAD or not math.isfinite(args.drain_seconds) or args.drain_seconds < 0:
        parser.error('workers >= 4; fragment bytes 2..496; drain seconds finite and nonnegative')
    output = Path(args.out)
    output.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(message)s',
                        handlers=[logging.StreamHandler(),
                                  logging.FileHandler(output / 'server.log', mode='w', encoding='utf-8')])
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock, \
            (output / 'server_packets.csv').open('w', newline='', encoding='utf-8') as f:
        sock.bind((args.host, args.port))
        sock.settimeout(config.RECV_TIMEOUT)
        logging.info('LISTEN | %s:%s | waiting for %s workers', args.host, args.port, args.workers)
        coordinator = Coordinator(sock, args, f)
        try:
            coordinator.run()
        except KeyboardInterrupt:
            logging.info('STOP | interrupted by user')
        finally:
            coordinator.summary(output)
    return 0 if coordinator.completed_at is not None else 1


if __name__ == '__main__':
    raise SystemExit(main())
