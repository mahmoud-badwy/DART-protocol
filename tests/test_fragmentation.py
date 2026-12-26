"""Fragmentation tests for both reassembly paths.

* server -> worker: server.py --fragment-bytes 8 splits each 17-byte TASK_DISPATCH
  payload into 3 fragments (8 + 8 + 1); worker.py reassembles them.
* worker -> server: a 9-byte TASK_RESULT payload sent as 2 fragments (8 + 1);
  server.py reassembles it.

Run from the project root:  python -m unittest discover -s tests -v
"""
import io
import logging
import unittest
from unittest import mock

from support import (SERVER_ADDR, WORKER_ADDRS, Clock, FakeSocket, config, join_packet,
                     notes, protocol, server_args, solved)

import server  # noqa: E402
import worker  # noqa: E402

T0 = 1000.0


def fragments(payload, size):
    return [payload[i:i + size] for i in range(0, len(payload), size)]


class Quiet(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)


class ServerSplitsDispatches(Quiet):
    def test_fragment_bytes_8_sends_three_ordered_fragments(self):
        sock, log = FakeSocket(), io.StringIO()
        coord = server.Coordinator(sock, server_args(fragment_bytes=8), log)
        for addr in WORKER_ADDRS[:4]:
            coord.receive(join_packet(), addr, T0)
        coord.maintenance(T0)
        dispatches = sock.packets(protocol.TASK_DISPATCH)
        self.assertEqual(len(dispatches), 4 * 3)
        for task_id in range(4):
            parts = [p for p in dispatches if p["task_id"] == task_id]
            self.assertEqual([(p["frag_index"], p["frag_count"]) for p in parts], [(0, 3), (1, 3), (2, 3)])
            self.assertEqual([len(p["payload"]) for p in parts], [8, 8, 1])
            start, end = protocol.task_range(task_id, config.RANGE_SIZE)
            self.assertEqual(protocol.parse_dispatch(b"".join(p["payload"] for p in parts)),
                             (start, end, config.DIFFICULTY))

    def test_default_size_sends_one_unfragmented_packet(self):
        sock = FakeSocket()
        coord = server.Coordinator(sock, server_args(), io.StringIO())
        for addr in WORKER_ADDRS[:4]:
            coord.receive(join_packet(), addr, T0)
        coord.maintenance(T0)
        self.assertTrue(all(p["frag_count"] == 1 for p in sock.packets(protocol.TASK_DISPATCH)))


class WorkerReassemblesDispatches(Quiet):
    """Dispatch fragments for task 12, as the server sends them with --fragment-bytes 8."""

    MY_ID = 2

    def setUp(self):
        super().setUp()
        self.clock = Clock()
        patcher = mock.patch.object(worker.time, "monotonic", self.clock)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.sock = FakeSocket(clock=self.clock)
        self.worker = worker.Worker(self.sock, SERVER_ADDR, self.MY_ID)
        start, end = protocol.task_range(12, config.RANGE_SIZE)
        self.parts = fragments(protocol.dispatch_payload(start, end, config.DIFFICULTY), 8)

    def feed(self, index, count=3, payload=None, task_id=12, attempt=1):
        data = protocol.pack(protocol.TASK_DISPATCH, task_id=task_id, worker_id=self.MY_ID,
                             attempt=attempt, frag_index=index, frag_count=count,
                             payload=self.parts[index] if payload is None else payload)
        self.worker.handle(protocol.unpack(data)[0])

    def results(self):
        return self.sock.packets(protocol.TASK_RESULT)

    def test_in_order(self):
        for i in (0, 1, 2):
            self.feed(i)
        [result] = self.results()
        self.assertEqual(protocol.parse_result(result["payload"]), solved(12))

    def test_out_of_order(self):
        for i in (2, 0, 1):
            self.feed(i)
        [result] = self.results()
        self.assertEqual(protocol.parse_result(result["payload"]), solved(12))

    def test_missing_fragment_means_no_result(self):
        self.feed(0)
        self.feed(2)
        self.assertEqual(self.results(), [])
        self.assertEqual(self.worker.executions, 0)
        self.feed(1)                                     # the late fragment completes it
        self.assertEqual(len(self.results()), 1)

    def test_repeated_identical_fragment(self):
        for i in (0, 0, 1, 1, 2):
            self.feed(i)
        self.assertEqual(len(self.results()), 1)
        self.assertEqual(self.worker.executions, 1)

    def test_fragments_of_different_attempts_are_not_mixed(self):
        self.feed(0, attempt=1)
        self.feed(1, attempt=2)
        self.feed(2, attempt=1)
        self.assertEqual(self.results(), [])
        self.feed(1, attempt=1)
        [result] = self.results()
        self.assertEqual(result["attempt"], 1)

    def test_index_outside_count_is_dropped(self):
        self.feed(0, count=3)
        data = protocol.pack(protocol.TASK_DISPATCH, task_id=12, worker_id=self.MY_ID, attempt=1,
                             frag_index=3, frag_count=3, payload=b"x")
        self.worker.handle(protocol.unpack(data)[0])
        zero = protocol.pack(protocol.TASK_DISPATCH, task_id=12, worker_id=self.MY_ID, attempt=1,
                             frag_index=0, frag_count=0, payload=b"x")
        self.worker.handle(protocol.unpack(zero)[0])
        self.assertEqual(self.results(), [])

    def test_inconsistent_count_produces_no_result(self):
        self.feed(0, count=3)
        self.feed(1, count=2)                            # claims only 2 fragments
        self.assertEqual(self.results(), [])             # 16 bytes is not a valid dispatch
        self.assertEqual(self.worker.executions, 0)

    def test_inconsistent_repeated_fragment_cannot_produce_an_accepted_result(self):
        """The worker keeps the last copy of a fragment; the server must reject what it computes."""
        sock, log = FakeSocket(), io.StringIO()
        coord = server.Coordinator(sock, server_args(fragment_bytes=8), log)
        for addr in WORKER_ADDRS[:4]:
            coord.receive(join_packet(), addr, T0)
        coord.maintenance(T0)
        owner = coord.tasks[2].worker_id
        start, end = protocol.task_range(2, config.RANGE_SIZE)
        self.parts = fragments(protocol.dispatch_payload(start, end, config.DIFFICULTY), 8)
        forged = protocol.dispatch_payload(start - 5000, end, config.DIFFICULTY)[:8]   # start moved into task 1
        self.worker.my_id = owner
        self.MY_ID = owner
        self.feed(0, task_id=2)
        self.feed(0, task_id=2, payload=forged)          # same index, different bytes
        self.feed(1, task_id=2)
        self.feed(2, task_id=2)
        for packet in self.results():
            coord.receive(protocol.pack(protocol.TASK_RESULT, task_id=2, worker_id=owner, attempt=1,
                                        payload=packet["payload"]), WORKER_ADDRS[owner - 1], T0 + 0.01)
        [result] = self.results()
        self.assertEqual(protocol.parse_result(result["payload"]), solved(1))   # wrong range was solved
        self.assertFalse(coord.tasks[2].completed)
        self.assertIn("invalid_result:invalid_result_values", notes(log, "DROP"))


class ServerReassemblesResults(Quiet):
    def setUp(self):
        super().setUp()
        self.sock, self.log = FakeSocket(), io.StringIO()
        self.server = server.Coordinator(self.sock, server_args(), self.log)
        for addr in WORKER_ADDRS[:4]:
            self.server.receive(join_packet(), addr, T0)
        self.server.maintenance(T0)
        self.task_id, self.attempt = self.server.workers[1].busy
        self.parts = fragments(protocol.result_payload(*solved(self.task_id)), 8)

    def feed(self, index, count=2, payload=None, now=T0 + 0.01):
        data = protocol.pack(protocol.TASK_RESULT, task_id=self.task_id, worker_id=1,
                             attempt=self.attempt, frag_index=index, frag_count=count,
                             payload=self.parts[index] if payload is None else payload)
        self.server.receive(data, WORKER_ADDRS[0], now)

    def done(self):
        return self.server.tasks[self.task_id].completed

    def drops(self):
        return notes(self.log, "DROP")

    def test_in_order(self):
        self.feed(0)
        self.assertFalse(self.done())
        self.feed(1)
        self.assertTrue(self.done())
        self.assertEqual(self.server.tasks[self.task_id].result, solved(self.task_id))

    def test_out_of_order(self):
        self.feed(1)
        self.feed(0)
        self.assertTrue(self.done())

    def test_missing_fragment_expires(self):
        self.feed(0)
        self.assertIn((self.task_id, self.attempt), self.server.parts)
        self.server.maintenance(T0 + 0.01 + config.TASK_TIMEOUT)
        self.assertNotIn((self.task_id, self.attempt), self.server.parts)
        self.assertFalse(self.done())

    def test_repeated_identical_fragment(self):
        self.feed(0)
        self.feed(0)
        self.feed(1)
        self.assertTrue(self.done())
        self.assertEqual(self.server.finished, 1)

    def test_repeated_fragment_with_different_bytes_is_rejected(self):
        self.feed(0)
        self.feed(0, payload=b"\xff" * 8)
        self.assertIn("invalid_result:inconsistent_fragments", self.drops())
        self.feed(1)                                       # the partial state was discarded
        self.assertFalse(self.done())

    def test_inconsistent_count_is_rejected(self):
        self.feed(0, count=2)
        self.feed(1, count=3, payload=self.parts[1])
        self.assertIn("invalid_result:inconsistent_fragments", self.drops())
        self.assertFalse(self.done())

    def test_too_many_bytes_is_rejected(self):
        self.feed(0, count=3)
        self.feed(1, count=3, payload=b"\x00" * 8)
        self.assertIn("invalid_result:oversized_result", self.drops())
        self.assertFalse(self.done())

    def test_index_outside_count_is_invalid_framing(self):
        self.feed(0, count=2)
        data = protocol.pack(protocol.TASK_RESULT, task_id=self.task_id, worker_id=1,
                             attempt=self.attempt, frag_index=2, frag_count=2, payload=b"x")
        self.server.receive(data, WORKER_ADDRS[0], T0 + 0.02)
        self.assertIn("invalid_framing", self.drops())

    def test_fragments_of_a_wrong_result_are_rejected_after_reassembly(self):
        found, nonce = solved(self.task_id)
        self.parts = fragments(protocol.result_payload(found, nonce + 1), 8)
        self.feed(0)
        self.feed(1)
        self.assertIn("invalid_result:invalid_result_values", self.drops())
        self.assertFalse(self.done())


class EndToEndWithFragmentBytes8(Quiet):
    """Server with --fragment-bytes 8 and four real Worker objects, all in memory."""

    def test_every_task_completes_once(self):
        clock = Clock(T0)
        server_sock, log = FakeSocket(), io.StringIO()
        coord = server.Coordinator(server_sock, server_args(fragment_bytes=8), log)
        with mock.patch.object(worker.time, "monotonic", clock):
            workers = []
            for wid, addr in enumerate(WORKER_ADDRS[:4], start=1):
                coord.receive(join_packet(), addr, clock.now)
                workers.append(worker.Worker(FakeSocket(clock=clock), SERVER_ADDR, wid))
            delivered = 0
            while coord.completed_at is None:
                clock.advance(0.001)
                coord.maintenance(clock.now)
                outbox, server_sock.sent[:] = list(server_sock.sent), []
                for data, addr in outbox:
                    wid = WORKER_ADDRS.index(addr) + 1
                    workers[wid - 1].handle(protocol.unpack(data)[0])
                for wid, w in enumerate(workers, start=1):
                    for data, _ in w.sock.sent:
                        coord.receive(data, WORKER_ADDRS[wid - 1], clock.now)
                        delivered += 1
                    w.sock.sent.clear()
        self.assertEqual(coord.finished, config.NUM_TASKS)
        self.assertEqual(sum(w.executions for w in workers), config.NUM_TASKS)
        self.assertEqual(coord.duplicates + coord.reassignments, 0)
        self.assertEqual(notes(log, "DROP"), [])


if __name__ == "__main__":
    unittest.main()
