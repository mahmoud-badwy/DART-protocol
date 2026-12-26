"""State-machine tests for server.py (Coordinator), driven with a fake socket and clock.

Run from the project root:  python -m unittest discover -s tests -v
"""
import io
import logging
import tempfile
import unittest
from pathlib import Path

from support import (WORKER_ADDRS, FakeSocket, config, csv_rows, dispatch_packet,
                     heartbeat_packet, join_packet, notes, protocol, result_packet,
                     server_args, solved)

import server  # noqa: E402

T0 = 1000.0


class ServerTestCase(unittest.TestCase):
    """Starts a Coordinator with four registered workers and the first four tasks dispatched."""

    workers = 4
    fragment_bytes = protocol.MAX_PAYLOAD

    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.sock = FakeSocket()
        self.log = io.StringIO()
        self.server = server.Coordinator(
            self.sock, server_args(workers=self.workers, fragment_bytes=self.fragment_bytes), self.log)
        for addr in WORKER_ADDRS[:self.workers]:
            self.server.receive(join_packet(), addr, T0)
        self.server.maintenance(T0)

    # helpers --------------------------------------------------------------
    def send(self, data, worker_id, now):
        self.server.receive(data, WORKER_ADDRS[worker_id - 1], now)

    def heartbeat_all(self, now, skip=()):
        for wid in range(1, self.workers + 1):
            if wid not in skip:
                self.send(heartbeat_packet(wid), wid, now)

    def busy(self, worker_id):
        return self.server.workers[worker_id].busy

    def dispatches(self):
        return self.sock.packets(protocol.TASK_DISPATCH)

    def acks(self, task_id=None):
        return [p for p in self.sock.packets(protocol.ACK_RESULT)
                if task_id is None or p["task_id"] == task_id]

    def drops(self):
        return notes(self.log, "DROP")

    def complete(self, worker_id, now):
        """Return the accepted result for whatever the worker is busy with."""
        task_id, attempt = self.busy(worker_id)
        self.send(result_packet(task_id, worker_id, attempt), worker_id, now)
        return task_id, attempt


class Registration(ServerTestCase):
    def test_workers_get_ids_1_to_4_and_work_starts(self):
        joins = self.sock.packets(protocol.JOIN_ACK)
        self.assertEqual([p["worker_id"] for p in joins], [1, 2, 3, 4])
        self.assertEqual([p["addr"] for p in joins], WORKER_ADDRS[:4])
        self.assertIn("START", notes(self.log, "STATE"))
        self.assertEqual(sorted(self.busy(w) for w in range(1, 5)),
                         [(0, 1), (1, 1), (2, 1), (3, 1)])

    def test_no_dispatch_before_all_workers_join(self):
        sock, log = FakeSocket(), io.StringIO()
        coord = server.Coordinator(sock, server_args(), log)
        for addr in WORKER_ADDRS[:3]:
            coord.receive(join_packet(), addr, T0)
        coord.maintenance(T0 + 5)
        self.assertEqual(sock.packets(protocol.TASK_DISPATCH), [])
        self.assertIsNone(coord.started)

    def test_repeated_join_keeps_the_same_id(self):
        self.sock.clear()
        self.server.receive(join_packet(), WORKER_ADDRS[2], T0 + 0.1)
        self.assertEqual([p["worker_id"] for p in self.sock.packets(protocol.JOIN_ACK)], [3])
        self.assertEqual(len(self.server.workers), 4)

    def test_fifth_worker_is_refused(self):
        self.sock.clear()
        self.server.receive(join_packet(), WORKER_ADDRS[4], T0 + 0.1)
        self.assertEqual(self.sock.packets(protocol.JOIN_ACK), [])
        self.assertIn("worker_pool_full", self.drops())

    def test_join_with_nonzero_fields_is_invalid(self):
        bad = protocol.pack(protocol.WORKER_JOIN, worker_id=7)
        self.server.receive(bad, WORKER_ADDRS[5], T0)
        self.assertIn("invalid_join", self.drops())
        self.assertEqual(len(self.server.workers), 4)


class ResultHandling(ServerTestCase):
    def test_valid_result_is_accepted_acked_and_next_task_sent(self):
        task_id, attempt = self.complete(1, T0 + 0.01)
        self.assertTrue(self.server.tasks[task_id].completed)
        self.assertEqual(self.server.finished, 1)
        self.assertEqual(len(self.acks(task_id)), 1)
        self.assertIsNone(self.busy(1))
        self.server.maintenance(T0 + 0.02)
        self.assertEqual(self.busy(1), (4, 1))

    def test_duplicate_result_is_acked_but_counted_once(self):
        task_id, attempt = self.complete(1, T0 + 0.01)
        for i in range(3):
            self.send(result_packet(task_id, 1, attempt), 1, T0 + 0.02 + i * 0.01)
        self.assertEqual(self.server.finished, 1)
        self.assertEqual(self.server.duplicates, 3)
        self.assertEqual(len(self.acks(task_id)), 4)
        self.assertEqual(notes(self.log, "STATE").count("DUPLICATE_RESULT"), 3)
        accepted = [n for n in notes(self.log, "STATE") if n.startswith("RESULT;")]
        self.assertEqual(len(accepted), 1)

    def test_conflicting_duplicate_is_dropped_without_ack(self):
        task_id, attempt = self.complete(1, T0 + 0.01)
        self.sock.clear()
        self.send(result_packet(task_id, 1, attempt, found_nonce=(0, 0)), 1, T0 + 0.02)
        self.assertIn("conflicting_duplicate_result", self.drops())
        self.assertEqual(self.acks(), [])
        self.assertEqual(self.server.tasks[task_id].result, solved(task_id))

    def test_result_from_another_worker_is_unauthorized(self):
        task_id, attempt = self.busy(1)
        self.send(result_packet(task_id, 3, attempt), 3, T0 + 0.01)
        self.assertIn("unauthorized_attempt", self.drops())
        self.assertFalse(self.server.tasks[task_id].completed)

    def test_result_for_unknown_attempt_is_unauthorized(self):
        task_id, attempt = self.busy(1)
        self.send(result_packet(task_id, 1, attempt + 1), 1, T0 + 0.01)
        self.assertIn("unauthorized_attempt", self.drops())

    def test_result_for_task_out_of_range_is_dropped(self):
        bad = protocol.pack(protocol.TASK_RESULT, task_id=config.NUM_TASKS, worker_id=1, attempt=1,
                            payload=protocol.result_payload(0, 0))
        self.send(bad, 1, T0 + 0.01)
        self.assertIn("unknown_task", self.drops())

    def test_wrong_nonce_is_rejected(self):
        task_id, attempt = self.busy(1)
        found, nonce = solved(task_id)
        start, end = protocol.task_range(task_id, config.RANGE_SIZE)
        for bad in [(1, nonce + 1), (1, end), (1, start - 1 if start else end + 5), (2, nonce), (0, 7)]:
            with self.subTest(result=bad):
                self.send(result_packet(task_id, 1, attempt, found_nonce=bad), 1, T0 + 0.01)
        self.assertEqual(sum(d.startswith("invalid_result") for d in self.drops()), 5)
        self.assertFalse(self.server.tasks[task_id].completed)

    def test_result_with_bad_payload_size_is_rejected(self):
        task_id, attempt = self.busy(1)
        bad = protocol.pack(protocol.TASK_RESULT, task_id=task_id, worker_id=1, attempt=attempt,
                            payload=b"\x01\x02\x03")
        self.send(bad, 1, T0 + 0.01)
        self.assertTrue(any(d.startswith("invalid_result") for d in self.drops()))

    def test_packet_from_unregistered_address_is_dropped(self):
        task_id, attempt = self.busy(1)
        self.server.receive(result_packet(task_id, 1, attempt), WORKER_ADDRS[6], T0 + 0.01)
        self.assertIn("unknown_worker", self.drops())
        self.assertFalse(self.server.tasks[task_id].completed)

    def test_worker_id_must_match_its_address(self):
        task_id, attempt = self.busy(2)
        self.server.receive(result_packet(task_id, 2, attempt), WORKER_ADDRS[0], T0 + 0.01)
        self.assertIn("unknown_worker", self.drops())

    def test_other_framing_problems_are_dropped(self):
        self.send(protocol.pack(protocol.HEARTBEAT, worker_id=1, flags=1,
                                payload=protocol.heartbeat_payload()), 1, T0)
        self.send(protocol.pack(protocol.HEARTBEAT, worker_id=1, payload=b"xx"), 1, T0)
        self.send(protocol.pack(protocol.ACK_RESULT, worker_id=1), 1, T0)
        self.send(dispatch_packet(0, 1, 1), 1, T0)
        self.send(b"\x00" * (config.MAX_PACKET + 1), 1, T0)
        self.send(b"junk", 1, T0)
        self.assertEqual(self.drops(), ["invalid_framing", "invalid_heartbeat",
                                        "unexpected_message_type", "unexpected_message_type",
                                        "oversized", "too_short"])


class TimeoutsAndReassignment(ServerTestCase):
    def test_task_timeout_reassigns_to_a_different_worker(self):
        task_id, _ = self.busy(1)
        for wid in (2, 3, 4):
            self.complete(wid, T0 + 0.01)
        self.server.maintenance(T0 + 0.02)          # workers 2-4 get tasks 4-6
        for wid in (2, 3):
            self.complete(wid, T0 + 0.03)            # free two workers
        self.heartbeat_all(T0 + 0.4)
        self.sock.clear()
        self.server.maintenance(T0 + config.TASK_TIMEOUT + 0.001)
        moved = [p for p in self.dispatches() if p["task_id"] == task_id]
        self.assertEqual(len(moved), 1)
        self.assertEqual(moved[0]["attempt"], 2)
        self.assertNotEqual(moved[0]["worker_id"], 1)
        self.assertEqual(self.server.timeouts, 1)
        self.assertEqual(self.server.reassigned_tasks, {task_id})
        self.assertIn("REASSIGN", notes(self.log, "STATE"))
        self.assertIn("REQUEUE;task_timeout", notes(self.log, "STATE"))

    def test_no_timeout_before_deadline(self):
        self.heartbeat_all(T0 + 0.3)
        self.sock.clear()
        self.server.maintenance(T0 + config.TASK_TIMEOUT - 0.01)
        self.assertEqual(self.dispatches(), [])
        self.assertEqual(self.server.timeouts, 0)

    def test_stale_attempt_is_not_accepted_but_later_acked_as_duplicate(self):
        task_id, _ = self.busy(1)
        self.complete(2, T0 + 0.01)                  # worker 2 is free to take the retry
        self.heartbeat_all(T0 + 0.4)
        self.server.maintenance(T0 + config.TASK_TIMEOUT + 0.001)
        new_owner = self.server.tasks[task_id].worker_id
        self.assertNotIn(new_owner, (None, 1))
        self.sock.clear()
        # The old owner's late result for attempt 1: stale, no ACK yet.
        self.send(result_packet(task_id, 1, 1), 1, T0 + 0.6)
        self.assertIn("stale_attempt", self.drops())
        self.assertEqual(self.server.stale_results, 1)
        self.assertEqual(self.acks(task_id), [])
        self.assertFalse(self.server.tasks[task_id].completed)
        # The new owner finishes attempt 2: accepted.
        self.send(result_packet(task_id, new_owner, 2), new_owner, T0 + 0.61)
        self.assertTrue(self.server.tasks[task_id].completed)
        # The old owner retries attempt 1: now ACKed as a duplicate, not counted again.
        self.send(result_packet(task_id, 1, 1), 1, T0 + 0.62)
        self.assertEqual(self.server.duplicates, 1)
        self.assertEqual([p["attempt"] for p in self.acks(task_id)], [2, 1])
        self.assertEqual(self.server.tasks[task_id].result, solved(task_id))

    def test_dead_worker_is_detected_and_its_task_moved(self):
        task_id, _ = self.busy(1)
        self.complete(2, T0 + 0.01)
        for step in range(1, 6):                     # workers 2-4 stay alive, worker 1 is silent
            now = T0 + step * 0.2
            self.heartbeat_all(now, skip=(1,))
            for wid in (2, 3, 4):
                if self.busy(wid) is not None and self.busy(wid)[0] != task_id:
                    self.complete(wid, now)
            self.server.maintenance(now)
        self.assertFalse(self.server.workers[1].active)
        self.assertEqual(self.server.worker_failures, 1)
        self.assertIn("WORKER_TIMEOUT", notes(self.log, "STATE"))
        owner = self.server.tasks[task_id].worker_id
        self.assertIn(owner, (2, 3, 4))
        self.assertGreaterEqual(self.server.tasks[task_id].attempt, 2)

    def test_dead_worker_gets_no_new_work_and_can_recover(self):
        for step in range(1, 7):
            self.heartbeat_all(T0 + step * 0.2, skip=(1,))
            self.server.maintenance(T0 + step * 0.2)
        self.assertFalse(self.server.workers[1].active)
        self.sock.clear()
        self.server.maintenance(T0 + 1.3)
        self.assertFalse(any(p["worker_id"] == 1 for p in self.dispatches()))
        self.send(heartbeat_packet(1), 1, T0 + 1.4)
        self.assertTrue(self.server.workers[1].active)
        self.assertIn("WORKER_RECOVERED", notes(self.log, "STATE"))

    def test_heartbeats_keep_a_slow_worker_alive(self):
        for step in range(1, 11):
            self.heartbeat_all(T0 + step * 0.2)
            self.server.maintenance(T0 + step * 0.2)
        self.assertTrue(all(w.active for w in self.server.workers.values()))
        self.assertEqual(self.server.worker_failures, 0)


class FullRun(ServerTestCase):
    def test_all_tasks_complete_exactly_once_and_summary_is_written(self):
        now = T0
        while self.server.completed_at is None:
            now += 0.001
            for wid in range(1, 5):
                if self.busy(wid) is not None:
                    self.complete(wid, now)
            self.server.maintenance(now)
        accepted = [r for r in csv_rows(self.log)
                    if r["event"] == "STATE" and r["note"].startswith("RESULT;")]
        self.assertEqual(sorted(int(r["task_id"]) for r in accepted), list(range(config.NUM_TASKS)))
        self.assertEqual(self.server.duplicates + self.server.reassignments, 0)
        self.assertIn("COMPLETE", notes(self.log, "STATE"))
        self.assertTrue(all(task.completed for task in self.server.tasks))
        per_worker = [w.accepted for w in self.server.workers.values()]
        self.assertEqual(sum(per_worker), config.NUM_TASKS)
        self.assertTrue(all(n > 0 for n in per_worker))
        with tempfile.TemporaryDirectory() as tmp:
            self.server.summary(Path(tmp))
            summary = (Path(tmp) / "server_summary.csv").read_text().splitlines()
        self.assertTrue(summary[1].startswith(f"PASS,{config.NUM_TASKS},4,"))


if __name__ == "__main__":
    unittest.main()
