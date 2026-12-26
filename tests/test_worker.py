"""State-machine tests for worker.py, driven with a fake socket and a fake clock.

Run from the project root:  python -m unittest discover -s tests -v
"""
import logging
import unittest
from unittest import mock

from support import (SERVER_ADDR, Clock, FakeSocket, ack_packet, config, dispatch_packet,
                     protocol, solved)

import worker  # noqa: E402

MY_ID = 3


class WorkerTestCase(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.clock = Clock()
        patcher = mock.patch.object(worker.time, "monotonic", self.clock)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.sock = FakeSocket(clock=self.clock)
        self.worker = worker.Worker(self.sock, SERVER_ADDR, MY_ID)

    def dispatch(self, task_id, attempt=1, worker_id=MY_ID):
        packet, _ = protocol.unpack(dispatch_packet(task_id, worker_id, attempt))
        self.worker.handle(packet)

    def ack(self, task_id, attempt=1):
        packet, _ = protocol.unpack(ack_packet(task_id, MY_ID, attempt))
        self.worker.handle(packet)

    def results(self, task_id=None):
        return [p for p in self.sock.packets(protocol.TASK_RESULT)
                if task_id is None or p["task_id"] == task_id]

    def send_times_until_quiet(self, seconds):
        """Step the clock through `seconds`, running retransmit() like the main loop."""
        times = []
        end = self.clock.now + seconds
        while self.clock.now < end:
            before = len(self.results())
            self.worker.retransmit()
            if len(self.results()) > before:
                times.append(self.clock.now)
            self.clock.advance(0.001)
        return times


class Join(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.clock = Clock()
        patcher = mock.patch.object(worker.time, "monotonic", self.clock)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.join_times = []

    def assertGaps(self, times, expected):
        """Gaps between sends match the timeouts, give or take one 20 ms receive tick."""
        gaps = [b - a for a, b in zip(times, times[1:])]
        self.assertEqual(len(gaps), len(expected))
        for gap, want in zip(gaps, expected):
            self.assertGreaterEqual(gap, want - 1e-9)
            self.assertLessEqual(gap, want + config.RECV_TIMEOUT + 1e-9)

    def server_answers_on_join(self, n, assigned_id=2, early=()):
        """A server that ignores the first n-1 JOINs, then sends early dispatches and JOIN_ACK."""
        def on_send(packet, _data, _addr):
            if packet["type"] == protocol.WORKER_JOIN:
                self.join_times.append(self.clock.now)
                if len(self.join_times) == n:
                    for item in early:
                        sock.inbox.append((item, SERVER_ADDR))
                    sock.inbox.append((protocol.pack(protocol.JOIN_ACK, worker_id=assigned_id), SERVER_ADDR))
        sock = FakeSocket(clock=self.clock, on_send=on_send)
        return sock

    def test_join_retries_with_doubling_timeout_until_acked(self):
        sock = self.server_answers_on_join(3)
        my_id, early = worker.join(sock, SERVER_ADDR)
        self.assertEqual(my_id, 2)
        self.assertEqual(early, [])
        self.assertGaps(self.join_times, [0.3, 0.6])

    def test_join_gives_up_after_max_tries_with_capped_backoff(self):
        sock = self.server_answers_on_join(10**6)
        my_id, early = worker.join(sock, SERVER_ADDR)
        self.assertIsNone(my_id)
        self.assertEqual(early, [])
        self.assertEqual(len(self.join_times), worker.JOIN_MAX_TRIES)
        expected = [min(worker.JOIN_RTO_MAX, worker.JOIN_RTO_INITIAL * 2 ** i)
                    for i in range(worker.JOIN_MAX_TRIES - 1)]
        self.assertGaps(self.join_times, expected)

    def test_dispatch_that_arrives_before_join_ack_is_kept(self):
        early = [dispatch_packet(7, 2, 1), dispatch_packet(8, 4, 1)]   # second is for another worker
        sock = self.server_answers_on_join(1, assigned_id=2, early=early)
        my_id, kept = worker.join(sock, SERVER_ADDR)
        self.assertEqual(my_id, 2)
        self.assertEqual([p["task_id"] for p in kept], [7])

    def test_packets_from_other_senders_are_ignored(self):
        sock = FakeSocket(clock=self.clock)
        sock.inbox.append((protocol.pack(protocol.JOIN_ACK, worker_id=9), ("127.0.0.1", 4444)))
        sock.inbox.append((protocol.pack(protocol.JOIN_ACK, worker_id=5), SERVER_ADDR))
        my_id, _ = worker.join(sock, SERVER_ADDR)
        self.assertEqual(my_id, 5)


class Results(WorkerTestCase):
    def test_dispatch_is_solved_and_result_sent(self):
        self.dispatch(12)
        [result] = self.results()
        self.assertEqual((result["task_id"], result["worker_id"], result["attempt"]), (12, MY_ID, 1))
        self.assertEqual(protocol.parse_result(result["payload"]), solved(12))
        self.assertEqual(self.worker.executions, 1)
        self.assertIn(12, self.worker.pending)

    def test_lost_ack_causes_bounded_retransmission_with_backoff(self):
        self.dispatch(12)
        first = self.clock.now
        times = [first] + self.send_times_until_quiet(20)
        self.assertEqual(len(times), config.RESULT_MAX_TRIES)
        gaps = [round(b - a, 2) for a, b in zip(times, times[1:])]
        self.assertEqual(gaps, [0.3, 0.6, 1.2, 2.0])        # doubles, capped at RTO_MAX
        self.assertEqual(self.worker.retransmissions, config.RESULT_MAX_TRIES - 1)
        self.assertEqual(self.worker.give_ups, 1)
        self.assertNotIn(12, self.worker.pending)
        resent = self.results(12)
        self.assertTrue(all(p["payload"] == resent[0]["payload"] for p in resent))

    def test_ack_stops_retransmission(self):
        self.dispatch(12)
        self.send_times_until_quiet(0.35)                    # one retransmission
        self.ack(12)
        self.assertEqual(self.send_times_until_quiet(10), [])
        self.assertEqual(self.worker.acked, 1)
        self.assertEqual(self.worker.give_ups, 0)

    def test_ack_naming_another_attempt_still_stops_retransmission(self):
        self.dispatch(12, attempt=2)
        self.ack(12, attempt=1)
        self.assertEqual(self.send_times_until_quiet(5), [])

    def test_delayed_ack_within_rto_needs_no_retransmission(self):
        self.dispatch(12)
        self.clock.advance(0.150)                            # like the delay150 scenario
        self.worker.retransmit()
        self.ack(12)
        self.assertEqual(len(self.results(12)), 1)
        self.assertEqual(self.worker.retransmissions, 0)
        # RTT 150 ms -> RTO = 150 + 4 * 75 = 450 ms (RFC 6298 first sample)
        self.assertAlmostEqual(self.worker.rto.TimeoutInterval, 0.45, places=6)

    def test_karn_rule_ignores_rtt_of_retransmitted_result(self):
        self.dispatch(12)
        self.send_times_until_quiet(0.35)
        self.ack(12)
        self.assertIsNone(self.worker.rto.EstimatedRTT)

    def test_rto_stays_within_bounds(self):
        rto = worker.RtoEstimator()
        rto.sample(0.0001)
        self.assertEqual(rto.TimeoutInterval, worker.RTO_MIN)
        for _ in range(10):
            rto.backoff()
        self.assertEqual(rto.TimeoutInterval, worker.RTO_MAX)

    def test_unexpected_ack_is_ignored(self):
        self.ack(99)
        self.assertEqual(self.worker.acked, 0)

    def test_packet_for_another_worker_is_dropped(self):
        self.dispatch(12, worker_id=MY_ID + 1)
        self.assertEqual(self.results(), [])
        self.assertEqual(self.worker.executions, 0)


class Cache(WorkerTestCase):
    def test_redispatch_reuses_cached_result_without_solving_again(self):
        self.dispatch(12, attempt=1)
        self.ack(12, attempt=1)
        with mock.patch.object(worker.protocol, "solve", side_effect=AssertionError("solved twice")):
            self.dispatch(12, attempt=2)
        first, second = self.results(12)
        self.assertEqual(second["attempt"], 2)
        self.assertEqual(second["payload"], first["payload"])
        self.assertEqual((self.worker.executions, self.worker.cache_hits), (1, 1))

    def test_redispatch_while_unacked_keeps_try_count_for_karn(self):
        self.dispatch(12, attempt=1)
        self.dispatch(12, attempt=2)
        self.assertEqual(self.worker.pending[12]["tries"], 2)
        self.ack(12, attempt=2)
        self.assertIsNone(self.worker.rto.EstimatedRTT)

    def test_different_task_is_not_served_from_cache(self):
        self.dispatch(12)
        self.dispatch(13)
        self.assertEqual((self.worker.executions, self.worker.cache_hits), (2, 0))


class BadDispatches(WorkerTestCase):
    def test_short_or_impossible_dispatch_is_dropped(self):
        cases = [b"\x00" * 9,
                 protocol.dispatch_payload(10, 10, 3),          # empty range
                 protocol.dispatch_payload(10, 20, 65)]         # more than 64 hex zeros
        for payload in cases:
            with self.subTest(payload=payload):
                packet, _ = protocol.unpack(protocol.pack(
                    protocol.TASK_DISPATCH, task_id=1, worker_id=MY_ID, attempt=1, payload=payload))
                self.worker.handle(packet)
        self.assertEqual(self.results(), [])
        self.assertEqual(self.worker.executions, 0)

    def test_invalid_dispatch_does_not_end_idle_period(self):
        self.dispatch(1)
        self.clock.advance(0.2)
        packet, _ = protocol.unpack(protocol.pack(
            protocol.TASK_DISPATCH, task_id=2, worker_id=MY_ID, attempt=1, payload=b"\x00" * 9))
        self.worker.handle(packet)
        self.clock.advance(0.2)
        self.dispatch(3)
        self.assertAlmostEqual(self.worker.idle_total, 0.4, places=6)


class IdleAndShutdown(WorkerTestCase):
    def test_idle_time_is_result_sent_to_next_dispatch(self):
        self.dispatch(1)
        self.clock.advance(0.25)
        self.dispatch(2)
        self.clock.advance(0.10)
        self.dispatch(3)
        self.assertAlmostEqual(self.worker.idle_total, 0.35, places=6)

    def test_exits_after_server_silence_once_work_is_done(self):
        self.dispatch(1)
        self.ack(1)
        start = self.clock.now
        reason = self.worker.run([])
        self.assertEqual(reason, "idle timeout")
        self.assertGreaterEqual(self.clock.now - start, worker.IDLE_EXIT_AFTER)

    def test_does_not_exit_idle_while_a_result_is_unacked(self):
        self.dispatch(1)
        # The 5 tries end after ~4.1 s, then the 10 s idle timer must still run out.
        start = self.clock.now
        reason = self.worker.run([])
        self.assertEqual(reason, "idle timeout")
        self.assertEqual(self.worker.give_ups, 1)
        self.assertGreater(self.clock.now - start, worker.IDLE_EXIT_AFTER)

    def test_waits_without_exiting_before_the_first_task(self):
        sock = self.sock
        # 15 s of silence, then the first dispatch, then 10 s of silence.
        calls = {"n": 0}
        original = sock.recvfrom

        def recvfrom(size):
            calls["n"] += 1
            if calls["n"] == 750:                              # 750 * 20 ms = 15 s
                return dispatch_packet(4, MY_ID, 1), SERVER_ADDR
            if calls["n"] == 760:
                return ack_packet(4, MY_ID, 1), SERVER_ADDR
            return original(size)
        sock.recvfrom = recvfrom
        self.assertEqual(self.worker.run([]), "idle timeout")
        self.assertEqual(self.worker.executions, 1)

    def test_stops_after_repeated_connection_errors(self):
        for _ in range(worker.MAX_CONN_ERRORS):
            self.sock.inbox.append(ConnectionResetError("port unreachable"))
        with mock.patch.object(worker.time, "sleep"):
            self.assertEqual(self.worker.run([]), "server unreachable")

    def test_early_dispatches_are_handled_first(self):
        early = [protocol.unpack(dispatch_packet(5, MY_ID, 1))[0]]
        self.sock.inbox.append((ack_packet(5, MY_ID, 1), SERVER_ADDR))
        self.assertEqual(self.worker.run(early), "idle timeout")
        self.assertEqual(self.worker.executions, 1)
        self.assertEqual(self.worker.acked, 1)

    def test_stats_report_counters(self):
        self.dispatch(1)
        self.ack(1)
        stats = self.worker.stats()
        self.assertEqual((stats["executions"], stats["acked"], stats["tasks_cached"]), (1, 1, 1))


if __name__ == "__main__":
    unittest.main()
