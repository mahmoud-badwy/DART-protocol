"""Unit tests for the DART v1.0 wire format (protocol.py).

Run from the project root:
    python -m unittest discover -s tests -v
"""
import struct
import sys
import unittest
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config    # noqa: E402
import protocol  # noqa: E402


def corrupt(data, index):
    """Return a copy of data with one byte flipped."""
    data = bytearray(data)
    data[index] ^= 0xFF
    return bytes(data)


def recrc(data):
    """Recompute the checksum so a test can reach the checks after the CRC."""
    hdr = bytearray(data[:protocol.HEADER_SIZE])
    hdr[12:16] = b"\x00\x00\x00\x00"
    crc = zlib.crc32(bytes(hdr) + data[protocol.HEADER_SIZE:]) & 0xFFFFFFFF
    hdr[12:16] = struct.pack("!I", crc)
    return bytes(hdr) + data[protocol.HEADER_SIZE:]


class HeaderLayout(unittest.TestCase):
    def test_header_is_16_bytes(self):
        self.assertEqual(protocol.HEADER_SIZE, 16)
        self.assertEqual(struct.calcsize(protocol.HEADER_FMT), 16)

    def test_max_payload_fits_packet_limit(self):
        self.assertEqual(protocol.MAX_PAYLOAD, config.MAX_PACKET - 16)
        self.assertEqual(protocol.MAX_PAYLOAD, 496)

    def test_message_codes(self):
        self.assertEqual(
            (protocol.WORKER_JOIN, protocol.JOIN_ACK, protocol.HEARTBEAT,
             protocol.TASK_DISPATCH, protocol.TASK_RESULT, protocol.ACK_RESULT),
            (0, 1, 2, 3, 4, 5))
        self.assertEqual(len(protocol.MSG_NAMES), 6)

    def test_field_offsets_big_endian(self):
        data = protocol.pack(protocol.TASK_RESULT, task_id=0x01020304,
                             worker_id=0x0506, attempt=7,
                             payload=b"\xAA" * 9, frag_index=2, frag_count=3)
        self.assertEqual(data[0], (1 << 4) | protocol.TASK_RESULT)  # version | type
        self.assertEqual(data[1], 0)                                 # flags
        self.assertEqual(data[2:6], b"\x01\x02\x03\x04")             # Task_ID
        self.assertEqual(data[6:8], b"\x05\x06")                     # Worker_ID
        self.assertEqual(data[8], 7)                                 # Attempt_Num
        self.assertEqual(data[9], (2 << 4) | 3)                      # Frag idx | count
        self.assertEqual(data[10:12], b"\x00\x09")                   # Payload_Len

    def test_checksum_covers_header_and_payload(self):
        payload = protocol.result_payload(1, 42)
        data = protocol.pack(protocol.TASK_RESULT, task_id=5, worker_id=2,
                             attempt=1, payload=payload)
        zeroed = data[:12] + b"\x00\x00\x00\x00"
        expected = zlib.crc32(zeroed + payload) & 0xFFFFFFFF
        self.assertEqual(struct.unpack("!I", data[12:16])[0], expected)


class RoundTrip(unittest.TestCase):
    CASES = [
        (protocol.WORKER_JOIN, dict(), b""),
        (protocol.JOIN_ACK, dict(worker_id=3), b""),
        (protocol.HEARTBEAT, dict(worker_id=3), struct.pack("!Q", 1793361011088123)),
        (protocol.TASK_DISPATCH, dict(task_id=57, worker_id=2, attempt=1),
         protocol.dispatch_payload(285000, 290000, 3)),
        (protocol.TASK_RESULT, dict(task_id=57, worker_id=2, attempt=1),
         protocol.result_payload(1, 285123)),
        (protocol.ACK_RESULT, dict(task_id=57, worker_id=2, attempt=1), b""),
    ]

    def test_every_message_type_round_trips(self):
        for msg_type, fields, payload in self.CASES:
            with self.subTest(msg=protocol.MSG_NAMES[msg_type]):
                packet, reason = protocol.unpack(
                    protocol.pack(msg_type, payload=payload, **fields))
                self.assertIsNone(reason)
                self.assertEqual(packet["type"], msg_type)
                self.assertEqual(packet["task_id"], fields.get("task_id", 0))
                self.assertEqual(packet["worker_id"], fields.get("worker_id", 0))
                self.assertEqual(packet["attempt"], fields.get("attempt", 0))
                self.assertEqual(packet["flags"], 0)
                self.assertEqual(packet["frag_index"], 0)
                self.assertEqual(packet["frag_count"], 1)
                self.assertEqual(packet["payload"], payload)

    def test_maximum_field_values(self):
        packet, reason = protocol.unpack(protocol.pack(
            protocol.TASK_RESULT, task_id=2**32 - 1, worker_id=2**16 - 1,
            attempt=255, flags=255, frag_index=15, frag_count=15,
            payload=b"x" * protocol.MAX_PAYLOAD))
        self.assertIsNone(reason)
        self.assertEqual(packet["task_id"], 2**32 - 1)
        self.assertEqual(packet["worker_id"], 2**16 - 1)
        self.assertEqual(packet["attempt"], 255)
        self.assertEqual(packet["flags"], 255)
        self.assertEqual((packet["frag_index"], packet["frag_count"]), (15, 15))
        self.assertEqual(len(packet["payload"]), protocol.MAX_PAYLOAD)

    def test_packet_sizes(self):
        sizes = {
            protocol.WORKER_JOIN: 16, protocol.JOIN_ACK: 16, protocol.ACK_RESULT: 16,
            protocol.HEARTBEAT: 16 + 8, protocol.TASK_DISPATCH: 16 + 17,
            protocol.TASK_RESULT: 16 + 9,
        }
        for msg_type, fields, payload in self.CASES:
            with self.subTest(msg=protocol.MSG_NAMES[msg_type]):
                data = protocol.pack(msg_type, payload=payload, **fields)
                self.assertEqual(len(data), sizes[msg_type])
                self.assertLessEqual(len(data), config.MAX_PACKET)


class PayloadHelpers(unittest.TestCase):
    def test_dispatch(self):
        self.assertEqual(protocol.parse_dispatch(
            protocol.dispatch_payload(10, 20, 4)), (10, 20, 4))

    def test_result(self):
        self.assertEqual(protocol.parse_result(protocol.result_payload(1, 99)), (1, 99))
        self.assertEqual(protocol.parse_result(protocol.result_payload(0, 0)), (0, 0))

    def test_heartbeat_carries_current_time(self):
        before = protocol.now_us()
        stamp = protocol.parse_heartbeat(protocol.heartbeat_payload())
        self.assertLessEqual(before, stamp)
        self.assertLessEqual(stamp, protocol.now_us())

    def test_wrong_payload_size_raises(self):
        with self.assertRaises(struct.error):
            protocol.parse_result(b"\x00" * 3)
        with self.assertRaises(struct.error):
            protocol.parse_dispatch(b"\x00" * 9)


class DropRules(unittest.TestCase):
    def setUp(self):
        self.good = protocol.pack(protocol.TASK_RESULT, task_id=57, worker_id=2,
                                  attempt=1, payload=protocol.result_payload(1, 7))

    def assertDropped(self, data, reason):
        packet, got = protocol.unpack(data)
        self.assertIsNone(packet)
        self.assertEqual(got, reason)

    def test_too_short(self):
        self.assertDropped(b"", "too_short")
        self.assertDropped(self.good[:15], "too_short")

    def test_bad_version(self):
        data = bytearray(self.good)
        data[0] = (2 << 4) | protocol.TASK_RESULT
        self.assertDropped(recrc(bytes(data)), "bad_version")

    def test_bad_type(self):
        for bad in (6, 15):
            with self.subTest(type=bad):
                data = bytearray(self.good)
                data[0] = (1 << 4) | bad
                self.assertDropped(recrc(bytes(data)), "bad_type")

    def test_bad_length(self):
        self.assertDropped(recrc(self.good + b"\x00"), "bad_length")
        self.assertDropped(recrc(self.good[:-1]), "bad_length")

    def test_any_flipped_byte_is_rejected(self):
        for i in range(len(self.good)):
            with self.subTest(byte=i):
                packet, reason = protocol.unpack(corrupt(self.good, i))
                self.assertIsNone(packet)
                self.assertIsNotNone(reason)

    def test_corrupted_payload_is_bad_checksum(self):
        self.assertDropped(corrupt(self.good, 20), "bad_checksum")

    def test_corrupted_checksum_field_is_bad_checksum(self):
        self.assertDropped(corrupt(self.good, 13), "bad_checksum")

    def test_corrupted_task_id_is_bad_checksum(self):
        self.assertDropped(corrupt(self.good, 3), "bad_checksum")

    def test_random_junk_is_rejected(self):
        self.assertIsNone(protocol.unpack(b"GET / HTTP/1.1\r\n\r\n")[0])
        self.assertIsNone(protocol.unpack(bytes(16))[0])

    def test_payload_too_large_raises(self):
        with self.assertRaises(ValueError):
            protocol.pack(protocol.TASK_RESULT, payload=b"x" * (protocol.MAX_PAYLOAD + 1))


class TaskLogic(unittest.TestCase):
    def test_task_ranges_cover_workload_without_gaps(self):
        previous_end = 0
        for i in range(config.NUM_TASKS):
            start, end = protocol.task_range(i, config.RANGE_SIZE)
            self.assertEqual(start, previous_end)
            self.assertEqual(end - start, config.RANGE_SIZE)
            previous_end = end

    def test_solve_finds_valid_nonce(self):
        import hashlib
        found, nonce = protocol.solve(0, 5000, 3)
        self.assertEqual(found, 1)
        self.assertTrue(hashlib.sha256(str(nonce).encode()).hexdigest().startswith("000"))
        self.assertTrue(0 <= nonce < 5000)

    def test_solve_returns_first_match(self):
        import hashlib
        _, nonce = protocol.solve(0, 5000, 2)
        for n in range(nonce):
            self.assertFalse(hashlib.sha256(str(n).encode()).hexdigest().startswith("00"))

    def test_solve_is_deterministic(self):
        self.assertEqual(protocol.solve(5000, 10000, 3), protocol.solve(5000, 10000, 3))

    def test_solve_not_found(self):
        self.assertEqual(protocol.solve(0, 10, 8), (0, 0))
        self.assertEqual(protocol.solve(10, 10, 1), (0, 0))


if __name__ == "__main__":
    unittest.main()
