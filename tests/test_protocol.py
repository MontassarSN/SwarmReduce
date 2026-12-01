import socket
import struct
import unittest

from common.protocol import (ConnectionClosed, ProtocolError, check_permission, recv_msg, send_msg,
                             validate_request)


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.a, self.b = socket.socketpair()

    def tearDown(self):
        self.a.close()
        self.b.close()

    def test_roundtrip(self):
        send_msg(self.a, {"type": "ack", "value": [1, 2, 3], "text": "é"})
        self.assertEqual(recv_msg(self.b), {"type": "ack", "value": [1, 2, 3], "text": "é"})

    def test_large_frame_is_reassembled(self):
        payload = {"type": "ack", "blob": "x" * 3_000_000}
        send_msg(self.a, {"type": "ack", "blob": "x" * 10})          # small first
        recv_msg(self.b)
        import threading
        t = threading.Thread(target=send_msg, args=(self.a, payload))
        t.start()
        self.assertEqual(len(recv_msg(self.b)["blob"]), 3_000_000)
        t.join()

    def test_oversized_frame_rejected_before_reading_body(self):
        self.a.sendall(struct.pack(">I", 999_999_999))
        with self.assertRaises(ProtocolError):
            recv_msg(self.b)

    def test_zero_length_and_garbage_rejected(self):
        self.a.sendall(struct.pack(">I", 0))
        with self.assertRaises(ProtocolError):
            recv_msg(self.b)
        self.a.sendall(struct.pack(">I", 5) + b"nope!")
        with self.assertRaises(ProtocolError):
            recv_msg(self.b)

    def test_json_without_type_rejected(self):
        body = b'{"a": 1}'
        self.a.sendall(struct.pack(">I", len(body)) + body)
        with self.assertRaises(ProtocolError):
            recv_msg(self.b)

    def test_closed_connection(self):
        self.a.close()
        with self.assertRaises(ConnectionClosed):
            recv_msg(self.b)

    def test_validation(self):
        validate_request({"type": "get_task"})
        validate_request({"type": "submit_job", "job": "wordcount", "file": "f.jsonl", "params": {}})
        with self.assertRaises(ProtocolError):
            validate_request({"type": "submit_job", "job": 1, "file": "f", "params": {}})
        with self.assertRaises(ProtocolError):
            validate_request({"type": "format_disk"})

    def test_permissions(self):
        check_permission("worker", "get_task")
        with self.assertRaises(ProtocolError):
            check_permission("worker", "submit_job")
        with self.assertRaises(ProtocolError):
            check_permission("client", "stats")


if __name__ == "__main__":
    unittest.main()
