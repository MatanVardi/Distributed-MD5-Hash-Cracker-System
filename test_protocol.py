"""test_protocol.py - every group's protocol.py must pass this file before the mixing day.

Run:  python test_protocol.py                 (tests protocol.py in this folder)
 or:  python test_protocol.py my_protocol.py  (tests another file)
No extra packages needed. Do not change this file.
"""
import importlib.util
import os
import socket
import sys
import threading
import time
import unittest

_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "protocol.py")
if len(sys.argv) > 1 and sys.argv[1].endswith(".py"):
    _path = sys.argv.pop(1)
_path = os.path.abspath(_path)
_spec = importlib.util.spec_from_file_location("protocol", _path)
p = importlib.util.module_from_spec(_spec)
sys.modules["protocol"] = p
_spec.loader.exec_module(p)
print("testing:", _path)


class TestConstants(unittest.TestCase):
    def test_version_and_defaults(self):
        self.assertEqual(p.PROTOCOL_VERSION, 2)
        self.assertEqual(p.DEFAULT_PORT, 50505)
        self.assertEqual(p.MAX_MESSAGE_SIZE, 4096)

    def test_type_and_error_names(self):
        for name in ["HELLO", "WELCOME", "REGISTER", "REGISTERED", "LOGIN", "LOGIN_OK",
                     "REQUEST_WORK", "WORK", "PROGRESS", "DONE", "FOUND", "WAIT", "STOP",
                     "NO_MORE_WORK", "ERROR",
                     "UNSUPPORTED_VERSION", "INVALID_JSON", "INVALID_MESSAGE", "UNKNOWN_JOB",
                     "INVALID_RESULT", "USERNAME_TAKEN", "INVALID_USERNAME", "WEAK_PASSWORD",
                     "BAD_LOGIN", "BLOCKED", "NOT_LOGGED_IN"]:
            self.assertEqual(getattr(p, name), name)


class TestMakeAndEncode(unittest.TestCase):
    def test_make_message(self):
        m = p.make_message(p.DONE, job_id="job-000017", checked=100000)
        self.assertEqual(m, {"version": 2, "type": "DONE", "job_id": "job-000017", "checked": 100000})

    def test_encode_is_one_line(self):
        data = p.encode_message(p.make_message(p.REQUEST_WORK))
        self.assertIsInstance(data, bytes)
        self.assertTrue(data.endswith(b"\n"))
        self.assertEqual(data.count(b"\n"), 1)

    def test_round_trip(self):
        m = p.make_message(p.WORK, job_id="job-000001", start=1000000000, end=1000099999,
                           target_hash="6797b015231191ea9da108912165cdf0", lease_seconds=120)
        self.assertEqual(p.decode_message(p.encode_message(m)), m)

    def test_numbers_stay_numbers(self):
        data = p.encode_message(p.make_message(p.STOP, number=1010101010))
        self.assertIn(b'"number":1010101010', data)

    def test_missing_field(self):
        with self.assertRaises(p.ProtocolError) as e:
            p.make_message(p.DONE, job_id="job-000017")
        self.assertEqual(e.exception.code, p.INVALID_MESSAGE)

    def test_wrong_type(self):
        with self.assertRaises(p.ProtocolError) as e:
            p.make_message(p.STOP, number="1010101010")
        self.assertEqual(e.exception.code, p.INVALID_MESSAGE)
        with self.assertRaises(p.ProtocolError):
            p.make_message(p.HELLO, client_name="g1", processes=True)

    def test_too_long(self):
        with self.assertRaises(p.ProtocolError) as e:
            p.encode_message(p.make_message(p.ERROR, code=p.INVALID_MESSAGE, message="x" * 5000))
        self.assertEqual(e.exception.code, p.INVALID_MESSAGE)


class TestDecode(unittest.TestCase):
    def test_bad_json(self):
        with self.assertRaises(p.ProtocolError) as e:
            p.decode_message(b"{not json")
        self.assertEqual(e.exception.code, p.INVALID_JSON)

    def test_old_version(self):
        with self.assertRaises(p.ProtocolError) as e:
            p.decode_message(b'{"version":1,"type":"REQUEST_WORK"}')
        self.assertEqual(e.exception.code, p.UNSUPPORTED_VERSION)

    def test_unknown_type(self):
        with self.assertRaises(p.ProtocolError) as e:
            p.decode_message(b'{"version":2,"type":"PIZZA"}')
        self.assertEqual(e.exception.code, p.INVALID_MESSAGE)

    def test_extra_fields_allowed(self):
        m = p.decode_message(b'{"version":2,"type":"REQUEST_WORK","color":"blue"}\n')
        self.assertEqual(m["type"], p.REQUEST_WORK)


class TestJobId(unittest.TestCase):
    def test_format_and_parse(self):
        self.assertEqual(p.format_job_id(17), "job-000017")
        self.assertEqual(p.parse_job_id("job-000017"), 17)
        with self.assertRaises(p.ProtocolError) as e:
            p.parse_job_id("17")
        self.assertEqual(e.exception.code, p.UNKNOWN_JOB)


class TestConnection(unittest.TestCase):
    def setUp(self):
        self.a, self.b = socket.socketpair()
        self.ca, self.cb = p.Connection(self.a), p.Connection(self.b)

    def tearDown(self):
        self.ca.close()
        self.cb.close()

    def test_send_receive(self):
        self.ca.send(p.HELLO, client_name="group_3_client", processes=8)
        m = self.cb.receive()
        self.assertEqual(m["type"], p.HELLO)
        self.assertEqual(m["processes"], 8)

    def test_two_messages_in_one_recv(self):
        self.a.sendall(b'{"version":2,"type":"REQUEST_WORK"}\n{"version":2,"type":"NO_MORE_WORK"}\n')
        self.assertEqual(self.cb.receive()["type"], p.REQUEST_WORK)
        self.assertEqual(self.cb.receive()["type"], p.NO_MORE_WORK)

    def test_message_split_over_many_recvs(self):
        data = p.encode_message(p.make_message(p.LOGIN, username="dana_7", password="secret1"))

        def slow_send():
            for i in range(len(data)):
                self.a.send(data[i:i + 1])
        t = threading.Thread(target=slow_send)
        t.start()
        m = self.cb.receive()
        t.join()
        self.assertEqual(m["username"], "dana_7")

    def test_bad_message_raises(self):
        self.a.sendall(b'{"version":2,"type":"DONE"}\n')
        with self.assertRaises(p.ProtocolError) as e:
            self.cb.receive()
        self.assertEqual(e.exception.code, p.INVALID_MESSAGE)

    def test_two_threads_send_at_once(self):
        class SlowSocket:                    # like a real socket under load: writes in small pieces
            def __init__(self):
                self.out = bytearray()
                self.guard = threading.Lock()

            def sendall(self, data):
                for i in range(0, len(data), 50):
                    with self.guard:
                        self.out += data[i:i + 50]
                    time.sleep(0)            # let the other thread run in the middle

        sock = SlowSocket()
        conn = p.Connection(sock)
        n = 40

        def sender(tag):
            for _ in range(n):
                conn.send(p.ERROR, code=tag, message="x" * 500)
        threads = [threading.Thread(target=sender, args=(tag,)) for tag in ("A", "B")]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        lines = bytes(sock.out).split(b"\n")[:-1]
        self.assertEqual(len(lines), 2 * n)
        codes = sorted(p.decode_message(line)["code"] for line in lines)   # raises if mixed
        self.assertEqual(codes, ["A"] * n + ["B"] * n)

    def test_peer_closed_returns_none(self):
        self.a.close()
        self.assertIsNone(self.cb.receive())


if __name__ == "__main__":
    unittest.main(verbosity=2)
