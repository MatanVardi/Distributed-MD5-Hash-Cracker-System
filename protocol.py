"""protocol.py - the class protocol for the distributed MD5 search, version 2.

SKELETON. Fill in every function marked TODO. Do not rename anything and do not
change the constants or REQUIRED_FIELDS - they are the class specification.
Check your work with:  python test_protocol.py   (must end with OK)

Rules for the rest of the code (server.py, client.py):
  * Never call sock.send / sock.recv / json.dumps / json.loads outside this file.
  * Only use: Connection, make_message, the type constants, the error constants,
    ProtocolError, format_job_id / parse_job_id.
  * When the protocol changes (version 3, encryption ...) only this file changes.
"""
import json
import socket
import threading

PROTOCOL_VERSION = 2
DEFAULT_PORT = 50505
MAX_MESSAGE_SIZE = 4096          # bytes, including the "\n"
ENCODING = "utf-8"

# ---- message types -------------------------------------------------------
HELLO = "HELLO"
WELCOME = "WELCOME"
REGISTER = "REGISTER"
REGISTERED = "REGISTERED"
LOGIN = "LOGIN"
LOGIN_OK = "LOGIN_OK"
REQUEST_WORK = "REQUEST_WORK"
WORK = "WORK"
PROGRESS = "PROGRESS"
DONE = "DONE"
FOUND = "FOUND"
WAIT = "WAIT"
STOP = "STOP"
NO_MORE_WORK = "NO_MORE_WORK"
ERROR = "ERROR"

# ---- error codes ---------------------------------------------------------
UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
INVALID_JSON = "INVALID_JSON"
INVALID_MESSAGE = "INVALID_MESSAGE"
UNKNOWN_JOB = "UNKNOWN_JOB"
INVALID_RESULT = "INVALID_RESULT"
USERNAME_TAKEN = "USERNAME_TAKEN"
INVALID_USERNAME = "INVALID_USERNAME"
WEAK_PASSWORD = "WEAK_PASSWORD"
BAD_LOGIN = "BAD_LOGIN"
BLOCKED = "BLOCKED"
NOT_LOGGED_IN = "NOT_LOGGED_IN"

# required fields of every message type (besides "version" and "type")
REQUIRED_FIELDS = {
    HELLO:        {"client_name": str, "processes": int},
    WELCOME:      {"server_name": str, "algorithm": str, "target_hash": str},
    REGISTER:     {"username": str, "password": str},
    REGISTERED:   {"username": str},
    LOGIN:        {"username": str, "password": str},
    LOGIN_OK:     {"username": str},
    REQUEST_WORK: {},
    WORK:         {"job_id": str, "start": int, "end": int,
                   "target_hash": str, "lease_seconds": int},
    PROGRESS:     {"job_id": str, "checked_until": int},
    DONE:         {"job_id": str, "checked": int},
    FOUND:        {"job_id": str, "number": int, "calculated_hash": str},
    WAIT:         {"retry_after_ms": int},
    STOP:         {"number": int},
    NO_MORE_WORK: {},
    ERROR:        {"code": str, "message": str},
}


class ProtocolError(Exception):
    """A message that breaks the protocol. .code is one of the error codes."""

    def __init__(self, code, message=""):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


def validate_message(msg):
    """Raise ProtocolError if msg is not a valid message. Return None if it is valid.

    Checks, in this order:
      1. msg is a dict                                  else INVALID_MESSAGE
      2. msg["version"] == PROTOCOL_VERSION             else UNSUPPORTED_VERSION
      3. msg["type"] is a key of REQUIRED_FIELDS        else INVALID_MESSAGE
      4. every required field exists and has the right type
         (an int field must not accept True/False)      else INVALID_MESSAGE
    Extra fields that are not in REQUIRED_FIELDS are allowed.
    """
    if type(msg) is not dict:
        raise ProtocolError(INVALID_MESSAGE, "message must be a JSON object")
    if msg.get("version") != PROTOCOL_VERSION:
        raise ProtocolError(UNSUPPORTED_VERSION, f"only version {PROTOCOL_VERSION} is supported")
    msg_type = msg.get("type")
    if type(msg_type) is not str or msg_type not in REQUIRED_FIELDS:
        raise ProtocolError(INVALID_MESSAGE, f"unknown type: {msg_type}")
    for field, field_type in REQUIRED_FIELDS[msg_type].items():
        if field not in msg:
            raise ProtocolError(INVALID_MESSAGE, f"missing field: {field}")
        if type(msg[field]) is not field_type:
            raise ProtocolError(INVALID_MESSAGE, f"wrong type for field: {field}")


def make_message(msg_type, **fields):
    """Return a valid message dict.
    make_message(DONE, job_id="job-000017", checked=100000)
      -> {"version": 2, "type": "DONE", "job_id": "job-000017", "checked": 100000}
    Raises ProtocolError (via validate_message) if a field is missing or wrong.
    """
    msg = {"version": PROTOCOL_VERSION, "type": msg_type}
    msg.update(fields)
    validate_message(msg)
    return msg


def encode_message(msg):
    """dict -> bytes: validate, json.dumps with no newlines inside, add "\n", encode UTF-8.
    Raise ProtocolError(INVALID_MESSAGE) if the result is longer than MAX_MESSAGE_SIZE.
    """
    validate_message(msg)
    data = (json.dumps(msg, separators=(",", ":"), ensure_ascii=False) + "\n").encode(ENCODING)
    if len(data) > MAX_MESSAGE_SIZE:
        raise ProtocolError(INVALID_MESSAGE, "message too long")
    return data


def decode_message(line):
    """bytes (one line, with or without the trailing "\n") -> validated dict.
    Bad UTF-8 or bad JSON -> ProtocolError(INVALID_JSON).
    """
    try:
        msg = json.loads(line.decode(ENCODING))
    except (UnicodeDecodeError, ValueError):
        raise ProtocolError(INVALID_JSON, "not valid JSON")
    validate_message(msg)
    return msg


def format_job_id(number):
    """17 -> "job-000017"  (six digits, zero padded)"""
    return f"job-{number:06d}"


def parse_job_id(job_id):
    """"job-000017" -> 17.  Anything else -> ProtocolError(UNKNOWN_JOB)."""
    if type(job_id) is str and job_id.startswith("job-") and len(job_id) >= 10 and job_id[4:].isdigit():
        return int(job_id[4:])
    raise ProtocolError(UNKNOWN_JOB, f"bad job_id: {job_id}")


class Connection:
    """One TCP connection that speaks the protocol. Server and client use only this.

    conn = Connection(sock)
    conn.send(HELLO, client_name="group_3", processes=8)
    msg = conn.receive()          # dict, or None when the other side closed
    conn.close()
    """

    def __init__(self, sock):
        self.sock = sock
        self._buffer = b""
        self._send_lock = threading.Lock()   # two threads may send on the same connection        # bytes received but not yet returned as a message

    @property
    def peer(self):
        """(ip, port) of the other side."""
        return self.sock.getpeername()[:2]

    def send(self, msg_type, **fields):
        """Build the message with make_message and send it (all of it - use sendall)."""
        self.send_message(make_message(msg_type, **fields))

    def send_message(self, msg):
        """Send a message that is already a dict.
        Two threads may send on the same connection at the same time (e.g. the client's
        handler thread and a thread that broadcasts STOP to everyone). Hold
        self._send_lock around sendall so the bytes of two messages never mix."""
        data = encode_message(msg)
        with self._send_lock:
            self.sock.sendall(data)

    def receive(self):
        """Block until ONE full message arrives and return it as a validated dict.

        * One recv() may return half a message, or several messages. Keep the extra
          bytes in self._buffer for the next call.
        * Return None if the other side closed the connection (recv returned b"").
        * Raise ProtocolError for a bad message, or INVALID_MESSAGE if more than
          MAX_MESSAGE_SIZE bytes arrive without a "\n".
        """
        while b"\n" not in self._buffer:
            if len(self._buffer) >= MAX_MESSAGE_SIZE:
                self._buffer = b""
                raise ProtocolError(INVALID_MESSAGE, "message too long")
            try:
                data = self.sock.recv(4096)
            except OSError:
                return None
            if not data:
                return None
            self._buffer += data
        line, _, self._buffer = self._buffer.partition(b"\n")
        if len(line) + 1 > MAX_MESSAGE_SIZE:
            raise ProtocolError(INVALID_MESSAGE, "message too long")
        return decode_message(line)

    def close(self):
        """Close the socket. Must not raise if it is already closed."""
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
