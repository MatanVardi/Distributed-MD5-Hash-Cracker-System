import json
import threading

DEFAULT_PORT = 50505
MAX_MESSAGE_SIZE = 4096
PROTOCOL_VERSION = 1

_print_lock = threading.Lock()


def log(text):
    with _print_lock:
        print(text, flush=True)

def hello(client_name, processes):
    return {
        "version": PROTOCOL_VERSION,
        "type": "HELLO",
        "client_name": client_name,
        "processes": processes,
    }


def welcome(server_name, hash_algorithm, target_hash):
    return {
        "version": PROTOCOL_VERSION,
        "type": "WELCOME",
        "server_name": server_name,
        "algorithm": hash_algorithm,
        "target_hash": target_hash,
    }


def request_work():
    return {"version": PROTOCOL_VERSION, "type": "REQUEST_WORK"}


def work(job_id, start, end, target_hash, lease_seconds):
    return {
        "version": PROTOCOL_VERSION,
        "type": "WORK",
        "job_id": job_id,
        "start": start,
        "end": end,
        "target_hash": target_hash,
        "lease_seconds": lease_seconds,
    }


def done(job_id, checked):
    return {
        "version": PROTOCOL_VERSION,
        "type": "DONE",
        "job_id": job_id,
        "checked": checked,
    }


def found(job_id, number, calculated_hash):
    return {
        "version": PROTOCOL_VERSION,
        "type": "FOUND",
        "job_id": job_id,
        "number": number,
        "calculated_hash": calculated_hash,
    }


def stop(number):
    return {"version": PROTOCOL_VERSION, "type": "STOP", "number": number}


def wait(retry_after_ms):
    return {"version": PROTOCOL_VERSION, "type": "WAIT", "retry_after_ms": retry_after_ms}


def progress(job_id, checked_until):
    return {
        "version": PROTOCOL_VERSION,
        "type": "PROGRESS",
        "job_id": job_id,
        "checked_until": checked_until,
    }


def no_more_work():
    return {"version": PROTOCOL_VERSION, "type": "NO_MORE_WORK"}


def error(code, message):
    return {
        "version": PROTOCOL_VERSION,
        "type": "ERROR",
        "code": code,
        "message": message,
    }


class Connection:
    def __init__(self, sock, name=""):
        self.sock = sock
        self.name = name
        self.buffer = b""
        self.send_lock = threading.Lock()

    def send(self, message):
        data = json.dumps(message, separators=(",", ":")) + "\n"
        with self.send_lock:
            log(f"{self.name} -> {data.strip()}")
            self.sock.sendall(data.encode("utf-8"))

    def receive_line(self):
        while b"\n" not in self.buffer:
            if len(self.buffer) >= MAX_MESSAGE_SIZE:
                line = self.buffer
                self.buffer = b""
                return line
            try:
                data = self.sock.recv(4096)
            except OSError:
                return None
            if not data:
                return None
            self.buffer += data

        line, _, self.buffer = self.buffer.partition(b"\n")
        log(f"{self.name} <- {line.decode('utf-8', errors='replace')}")
        return line

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass
