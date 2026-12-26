import json
import socket
import threading
import time

import message_protocol
from job_manager import JobManager

TARGET_HASH = "3fd5c2a0df1ce9dc01f0698adc57c72b"
SEARCH_START = 1000000000
SEARCH_END = 9999999999
CHUNK_SIZE = 100000
LEASE_SECONDS = 60
REAPER_SECONDS = 1
RETRY_AFTER_MS = 1000
PORT = message_protocol.DEFAULT_PORT
SERVER_NAME = "md5_server"

FIELDS = {
    "HELLO": {"client_name": str, "processes": int},
    "REQUEST_WORK": {},
    "PROGRESS": {"job_id": str, "checked_until": int},
    "DONE": {"job_id": str, "checked": int},
    "FOUND": {"job_id": str, "number": int, "calculated_hash": str},
}


def format_job_id(job_id):
    return f"job-{job_id:06d}"


def parse_job_id(text):
    if text.startswith("job-") and text[4:].isdigit():
        return int(text[4:])
    return None


class Server:
    def __init__(
        self,
        target_hash=TARGET_HASH,
        search_start=SEARCH_START,
        search_end=SEARCH_END,
        chunk_size=CHUNK_SIZE,
        lease_seconds=LEASE_SECONDS,
        port=PORT,
    ):
        self.name = SERVER_NAME
        self.algorithm = "md5"
        self.target_hash = target_hash
        self.lease_seconds = lease_seconds
        self.port = port

        self.jobs = JobManager(target_hash, search_start, search_end, chunk_size, lease_seconds)

        self.connections = {}
        self.connections_lock = threading.Lock()
        self.next_conn_id = 1

    def check_message(self, line):
        if len(line) + 1 > message_protocol.MAX_MESSAGE_SIZE:
            return None, message_protocol.error("INVALID_MESSAGE", "message too long")

        try:
            message = json.loads(line)
        except ValueError:
            return None, message_protocol.error("INVALID_JSON", "could not parse JSON")

        if type(message) is not dict:
            return None, message_protocol.error("INVALID_MESSAGE", "message must be a JSON object")
        if "version" not in message:
            return None, message_protocol.error("INVALID_MESSAGE", "missing field: version")
        if message["version"] != message_protocol.PROTOCOL_VERSION:
            return None, message_protocol.error("UNSUPPORTED_VERSION", "only version 1 is supported")
        if message.get("type") not in FIELDS:
            return None, message_protocol.error("INVALID_MESSAGE", f"unknown type: {message.get('type')}")

        for field, field_type in FIELDS[message["type"]].items():
            if field not in message:
                return None, message_protocol.error("INVALID_MESSAGE", f"missing field: {field}")
            if type(message[field]) is not field_type:
                return None, message_protocol.error("INVALID_MESSAGE", f"wrong type for field: {field}")

        if message["type"] == "HELLO" and not 1 <= len(message["client_name"]) <= 40:
            return None, message_protocol.error("INVALID_MESSAGE", "client_name must be 1-40 chars")

        return message, None

    def handle_hello(self, conn, message):
        message_protocol.log(f"{conn.name} Client '{message['client_name']}' will use {message['processes']} processes")
        conn.send(message_protocol.welcome(self.name, self.algorithm, self.target_hash))

    def handle_request_work(self, conn, conn_id):
        kind, info = self.jobs.assign(conn_id)
        if kind == "STOP":
            reply = message_protocol.stop(info)
        elif kind == "NO_MORE_WORK":
            reply = message_protocol.no_more_work()
        elif kind == "WAIT":
            reply = message_protocol.wait(RETRY_AFTER_MS)
        else:
            reply = message_protocol.work(
                format_job_id(info["job_id"]), info["start"], info["end"],
                self.target_hash, self.lease_seconds,
            )
        conn.send(reply)

    def handle_progress(self, conn, conn_id, message):
        job_id = parse_job_id(message["job_id"])
        if job_id is None or not self.jobs.progress(job_id, conn_id):
            conn.send(message_protocol.error("UNKNOWN_JOB", "No such job"))

    def handle_done(self, conn, conn_id, message):
        job_id = parse_job_id(message["job_id"])
        if job_id is None or not self.jobs.done(job_id, conn_id):
            conn.send(message_protocol.error("UNKNOWN_JOB", "No such job"))

    def handle_found(self, conn, conn_id, message):
        job_id = parse_job_id(message["job_id"])
        number = message["number"]
        result = "UNKNOWN_JOB" if job_id is None else self.jobs.found(job_id, conn_id, number)

        if result == "OK":
            message_protocol.log(f"{conn.name} found {number}, sending STOP to everyone")
            self.broadcast_stop(number)
        elif result == "UNKNOWN_JOB":
            conn.send(message_protocol.error("UNKNOWN_JOB", "No such job"))
        else:
            conn.send(message_protocol.error("INVALID_RESULT", f"{number} is not the answer"))

    def broadcast_stop(self, number):
        with self.connections_lock:
            targets = list(self.connections.values())
        for target in targets:
            try:
                target.send(message_protocol.stop(number))
            except OSError:
                pass

    def handle_client(self, conn, conn_id):
        try:
            self.serve_client(conn, conn_id)
        finally:
            with self.connections_lock:
                self.connections.pop(conn_id, None)
            for job_id in self.jobs.release(conn_id):
                message_protocol.log(f"{conn.name} released {format_job_id(job_id)}")
            conn.close()

    def serve_client(self, conn, conn_id):
        said_hello = False

        while True:
            line = conn.receive_line()
            if line is None:
                message_protocol.log(f"{conn.name} Client disconnected.")
                break

            message, error = self.check_message(line)

            if error is not None:
                conn.send(error)
                if not said_hello or len(line) >= message_protocol.MAX_MESSAGE_SIZE:
                    break

            elif message["type"] == "HELLO":
                self.handle_hello(conn, message)
                said_hello = True

            elif not said_hello:
                conn.send(message_protocol.error("INVALID_MESSAGE", "HELLO must be the first message"))
                break

            elif message["type"] == "REQUEST_WORK":
                self.handle_request_work(conn, conn_id)

            elif message["type"] == "PROGRESS":
                self.handle_progress(conn, conn_id, message)

            elif message["type"] == "DONE":
                self.handle_done(conn, conn_id, message)

            else:
                self.handle_found(conn, conn_id, message)

    def reaper(self):
        while True:
            time.sleep(REAPER_SECONDS)
            for job_id, owner in self.jobs.release_expired():
                message_protocol.log(f"[{owner}] expired {format_job_id(job_id)}")

    def run(self):
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind(("0.0.0.0", self.port))
        server_socket.listen()
        message_protocol.log("Server is listening")
        threading.Thread(target=self.reaper, daemon=True).start()

        while True:
            (client_socket, client_address) = server_socket.accept()
            with self.connections_lock:
                conn_id = self.next_conn_id
                self.next_conn_id += 1
                conn = message_protocol.Connection(client_socket, f"[{conn_id}]")
                self.connections[conn_id] = conn
            message_protocol.log(f"\n{conn.name} Client connected from {client_address}")
            threading.Thread(target=self.handle_client, args=(conn, conn_id), daemon=True).start()


if __name__ == "__main__":
    Server().run()
