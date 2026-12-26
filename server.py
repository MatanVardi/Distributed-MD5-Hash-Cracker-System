import socket
import sys
import threading
import time

import protocol as p
from common.config import load_config
from common.log import describe, log
from job_manager import JobManager

DEFAULT_CONFIG = "server_config.json"
REAPER_SECONDS = 1
RETRY_AFTER_MS = 1000
SERVER_NAME = "md5_server"


def local_ips():
    try:
        addresses = socket.gethostbyname_ex(socket.gethostname())[2]
    except OSError:
        addresses = []
    return [ip for ip in addresses if not ip.startswith("127.")] or ["127.0.0.1"]


class Server:
    def __init__(self, config):
        self.name = SERVER_NAME
        self.algorithm = "md5"
        self.target_hash = config["target_hash"]
        self.lease_seconds = config["lease_seconds"]
        self.host = config["host"]
        self.port = config["port"]

        self.jobs = JobManager(
            config["target_hash"], config["search_start"], config["search_end"],
            config["chunk_size"], config["lease_seconds"],
        )

        self.connections = {}
        self.connections_lock = threading.Lock()
        self.next_conn_id = 1

    def send(self, conn, name, msg_type, **fields):
        msg = p.make_message(msg_type, **fields)
        log(f"{name} -> {describe(msg)}")
        conn.send_message(msg)

    def handle_hello(self, conn, name, message):
        log(f"{name} Client '{message['client_name']}' will use {message['processes']} processes")
        self.send(conn, name, p.WELCOME, server_name=self.name, algorithm=self.algorithm,
                  target_hash=self.target_hash)

    def handle_request_work(self, conn, name, conn_id):
        kind, info = self.jobs.assign(conn_id)
        if kind == "STOP":
            self.send(conn, name, p.STOP, number=info)
        elif kind == "NO_MORE_WORK":
            self.send(conn, name, p.NO_MORE_WORK)
        elif kind == "WAIT":
            self.send(conn, name, p.WAIT, retry_after_ms=RETRY_AFTER_MS)
        else:
            self.send(conn, name, p.WORK, job_id=p.format_job_id(info["job_id"]), start=info["start"],
                      end=info["end"], target_hash=self.target_hash, lease_seconds=self.lease_seconds)

    def handle_progress(self, conn, name, conn_id, message):
        if not self.jobs.progress(p.parse_job_id(message["job_id"]), conn_id):
            self.send(conn, name, p.ERROR, code=p.UNKNOWN_JOB, message="No such job")

    def handle_done(self, conn, name, conn_id, message):
        if not self.jobs.done(p.parse_job_id(message["job_id"]), conn_id):
            self.send(conn, name, p.ERROR, code=p.UNKNOWN_JOB, message="No such job")

    def handle_found(self, conn, name, conn_id, message):
        number = message["number"]
        result = self.jobs.found(p.parse_job_id(message["job_id"]), conn_id, number)

        if result == "OK":
            log(f"{name} found {number}, sending STOP to everyone")
            self.broadcast_stop(number)
        elif result == "UNKNOWN_JOB":
            self.send(conn, name, p.ERROR, code=p.UNKNOWN_JOB, message="No such job")
        else:
            self.send(conn, name, p.ERROR, code=p.INVALID_RESULT, message=f"{number} is not the answer")

    def broadcast_stop(self, number):
        with self.connections_lock:
            targets = list(self.connections.items())
        for conn_id, target in targets:
            try:
                self.send(target, f"[{conn_id}]", p.STOP, number=number)
            except OSError:
                pass

    def handle_client(self, conn, conn_id):
        name = f"[{conn_id}]"
        try:
            self.serve_client(conn, name, conn_id)
        finally:
            with self.connections_lock:
                self.connections.pop(conn_id, None)
            for job_id in self.jobs.release(conn_id):
                log(f"{name} released {p.format_job_id(job_id)}")
            conn.close()

    def serve_client(self, conn, name, conn_id):
        said_hello = False

        while True:
            try:
                message = conn.receive()
            except p.ProtocolError as error:
                self.send(conn, name, p.ERROR, code=error.code, message=error.message)
                if not said_hello or error.message == "message too long":
                    return
                continue

            if message is None:
                log(f"{name} Client disconnected.")
                return
            log(f"{name} <- {describe(message)}")

            try:
                if message["type"] == p.HELLO:
                    if not 1 <= len(message["client_name"]) <= 40:
                        raise p.ProtocolError(p.INVALID_MESSAGE, "client_name must be 1-40 chars")
                    self.handle_hello(conn, name, message)
                    said_hello = True

                elif not said_hello:
                    self.send(conn, name, p.ERROR, code=p.INVALID_MESSAGE, message="HELLO must be the first message")
                    return

                elif message["type"] == p.REQUEST_WORK:
                    self.handle_request_work(conn, name, conn_id)

                elif message["type"] == p.PROGRESS:
                    self.handle_progress(conn, name, conn_id, message)

                elif message["type"] == p.DONE:
                    self.handle_done(conn, name, conn_id, message)

                elif message["type"] == p.FOUND:
                    self.handle_found(conn, name, conn_id, message)

                else:
                    raise p.ProtocolError(p.INVALID_MESSAGE, f"unexpected type: {message['type']}")
            except p.ProtocolError as error:
                self.send(conn, name, p.ERROR, code=error.code, message=error.message)

    def reaper(self):
        while True:
            time.sleep(REAPER_SECONDS)
            for job_id, owner in self.jobs.release_expired():
                log(f"[{owner}] expired {p.format_job_id(job_id)}")

    def run(self):
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((self.host, self.port))
        server_socket.listen()
        log(f"Server is listening on {self.host}:{self.port}")
        for ip in local_ips():
            log(f"Clients can connect to: {ip} {self.port}")
        threading.Thread(target=self.reaper, daemon=True).start()

        while True:
            (client_socket, client_address) = server_socket.accept()
            with self.connections_lock:
                conn_id = self.next_conn_id
                self.next_conn_id += 1
                conn = p.Connection(client_socket)
                self.connections[conn_id] = conn
            log(f"\n[{conn_id}] Client connected from {client_address}")
            threading.Thread(target=self.handle_client, args=(conn, conn_id), daemon=True).start()


if __name__ == "__main__":
    Server(load_config(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_CONFIG)).run()
