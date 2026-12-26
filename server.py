import socket
import sys
import threading
import time

from sqlalchemy import select, update

import protocol as p
from common.config import load_config
from common.db import Database
from common.log import describe, log
from job_manager import ChunkSizeError, JobManager
from models import Command
from user_manager import UserManager

DEFAULT_CONFIG = "server_config.json"
REAPER_SECONDS = 1
COMMAND_SECONDS = 1
RETRY_AFTER_MS = 1000
SERVER_NAME = "md5_server"
NEEDS_LOGIN = (p.REQUEST_WORK, p.PROGRESS, p.DONE, p.FOUND)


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

        self.db = Database(config["db_path"])
        self.db.init_db()
        self.users = UserManager(self.db)
        self.jobs = JobManager(
            self.db, config["target_hash"], config["search_start"], config["search_end"],
            config["chunk_size"], config["lease_seconds"],
        )
        closed = self.users.close_open_sessions()
        log(f"Created {self.jobs.created} jobs, returned {self.jobs.recovered} ASSIGNED jobs to WAITING, "
            f"closed {closed} open sessions")
        log(f"Jobs: {self.jobs.counts()}")

        self.connections = {}
        self.connections_lock = threading.Lock()
        self.next_conn_id = 1

    def send(self, conn, name, msg_type, **fields):
        msg = p.make_message(msg_type, **fields)
        log(f"{name} -> {describe(msg)}")
        conn.send_message(msg)

    def handle_hello(self, conn, name, state, message):
        if not 1 <= len(message["client_name"]) <= 40:
            raise p.ProtocolError(p.INVALID_MESSAGE, "client_name must be 1-40 chars")
        log(f"{name} Client '{message['client_name']}' will use {message['processes']} processes")
        state["hello"] = message
        self.send(conn, name, p.WELCOME, server_name=self.name, algorithm=self.algorithm,
                  target_hash=self.target_hash)

    def handle_register(self, conn, name, message):
        result = self.users.register(message["username"], message["password"])
        if result == "OK":
            log(f"{name} registered a new user")
            self.send(conn, name, p.REGISTERED, username=message["username"])
        else:
            self.send(conn, name, p.ERROR, code=result, message="registration failed")

    def handle_login(self, conn, name, state, message):
        if state["session_id"] is not None:
            raise p.ProtocolError(p.INVALID_MESSAGE, "already logged in")
        ip, port = conn.peer
        hello = state["hello"]
        result, session_id = self.users.login(
            message["username"], message["password"], ip, port, hello["client_name"], hello["processes"],
        )
        if result == p.BAD_LOGIN:
            self.send(conn, name, p.ERROR, code=p.BAD_LOGIN, message="wrong username or password")
            return
        if result == p.BLOCKED:
            self.send(conn, name, p.ERROR, code=p.BLOCKED, message="this user is blocked")
            return
        state["session_id"] = session_id
        with self.connections_lock:
            self.connections[session_id] = conn
        log(f"{name} logged in, session {session_id}")
        self.send(conn, name, p.LOGIN_OK, username=message["username"])

    def handle_request_work(self, conn, name, session_id):
        kind, info = self.jobs.assign(session_id)
        if kind == "BLOCKED":
            self.send(conn, name, p.ERROR, code=p.BLOCKED, message="this user is blocked")
            return False
        if kind == "STOP":
            self.send(conn, name, p.STOP, number=info)
        elif kind == "NO_MORE_WORK":
            self.send(conn, name, p.NO_MORE_WORK)
        elif kind == "WAIT":
            self.send(conn, name, p.WAIT, retry_after_ms=RETRY_AFTER_MS)
        else:
            self.send(conn, name, p.WORK, job_id=p.format_job_id(info["job_id"]), start=info["start"],
                      end=info["end"], target_hash=self.target_hash, lease_seconds=self.lease_seconds)
        return True

    def handle_progress(self, conn, name, session_id, message):
        if not self.jobs.progress(p.parse_job_id(message["job_id"]), session_id):
            self.send(conn, name, p.ERROR, code=p.UNKNOWN_JOB, message="No such job")

    def handle_done(self, conn, name, session_id, message):
        if not self.jobs.done(p.parse_job_id(message["job_id"]), session_id):
            self.send(conn, name, p.ERROR, code=p.UNKNOWN_JOB, message="No such job")

    def handle_found(self, conn, name, session_id, message):
        number = message["number"]
        result = self.jobs.found(p.parse_job_id(message["job_id"]), session_id, number)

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
        for session_id, target in targets:
            try:
                self.send(target, f"[session {session_id}]", p.STOP, number=number)
            except OSError:
                pass

    def handle_client(self, conn, conn_id):
        name = f"[{conn_id}]"
        state = {"hello": None, "session_id": None}
        try:
            self.serve_client(conn, name, state)
        finally:
            session_id = state["session_id"]
            if session_id is not None:
                with self.connections_lock:
                    self.connections.pop(session_id, None)
                for job_id in self.jobs.release(session_id):
                    log(f"{name} released {p.format_job_id(job_id)}")
                self.users.close_session(session_id)
            conn.close()

    def serve_client(self, conn, name, state):
        while True:
            try:
                message = conn.receive()
            except p.ProtocolError as error:
                self.send(conn, name, p.ERROR, code=error.code, message=error.message)
                if state["hello"] is None or error.message == "message too long":
                    return
                continue

            if message is None:
                log(f"{name} Client disconnected.")
                return
            log(f"{name} <- {describe(message)}")
            msg_type = message["type"]

            try:
                if msg_type == p.HELLO:
                    self.handle_hello(conn, name, state, message)

                elif state["hello"] is None:
                    self.send(conn, name, p.ERROR, code=p.INVALID_MESSAGE, message="HELLO must be the first message")
                    return

                elif msg_type == p.REGISTER:
                    self.handle_register(conn, name, message)

                elif msg_type == p.LOGIN:
                    self.handle_login(conn, name, state, message)

                elif msg_type in NEEDS_LOGIN and state["session_id"] is None:
                    self.send(conn, name, p.ERROR, code=p.NOT_LOGGED_IN, message="login first")

                elif msg_type == p.REQUEST_WORK:
                    if not self.handle_request_work(conn, name, state["session_id"]):
                        return

                elif msg_type == p.PROGRESS:
                    self.handle_progress(conn, name, state["session_id"], message)

                elif msg_type == p.DONE:
                    self.handle_done(conn, name, state["session_id"], message)

                elif msg_type == p.FOUND:
                    self.handle_found(conn, name, state["session_id"], message)

                else:
                    raise p.ProtocolError(p.INVALID_MESSAGE, f"unexpected type: {msg_type}")
            except p.ProtocolError as error:
                self.send(conn, name, p.ERROR, code=error.code, message=error.message)

    def reaper(self):
        while True:
            time.sleep(REAPER_SECONDS)
            for job_id, owner in self.jobs.release_expired():
                log(f"[session {owner}] expired {p.format_job_id(job_id)}")

    def block_user(self, user_id):
        result = self.users.set_blocked(user_id, True)
        if result != "OK":
            return "FAILED", result
        released = 0
        sessions = self.users.active_sessions(user_id)
        for session_id in sessions:
            released += len(self.jobs.release(session_id))
            with self.connections_lock:
                conn = self.connections.get(session_id)
            if conn is not None:
                try:
                    self.send(conn, f"[session {session_id}]", p.ERROR, code=p.BLOCKED, message="blocked by the admin")
                except OSError:
                    pass
                conn.close()
        return "DONE", f"closed {len(sessions)} session(s), released {released} job(s)"

    def execute_command(self, command, argument):
        if command == "BLOCK_USER":
            return self.block_user(argument)
        if command == "UNBLOCK_USER":
            result = self.users.set_blocked(argument, False)
            return ("DONE", f"user {argument} unblocked") if result == "OK" else ("FAILED", result)
        if command == "SET_CHUNK_SIZE":
            try:
                return "DONE", self.jobs.set_chunk_size(argument)
            except ChunkSizeError as error:
                return "FAILED", str(error)
        return "FAILED", f"unknown command {command}"

    def command_loop(self):
        while True:
            time.sleep(COMMAND_SECONDS)
            with self.db.session() as s:
                pending = s.execute(
                    select(Command.command_id, Command.command, Command.argument)
                    .where(Command.status == "PENDING").order_by(Command.command_id)
                ).all()
            for command_id, command, argument in pending:
                try:
                    status, result = self.execute_command(command, argument)
                except Exception as error:
                    status, result = "FAILED", f"error: {error}"
                log(f"command {command_id} {command} {argument}: {status} {result}")
                with self.db.session() as s, s.begin():
                    s.execute(update(Command).where(Command.command_id == command_id, Command.status == "PENDING")
                              .values(status=status, done_at=time.time(), result=result))

    def run(self):
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((self.host, self.port))
        server_socket.listen()
        log(f"Server is listening on {self.host}:{self.port}")
        for ip in local_ips():
            log(f"Clients can connect to: {ip} {self.port}")
        threading.Thread(target=self.reaper, daemon=True).start()
        threading.Thread(target=self.command_loop, daemon=True).start()

        while True:
            (client_socket, client_address) = server_socket.accept()
            conn_id = self.next_conn_id
            self.next_conn_id += 1
            conn = p.Connection(client_socket)
            log(f"\n[{conn_id}] Client connected from {client_address}")
            threading.Thread(target=self.handle_client, args=(conn, conn_id), daemon=True).start()


if __name__ == "__main__":
    Server(load_config(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_CONFIG)).run()
