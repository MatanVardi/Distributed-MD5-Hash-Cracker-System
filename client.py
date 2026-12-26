import getpass
import hashlib
import multiprocessing
import os
import queue
import socket
import sys
import threading
import time

import protocol as p
from common.log import describe, log

DEFAULT_HOST = "127.0.0.1"
CLIENT_NAME = "md5_client"
PROCESSES = os.cpu_count()
MAX_JOBS = None
SUB_RANGE = 100000
CHECK_EVERY = 10000
PROGRESS_SECONDS = 20

_stop_event = None
_results = None


def md5_of(number):
    return hashlib.md5(str(number).encode("utf-8")).hexdigest()


def check(number, target_hash):
    return md5_of(number) == target_hash


def search_range(start, end, target_hash):
    for number in range(start, end + 1):
        if check(number, target_hash):
            return number
    return None


def init_worker(stop_event, results):
    global _stop_event, _results
    _stop_event = stop_event
    _results = results


def search_part(job_id, start, end, target_hash):
    for number in range(start, end + 1):
        if (number - start) % CHECK_EVERY == 0 and _stop_event.is_set():
            _results.put((job_id, start, end, "STOPPED", None))
            return
        if md5_of(number) == target_hash:
            _results.put((job_id, start, end, "FOUND", number))
            _stop_event.set()
            return
    _results.put((job_id, start, end, "DONE", None))


def split_range(start, end, parts):
    total = end - start + 1
    parts = max(1, min(parts, total))
    base, extra = divmod(total, parts)

    ranges = []
    sub_start = start
    for i in range(parts):
        size = base + (1 if i < extra else 0)
        sub_end = sub_start + size - 1
        ranges.append((sub_start, sub_end))
        sub_start = sub_end + 1
    return ranges


def search_parallel(pool, start, end, target_hash, processes):
    tasks = [(s, e, target_hash) for s, e in split_range(start, end, processes)]
    results = pool.starmap(search_range, tasks)
    for result in results:
        if result is not None:
            return result
    return None


class Client:
    def __init__(self, host, port, pool, stop_event, results, username, password, register):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.register = register
        self.pool = pool
        self.stop_event = stop_event
        self.results = results
        self.conn = None
        self.inbox = queue.Queue()

    def send(self, msg_type, **fields):
        msg = p.make_message(msg_type, **fields)
        log(f" -> {describe(msg)}")
        self.conn.send_message(msg)

    def listen(self):
        while True:
            try:
                message = self.conn.receive()
            except p.ProtocolError as error:
                print(f"Server sent a bad message: {error}")
                message = None
            if message is not None:
                log(f" <- {describe(message)}")
            if message is None:
                self.stop_event.set()
                self.inbox.put(None)
                return
            if message.get("type") == "STOP":
                self.stop_event.set()
            self.inbox.put(message)

    def wait_for(self, expected_types):
        while True:
            message = self.inbox.get()
            if message is None:
                print("Connection closed by server.")
                return None
            if message.get("type") == "ERROR" and message.get("code") == "UNKNOWN_JOB":
                print(f"Server: {message.get('message')}")
                continue
            if message.get("type") in expected_types or message.get("type") == "ERROR":
                return message
            print(f"Ignoring unexpected message: {message.get('type')}")

    def work_on(self, work):
        job_id = work["job_id"]
        start = work["start"]
        end = work["end"]
        total = end - start + 1
        parts = split_range(start, end, max(PROCESSES * 4, total // SUB_RANGE))
        pending = [
            self.pool.apply_async(search_part, (job_id, s, e, work["target_hash"]))
            for s, e in parts
        ]

        progress_every = min(PROGRESS_SECONDS, work["lease_seconds"] / 3)
        last_progress = time.monotonic()
        remaining = len(parts)
        checked = 0
        found = None

        while remaining:
            try:
                result_job, part_start, part_end, status, number = self.results.get(timeout=0.2)
            except queue.Empty:
                if all(r.ready() for r in pending):
                    break
            else:
                if result_job == job_id:
                    remaining -= 1
                    if status == "DONE":
                        checked += part_end - part_start + 1
                    elif status == "FOUND":
                        found = number

            if not self.stop_event.is_set() and time.monotonic() - last_progress >= progress_every:
                self.send(p.PROGRESS, job_id=job_id, checked_until=start + max(checked - 1, 0))
                last_progress = time.monotonic()

        if found is not None:
            return "FOUND", found
        if self.stop_event.is_set() or checked != total:
            return "STOPPED", None
        return "DONE", checked

    def run(self):
        try:
            sock = socket.create_connection((self.host, self.port))
        except OSError as error:
            print(f"Could not connect to {self.host}:{self.port}: {error}")
            return
        self.conn = p.Connection(sock)
        print(f"Connected to {self.host}:{self.port}")
        listener = threading.Thread(target=self.listen, daemon=True)
        listener.start()

        try:
            self.talk()
        except OSError:
            print("Connection lost.")
        finally:
            self.stop_event.set()
            self.conn.close()
            listener.join(timeout=2)
            print("Disconnected.")

    def talk(self):
        self.send(p.HELLO, client_name=CLIENT_NAME, processes=PROCESSES)
        reply = self.wait_for(["WELCOME"])
        if reply is None or reply["type"] == "ERROR":
            return

        if self.register:
            self.send(p.REGISTER, username=self.username, password=self.password)
            reply = self.wait_for(["REGISTERED"])
            if reply is None or reply["type"] == "ERROR":
                print(f"Registration failed: {reply['code'] if reply else 'no reply'}")
                return
            print("Registered.")

        self.send(p.LOGIN, username=self.username, password=self.password)
        reply = self.wait_for(["LOGIN_OK"])
        if reply is None or reply["type"] == "ERROR":
            print(f"Login failed: {reply['code'] if reply else 'no reply'}")
            return
        print("Logged in.")

        jobs_done = 0
        while MAX_JOBS is None or jobs_done < MAX_JOBS:
            self.send(p.REQUEST_WORK)
            reply = self.wait_for(["WORK", "WAIT", "STOP", "NO_MORE_WORK"])
            if reply is not None and reply["type"] == "WAIT":
                if self.stop_event.wait(reply["retry_after_ms"] / 1000):
                    break
                continue
            if reply is None or reply["type"] != "WORK":
                break

            status, value = self.work_on(reply)

            if status == "DONE":
                self.send(p.DONE, job_id=reply["job_id"], checked=value)
                jobs_done += 1
            elif status == "FOUND":
                self.send(p.FOUND, job_id=reply["job_id"], number=value, calculated_hash=md5_of(value))
                self.wait_for(["STOP"])
                break
            else:
                print("Stopped in the middle of a job.")
                break


def ask_address(argv, ask=input):
    if len(argv) >= 3:
        return argv[1], int(argv[2])
    host = ask(f"Server IP [{DEFAULT_HOST}]: ").strip() or DEFAULT_HOST
    port_text = ask(f"Server port [{p.DEFAULT_PORT}]: ").strip()
    port = int(port_text) if port_text else p.DEFAULT_PORT
    return host, port


def ask_credentials(ask=input, ask_secret=getpass.getpass):
    register = ask("Register a new user? [y/N]: ").strip().lower() == "y"
    username = ask("Username: ").strip()
    password = ask_secret("Password: ")
    return username, password, register


def main(argv, ask=input, ask_secret=getpass.getpass):
    host, port = ask_address(argv, ask)
    username, password, register = ask_credentials(ask, ask_secret)

    stop_event = multiprocessing.Event()
    results = multiprocessing.Queue()
    pool = multiprocessing.Pool(PROCESSES, initializer=init_worker, initargs=(stop_event, results))
    try:
        Client(host, port, pool, stop_event, results, username, password, register).run()
    finally:
        pool.close()
        pool.join()
        print("All worker processes finished.")


if __name__ == "__main__":
    main(sys.argv)
