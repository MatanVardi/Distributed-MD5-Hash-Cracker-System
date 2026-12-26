import ast
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TMP = tempfile.mkdtemp(prefix="md5_tests_")


def free_port():
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


BASE_CONFIG = {
    "host": "127.0.0.1",
    "admin_port": 0,
    "target_hash": "0" * 32,
    "search_start": 1000000000,
    "search_end": 9999999999,
    "chunk_size": 100000,
    "lease_seconds": 60,
}


def make_config(**overrides):
    config = dict(BASE_CONFIG, **overrides)
    config.setdefault("port", free_port())
    config.setdefault("db_path", os.path.join(TMP, f"test_{config['port']}.db"))
    path = os.path.join(TMP, f"config_{config['port']}.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(config, f)
    return config, path


def wait_for_port(port):
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.1)


def start_server_from(config_path, port, log_name=None):
    log_path = os.path.join(TMP, log_name or f"server_{port}.log")
    log = open(log_path, "a", encoding="utf-8")
    proc = subprocess.Popen([sys.executable, "-u", "server.py", config_path],
                            stdout=log, stderr=subprocess.STDOUT, cwd=ROOT)
    wait_for_port(port)
    return proc, log_path


def start_server(**overrides):
    config, path = make_config(**overrides)
    proc, log_path = start_server_from(path, config["port"])
    return proc, config["port"], log_path


def start_client(port, name, max_jobs=None, username=None, password="secret1", register=True, display=""):
    log_path = os.path.join(TMP, f"client_{name}_{port}.log")
    log = open(log_path, "w", encoding="utf-8")
    username = username or f"user_{name}"
    answers = [display, "y" if register else "n", username]
    code = (
        f"import client; client.MAX_JOBS = {max_jobs!r}; answers = {answers!r}; "
        f"client.main(['client.py', '127.0.0.1', '{port}'], "
        f"ask=lambda prompt: answers.pop(0), ask_secret=lambda prompt: {password!r})"
    )
    proc = subprocess.Popen([sys.executable, "-u", "-c", code], stdout=log, stderr=subprocess.STDOUT, cwd=ROOT)
    return proc, log_path


def kill_tree(proc):
    subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True)


def child_pids(pid):
    out = subprocess.run(
        ["powershell", "-NoProfile", "-Command",
         "Get-CimInstance Win32_Process | ForEach-Object { \"$($_.ProcessId) $($_.ParentProcessId)\" }"],
        capture_output=True, text=True,
    ).stdout
    children = {}
    for line in out.split("\n"):
        parts = line.split()
        if len(parts) == 2:
            children.setdefault(int(parts[1]), []).append(int(parts[0]))
    found = []
    todo = [pid]
    while todo:
        for child in children.get(todo.pop(), []):
            found.append(child)
            todo.append(child)
    return found


def pool_workers():
    out = subprocess.run(
        ["powershell", "-NoProfile", "-Command",
         "Get-CimInstance Win32_Process -Filter \"Name='python.exe'\" | "
         "Where-Object { $_.CommandLine -like '*multiprocessing*' } | ForEach-Object { $_.ProcessId }"],
        capture_output=True, text=True,
    ).stdout
    return [int(x) for x in out.split()]


def workers_gone(timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        if not pool_workers():
            return True
        time.sleep(0.5)
    return False


def pid_alive(pid):
    out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True).stdout
    return str(pid) in out


def server_events(log_path):
    events = []
    for line in open(log_path, encoding="utf-8", errors="replace"):
        m = re.match(r"\[(?:session )?(\d+)\] (->|<-) (\{.*\})\s*$", line)
        if m:
            events.append((int(m.group(1)), m.group(2), ast.literal_eval(m.group(3))))
        m = re.match(r"\[(?:session )?(\d+)\] (released|expired) (job-\d+)", line)
        if m:
            events.append((int(m.group(1)), m.group(2), {"job_id": m.group(3)}))
    return events


def check_assignments(events, search_start, search_end):
    holder = {}
    ranges = {}
    problems = []
    for conn, kind, msg in events:
        if kind == "->" and msg.get("type") == "WORK":
            job = msg["job_id"]
            if job in holder:
                problems.append(f"{job} given to [{conn}] while [{holder[job]}] holds it")
            holder[job] = conn
            ranges[job] = (msg["start"], msg["end"])
        elif kind == "<-" and msg.get("type") in ("DONE", "FOUND"):
            if holder.get(msg["job_id"]) == conn:
                holder.pop(msg["job_id"])
        elif kind in ("released", "expired"):
            holder.pop(msg["job_id"], None)
    covered = sorted(set(ranges.values()))
    expected = search_start
    for start, end in covered:
        if start != expected:
            problems.append(f"hole or overlap at {expected}..{start}")
        expected = end + 1
    if expected != search_end + 1:
        problems.append(f"range not covered to the end: stopped at {expected - 1}")
    return problems, len(ranges)


def raw_client(port, name="raw", login=True, password="secret1"):
    sock = socket.create_connection(("127.0.0.1", port))
    buf = [b""]

    def send(msg):
        sock.sendall((json.dumps(dict({"version": 2}, **msg)) + "\n").encode())

    def recv(timeout=10):
        sock.settimeout(timeout)
        while b"\n" not in buf[0]:
            data = sock.recv(4096)
            if not data:
                return None
            buf[0] += data
        line, _, buf[0] = buf[0].partition(b"\n")
        return json.loads(line)

    send({"type": "HELLO", "client_name": name, "processes": 1})
    recv()
    if login:
        username = f"user_{name}"
        send({"type": "REGISTER", "username": username, "password": password})
        recv()
        send({"type": "LOGIN", "username": username, "password": password})
        reply = recv()
        assert reply["type"] == "LOGIN_OK", reply
    return sock, send, recv
