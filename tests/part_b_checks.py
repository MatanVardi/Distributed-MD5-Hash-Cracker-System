import hashlib
import sys
import threading
import time

import helpers

sys.path.insert(0, helpers.ROOT)
from job_manager import JobManager

NEVER = "0" * 32
WAIT_TEXT = "'type': 'WAIT'"
DONE_TEXT = "'type': 'DONE'"
RESULTS = []


def report(name, ok, detail=""):
    RESULTS.append((name, ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def check_lock_many_threads():
    import os
    from common.db import Database
    from user_manager import UserManager
    db = Database(os.path.join(helpers.TMP, "lock.db"))
    db.init_db()
    users = UserManager(db)
    users.register("lock_user", "secret1")
    sessions = [users.login("lock_user", "secret1", "127.0.0.1", i, "t", 1)[1] for i in range(50)]
    jm = JobManager(db, NEVER, 1000, 1000 + 30 * 10 - 1, 10, 60)
    got = []
    barrier = threading.Barrier(50)

    def worker(owner):
        barrier.wait()
        kind, info = jm.assign(owner)
        if kind == "WORK":
            got.append(info["job_id"])

    threads = [threading.Thread(target=worker, args=(sid,)) for sid in sessions]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    report("50 threads ask at once: every job given once", sorted(got) == list(range(1, 31)),
           f"{len(got)} jobs given, {len(set(got))} different")


def check_three_clients():
    start, end = 1000000000, 1001999999
    server, port, log = helpers.start_server(target_hash=NEVER, search_start=start, search_end=end, chunk_size=100000)
    clients = [helpers.start_client(port, f"c{i}") for i in range(3)]
    for proc, _ in clients:
        proc.wait(timeout=180)
    server.terminate()
    events = helpers.server_events(log)
    problems, jobs = helpers.check_assignments(events, start, end)
    conns = {c for c, kind, m in events if kind == "->" and m.get("type") == "WORK"}
    report("three clients together: no double assignment, no hole", not problems and len(conns) == 3,
           f"{jobs} jobs, served by connections {sorted(conns)} {problems[:3]}")


def check_killed_client():
    server, port, log = helpers.start_server(target_hash=NEVER, chunk_size=200_000_000)
    client, _ = helpers.start_client(port, "victim")
    time.sleep(4)
    helpers.kill_tree(client)
    time.sleep(1)
    sock, send, recv = helpers.raw_client(port, "next")
    send({"type": "REQUEST_WORK"})
    work = recv()
    sock.close()
    server.terminate()
    released = [(c, m["job_id"]) for c, k, m in helpers.server_events(log) if k == "released"]
    victim = released[0][0] if released else None
    report("client killed mid-job: its job goes to the next client",
           released[:1] == [(victim, "job-000001")] and work["job_id"] == "job-000001",
           f"[{victim}] released {released[0][1] if released else None}, next client got {work['job_id']}")


def check_error_exit_releases():
    server, port, log = helpers.start_server(target_hash=NEVER)
    sock, send, recv = helpers.raw_client(port)
    send({"type": "REQUEST_WORK"})
    recv()
    sock.sendall(b"x" * 5000)
    reply = recv()
    time.sleep(0.5)
    server.terminate()
    released = [m["job_id"] for c, k, m in helpers.server_events(log) if k == "released"]
    report("client thrown out after an error: finally still releases its job",
           released == ["job-000001"], f"reply {reply['code']}, released {released}")


def check_silent_client():
    server, port, log = helpers.start_server(target_hash=NEVER, lease_seconds=2)
    silent, send_s, recv_s = helpers.raw_client(port, "silent")
    send_s({"type": "REQUEST_WORK"})
    job = recv_s()["job_id"]
    time.sleep(4)
    other, send_o, recv_o = helpers.raw_client(port, "other")
    send_o({"type": "REQUEST_WORK"})
    got = recv_o()["job_id"]
    send_s({"type": "DONE", "job_id": job, "checked": 100000})
    late = recv_s()
    send_o({"type": "DONE", "job_id": got, "checked": 100000})
    send_o({"type": "REQUEST_WORK"})
    after = recv_o()
    silent.close()
    other.close()
    server.terminate()
    expired = [m["job_id"] for c, k, m in helpers.server_events(log) if k == "expired"]
    report("silent client: reaper releases its job, another client gets it",
           expired == [job] and got == job, f"expired {expired}, other got {got}")
    report("late DONE from the old holder gets UNKNOWN_JOB, real holder's DONE is accepted",
           late.get("code") == "UNKNOWN_JOB" and after["type"] == "WORK",
           f"late reply {late.get('code')}, holder's next reply {after['type']}")


def check_progress_keeps_lease():
    server, port, log = helpers.start_server(target_hash=NEVER, lease_seconds=2)
    sock, send, recv = helpers.raw_client(port)
    send({"type": "REQUEST_WORK"})
    work = recv()
    for i in range(6):
        time.sleep(1)
        send({"type": "PROGRESS", "job_id": work["job_id"], "checked_until": work["start"] + i})
    other, send_o, recv_o = helpers.raw_client(port, "other")
    send_o({"type": "PROGRESS", "job_id": work["job_id"], "checked_until": 0})
    stranger = recv_o()
    send_o({"type": "FOUND", "job_id": work["job_id"], "number": work["start"], "calculated_hash": NEVER})
    stranger_found = recv_o()
    send({"type": "DONE", "job_id": work["job_id"], "checked": 100000})
    send({"type": "REQUEST_WORK"})
    after = recv()
    sock.close()
    other.close()
    server.terminate()
    expired = [m["job_id"] for c, k, m in helpers.server_events(log) if k == "expired"]
    report("6 s of work with a 2 s lease and PROGRESS every second: not released",
           not expired and after["type"] == "WORK" and after["job_id"] != work["job_id"],
           f"expired {expired}, DONE accepted, next job {after['job_id']}")
    report("PROGRESS and FOUND from a client that does not hold the job get UNKNOWN_JOB",
           stranger.get("code") == "UNKNOWN_JOB" and stranger_found.get("code") == "UNKNOWN_JOB",
           f"{stranger.get('code')}, {stranger_found.get('code')}")


def check_wait_and_end():
    start = 1000000000
    server, port, log = helpers.start_server(target_hash=NEVER, search_start=start, search_end=start + 199999)
    a, send_a, recv_a = helpers.raw_client(port, "a")
    b, send_b, recv_b = helpers.raw_client(port, "b")
    c, send_c, recv_c = helpers.raw_client(port, "c")
    send_a({"type": "REQUEST_WORK"})
    job_a = recv_a()["job_id"]
    send_b({"type": "REQUEST_WORK"})
    recv_b()
    replies = []
    send_c({"type": "REQUEST_WORK"})
    replies.append(recv_c()["type"])
    send_a({"type": "DONE", "job_id": job_a, "checked": 100000})
    send_c({"type": "REQUEST_WORK"})
    replies.append(recv_c()["type"])
    b.close()
    time.sleep(0.5)
    send_c({"type": "REQUEST_WORK"})
    work = recv_c()
    replies.append(work["type"])
    send_c({"type": "DONE", "job_id": work["job_id"], "checked": 100000})
    send_c({"type": "REQUEST_WORK"})
    replies.append(recv_c()["type"])
    a.close()
    c.close()
    server.terminate()
    report("WAIT while others hold jobs, NO_MORE_WORK only when all are DONE",
           replies == ["WAIT", "WAIT", "WORK", "NO_MORE_WORK"], f"replies to c: {replies}")


def check_client_handles_wait():
    start = 1000000000
    server, port, log = helpers.start_server(target_hash=NEVER, search_start=start, search_end=start + 99999,
                                             lease_seconds=3)
    silent, send_s, recv_s = helpers.raw_client(port, "silent")
    send_s({"type": "REQUEST_WORK"})
    recv_s()
    client, client_log = helpers.start_client(port, "waiter")
    code = client.wait(timeout=60)
    silent.close()
    server.terminate()
    text = open(client_log, encoding="utf-8").read()
    report("client waits retry_after_ms after WAIT and asks again",
           code == 0 and text.count("'type': 'WAIT'") >= 2 and "'NO_MORE_WORK'" in text and "'type': 'DONE'" in text,
           f"WAIT received {text.count(WAIT_TEXT)} times, then WORK, DONE, NO_MORE_WORK, exit {code}")


def check_stop_for_everyone():
    number = 1000000005
    target = hashlib.md5(str(number).encode()).hexdigest()
    server, port, log = helpers.start_server(target_hash=target)
    clients = [helpers.raw_client(port, n) for n in ("a", "b", "c")]
    for sock, send, recv in clients:
        send({"type": "REQUEST_WORK"})
        recv()
    first = clients[0]
    first[1]({"type": "FOUND", "job_id": "job-000001", "number": number, "calculated_hash": target})
    got = [recv() for sock, send, recv in clients]
    late, send_l, recv_l = helpers.raw_client(port, "late")
    send_l({"type": "REQUEST_WORK"})
    late_reply = recv_l()
    for sock, send, recv in clients:
        sock.close()
    late.close()
    server.terminate()
    report("FOUND: every connected client gets STOP, later REQUEST_WORK gets STOP",
           all(m["type"] == "STOP" and m["number"] == number for m in got) and late_reply["type"] == "STOP",
           f"{[m['type'] for m in got]}, late client got {late_reply['type']}")


class SlowSocket:
    def __init__(self):
        self.out = bytearray()

    def sendall(self, data):
        for i in range(0, len(data), 50):
            self.out += data[i:i + 50]
            time.sleep(0)


def mixed_lines(conn, sock):
    import protocol

    def sender(tag):
        for _ in range(40):
            conn.send(protocol.ERROR, code=tag, message="x" * 500)
    threads = [threading.Thread(target=sender, args=(t,)) for t in "AB"]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    bad = 0
    for line in bytes(sock.out).split(b"\n")[:-1]:
        try:
            protocol.decode_message(line)
        except protocol.ProtocolError:
            bad += 1
    return bad


def check_send_lock():
    import contextlib
    import protocol
    sock = SlowSocket()
    with_lock = mixed_lines(protocol.Connection(sock), sock)
    sock = SlowSocket()
    conn = protocol.Connection(sock)
    conn._send_lock = contextlib.nullcontext()
    without_lock = mixed_lines(conn, sock)
    report("two threads send on one connection: send_lock keeps messages whole",
           with_lock == 0, f"broken lines with lock: {with_lock}, without lock (demo): {without_lock}")


def check_found_stops_everyone():
    start, chunk = 1000000000, 50_000_000
    number = start + chunk + 30_000_000
    target = hashlib.md5(str(number).encode()).hexdigest()
    server, port, log = helpers.start_server(target_hash=target, search_start=start, chunk_size=chunk)
    clients = [helpers.start_client(port, f"f{i}") for i in range(3)]
    count = 0
    while any(proc.poll() is None for proc, _ in clients):
        count = max(count, len(helpers.pool_workers()))
    codes = [proc.wait(timeout=300) for proc, _ in clients]
    time.sleep(1)
    server.terminate()
    texts = [open(path, encoding="utf-8").read() for _, path in clients]
    got_stop = sum("'type': 'STOP'" in t for t in texts)
    mid_job = sum("Stopped in the middle of a job." in t for t in texts)
    finished = sum("All worker processes finished." in t for t in texts)
    gone = helpers.workers_gone()
    report("one client finds the number: all clients get STOP and every process ends",
           got_stop == 3 and finished == 3 and codes == [0, 0, 0] and count > 0 and gone,
           f"STOP in {got_stop}/3 clients, {mid_job} stopped mid-job, {count} pool processes seen at once, "
           f"pool processes left after exit: {0 if gone else len(helpers.pool_workers())}, exit codes {codes}")


def check_progress_real_client():
    start, chunk = 1000000000, 150_000_000
    server, port, log = helpers.start_server(target_hash=NEVER, search_start=start,
                                             search_end=start + chunk - 1, chunk_size=chunk, lease_seconds=3)
    t0 = time.time()
    client, client_log = helpers.start_client(port, "long")
    code = client.wait(timeout=600)
    took = time.time() - t0
    server.terminate()
    text = open(client_log, encoding="utf-8").read()
    events = helpers.server_events(log)
    expired = [m for c, k, m in events if k == "expired"]
    progress = sum(1 for c, k, m in events if k == "<-" and m.get("type") == "PROGRESS")
    report("real client: job longer than its lease, PROGRESS keeps it",
           code == 0 and took > 6 and progress >= 2 and not expired and "UNKNOWN_JOB" not in text
           and "'NO_MORE_WORK'" in text,
           f"job took {took:.1f} s with a 3 s lease, {progress} PROGRESS messages, {len(expired)} expired")


def jobs_in(log_path, kind):
    return [m["job_id"] for c, k, m in helpers.server_events(log_path) if k == "->" and m.get("type") == kind]


def check_part_a_flow():
    server, port, log = helpers.start_server(target_hash="3fd5c2a0df1ce9dc01f0698adc57c72b", search_start=1010100000, search_end=1010102000, chunk_size=1000)
    client, client_log = helpers.start_client(port, "vector")
    code = client.wait(timeout=120)
    server.terminate()
    text = open(client_log, encoding="utf-8").read()
    report("Part A test vector: one client finds 1010101010",
           code == 0 and "'number': 1010101010" in text and "'type': 'STOP'" in text, f"exit {code}")

    server, port, log = helpers.start_server(target_hash="6797b015231191ea9da108912165cdf0",
                                             search_start=1000000000, chunk_size=100000)
    client, client_log = helpers.start_client(port, "exp1")
    code = client.wait(timeout=120)
    server.terminate()
    text = open(client_log, encoding="utf-8").read()
    report("Part A experiment 1: DONE, DONE, FOUND in the third job",
           code == 0 and text.count("'type': 'DONE'") == 2 and "'job_id': 'job-000003', 'number': 1000201234" in text,
           f"{text.count(DONE_TEXT)} DONE, then FOUND 1000201234 in job-000003")

    server, port, log = helpers.start_server(target_hash="a7709d792b82ae2d16ccdbbdde7bf30f",
                                             search_start=1000000000, chunk_size=100000)
    first, first_log = helpers.start_client(port, "exp2a", max_jobs=3)
    first.wait(timeout=120)
    second, second_log = helpers.start_client(port, "exp2b")
    code = second.wait(timeout=120)
    server.terminate()
    first_jobs = [line for line in open(first_log, encoding="utf-8") if "'type': 'WORK'" in line]
    second_text = open(second_log, encoding="utf-8").read()
    report("Part A experiment 2: second client continues from job 4 and finds 1000804321",
           len(first_jobs) == 3 and "'job_id': 'job-000004'" in second_text
           and "'job_id': 'job-000001'" not in second_text and "'number': 1000804321" in second_text and code == 0,
           f"first client did {len(first_jobs)} jobs, second started at job-000004")


CHECKS = {
    "part_a": check_part_a_flow,
    "found": check_found_stops_everyone,
    "progress_real": check_progress_real_client,
    "stop": check_stop_for_everyone,
    "send_lock": check_send_lock,
    "wait": check_wait_and_end,
    "client_wait": check_client_handles_wait,
    "lock": check_lock_many_threads,
    "three": check_three_clients,
    "killed": check_killed_client,
    "error_exit": check_error_exit_releases,
    "silent": check_silent_client,
    "progress": check_progress_keeps_lease,
}

if __name__ == "__main__":
    names = sys.argv[1:] or list(CHECKS)
    for name in names:
        CHECKS[name]()
    print(f"\n{sum(ok for _, ok in RESULTS)}/{len(RESULTS)} passed, logs in {helpers.TMP}")
