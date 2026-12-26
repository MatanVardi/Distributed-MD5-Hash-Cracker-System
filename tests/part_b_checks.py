import sys
import threading
import time

import helpers

sys.path.insert(0, helpers.ROOT)
from job_manager import JobManager

NEVER = "0" * 32
RESULTS = []


def report(name, ok, detail=""):
    RESULTS.append((name, ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def check_lock_many_threads():
    jm = JobManager(NEVER, 1000, 1000 + 30 * 10 - 1, 10, 60)
    got = []
    barrier = threading.Barrier(50)

    def worker(owner):
        barrier.wait()
        kind, info = jm.assign(owner)
        if kind == "WORK":
            got.append(info["job_id"])

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(50)]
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


CHECKS = {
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
