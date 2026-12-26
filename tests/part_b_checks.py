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


CHECKS = {
    "lock": check_lock_many_threads,
    "three": check_three_clients,
}

if __name__ == "__main__":
    names = sys.argv[1:] or list(CHECKS)
    for name in names:
        CHECKS[name]()
    print(f"\n{sum(ok for _, ok in RESULTS)}/{len(RESULTS)} passed, logs in {helpers.TMP}")
