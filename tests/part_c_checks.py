import logging
import os
import sys
import threading
import time

import helpers

sys.path.insert(0, helpers.ROOT)
from sqlalchemy import insert, select, text, update
from sqlalchemy.dialects import sqlite
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateTable

from common.db import Database
from models import Command, Job, User, UserSession

RESULTS = []


def report(name, ok, detail=""):
    ok = bool(ok)
    RESULTS.append((name, ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def temp_db(name, echo=False):
    path = os.path.join(helpers.TMP, f"{name}.db")
    db = Database(path, echo=echo)
    db.init_db()
    return db, path


class SqlLog(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage().split("\n")[0].strip())


def check_ddl():
    for model in (User, UserSession, Job, Command):
        print(str(CreateTable(model.__table__).compile(dialect=sqlite.dialect())).strip())
        print()
    report("DDL printed for users, sessions, jobs, commands (compare with section c-db)", True)


def check_pragmas():
    db, path = temp_db("pragmas")
    with db.session() as s:
        fk = s.execute(text("PRAGMA foreign_keys")).scalar()
        mode = s.execute(text("PRAGMA journal_mode")).scalar()
    report("foreign_keys is ON on a new connection, journal_mode is wal", fk == 1 and mode == "wal",
           f"foreign_keys={fk}, journal_mode={mode}")


def check_begin_immediate_log():
    db, path = temp_db("txlog", echo=True)
    logging.getLogger("sqlalchemy.engine.Engine").propagate = False
    for h in list(logging.getLogger("sqlalchemy.engine.Engine").handlers):
        logging.getLogger("sqlalchemy.engine.Engine").removeHandler(h)
    with db.session() as s, s.begin():
        s.add(User(username_hash="u", salt="s", password_hash="h", created_at=time.time()))
        s.add(Job(target="t", range_start=1, range_end=10))
    handler = SqlLog()
    logger = logging.getLogger("sqlalchemy.engine.Engine")
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    with db.immediate() as s, s.begin():
        job_id = s.execute(select(Job.job_id).where(Job.status == "WAITING").limit(1)).scalar()
        s.execute(update(Job).where(Job.job_id == job_id, Job.status == "WAITING").values(status="ASSIGNED"))
    logger.removeHandler(handler)
    sql = [line for line in handler.lines
           if line.split(" ")[0] in ("BEGIN", "SELECT", "UPDATE", "COMMIT") and line != "BEGIN (implicit)"]
    for line in sql:
        print("   SQL:", line[:90])
    ok = len(sql) >= 4 and sql[0] == "BEGIN IMMEDIATE" and sql[1].startswith("SELECT") \
        and sql[2].startswith("UPDATE") and sql[3] == "COMMIT"
    report("select-then-update runs inside BEGIN IMMEDIATE (SQL log)", ok)


def check_second_writer_waits():
    db, path = temp_db("writers")
    times = {}

    def first():
        with db.immediate() as s, s.begin():
            s.execute(select(Job.job_id)).all()
            times["first_has_lock"] = time.time()
            time.sleep(1.5)
        times["first_done"] = time.time()

    def second():
        time.sleep(0.3)
        with db.immediate() as s, s.begin():
            s.execute(select(Job.job_id)).all()
            times["second_got_lock"] = time.time()

    threads = [threading.Thread(target=first), threading.Thread(target=second)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    waited = times["second_got_lock"] - times["first_has_lock"]
    report("a second BEGIN IMMEDIATE waits until the first commits, even when the first only did SELECT",
           times["second_got_lock"] >= times["first_done"] - 0.05, f"second waited {waited:.2f} s")


def check_defaults():
    db, path = temp_db("defaults")
    now = time.time()
    with db.session() as s, s.begin():
        user = User(username_hash="a", salt="s", password_hash="h", created_at=now)
        s.add(user)
        s.flush()
        sess = UserSession(user_id=user.user_id, ip="1.2.3.4", port=5, connected_at=now, last_seen_at=now)
        job = Job(target="t", range_start=1, range_end=10)
        s.add_all([sess, job])
        s.flush()
        cmd = Command(command="BLOCK_USER", argument=user.user_id, created_by=user.user_id, created_at=now)
        s.add(cmd)
    orm = (user.is_admin, user.is_blocked, job.task_type, job.status, job.attempts, cmd.status)
    with db.session() as s, s.begin():
        s.execute(text("INSERT INTO users (username_hash, salt, password_hash, created_at) VALUES ('b', 's', 'h', 1)"))
        s.execute(text("INSERT INTO jobs (target, range_start, range_end) VALUES ('t', 11, 20)"))
        s.execute(text("INSERT INTO commands (command, argument, created_by, created_at) VALUES ('UNBLOCK_USER', 1, 1, 1)"))
        raw = (
            *s.execute(text("SELECT is_admin, is_blocked FROM users WHERE username_hash = 'b'")).one(),
            *s.execute(text("SELECT task_type, status, attempts FROM jobs WHERE range_start = 11")).one(),
            s.execute(text("SELECT status FROM commands WHERE command = 'UNBLOCK_USER'")).scalar(),
        )
    expected = (0, 0, "md5", "WAITING", 0, "PENDING")
    report("defaults apply from Python (default=) and from SQL (server_default)",
           orm == expected and tuple(raw) == expected, f"ORM {orm}, SQL {tuple(raw)}")


def check_rejections():
    db, path = temp_db("rejects")
    with db.session() as s, s.begin():
        s.add(User(username_hash="a", salt="s", password_hash="h", created_at=1))
    bad = {
        "job status 'BROKEN'": insert(Job).values(target="t", range_start=1, range_end=2, status="BROKEN"),
        "range_end < range_start": insert(Job).values(target="t", range_start=5, range_end=4),
        "job session_id that does not exist": insert(Job).values(target="t", range_start=1, range_end=2, session_id=999),
        "session user_id that does not exist": insert(UserSession).values(user_id=999, ip="x", port=1, connected_at=1, last_seen_at=1),
        "command 'DROP_TABLE'": insert(Command).values(command="DROP_TABLE", argument=1, created_by=1, created_at=1),
        "command status 'MAYBE'": insert(Command).values(command="BLOCK_USER", argument=1, created_by=1, created_at=1, status="MAYBE"),
        "command created_by that does not exist": insert(Command).values(command="BLOCK_USER", argument=1, created_by=999, created_at=1),
        "is_admin = 2": insert(User).values(username_hash="z", salt="s", password_hash="h", created_at=1, is_admin=2),
        "same username_hash twice": insert(User).values(username_hash="a", salt="s", password_hash="h", created_at=1),
        "job without target (NOT NULL)": insert(Job).values(range_start=1, range_end=2),
    }
    rejected = []
    for name, stmt in bad.items():
        try:
            with db.session() as s, s.begin():
                s.execute(stmt)
        except IntegrityError as error:
            rejected.append(name)
            print(f"   rejected: {name:40} {str(error.orig)[:60]}")
    report("bad values are rejected by CHECK, FOREIGN KEY, UNIQUE and NOT NULL",
           len(rejected) == len(bad), f"{len(rejected)}/{len(bad)} rejected")


def traced_select_then_update(engine):
    from sqlalchemy import event
    sent = []
    event.listen(engine, "connect", lambda dbapi_conn, rec: dbapi_conn.set_trace_callback(sent.append))
    with engine.connect() as conn:
        conn.execute(text("SELECT job_id FROM jobs WHERE status = 'WAITING' LIMIT 1")).all()
        conn.execute(text("UPDATE jobs SET status = 'ASSIGNED' WHERE job_id = 1 AND status = 'WAITING'"))
        conn.commit()
    return [line.split(" FROM")[0].split(" SET")[0] for line in sent if not line.startswith("PRAGMA")]


def check_trace_real_sql():
    from sqlalchemy import create_engine
    from sqlalchemy.pool import NullPool
    db, path = temp_db("trace")
    with db.session() as s, s.begin():
        s.add(Job(target="t", range_start=1, range_end=10))
    ours = traced_select_then_update(db.engine.execution_options(begin="immediate"))
    plain = traced_select_then_update(create_engine(f"sqlite:///{path}", poolclass=NullPool))
    print("   sent to SQLite by our engine:  ", ours)
    print("   sent by a plain engine (demo): ", plain)
    report("real SQL sent to SQLite: BEGIN IMMEDIATE comes before the SELECT",
           ours[:2] == ["BEGIN IMMEDIATE", "SELECT job_id"])


def db_rows(db_path, sql, *params):
    import sqlite3
    conn = sqlite3.connect(db_path, timeout=5)
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def hello_only(port, name="anon"):
    return helpers.raw_client(port, name, login=False)


def check_register_and_login():
    server, port, log = helpers.start_server()
    db_path = os.path.join(helpers.TMP, f"test_{port}.db")
    sock, send, recv = hello_only(port)
    got = {}
    send({"type": "REQUEST_WORK"})
    got["work before login"] = recv().get("code")
    for label, username, password in [("register", "dana_7", "secret1"), ("same name again", "dana_7", "other99"),
                                      ("short name", "ab", "secret1"), ("bad characters", "dana 7!", "secret1"),
                                      ("injection as name", "' OR 1=1 --", "secret1"), ("weak password", "noam_1", "12345")]:
        send({"type": "REGISTER", "username": username, "password": password})
        reply = recv()
        got[label] = reply["type"] if reply["type"] != "ERROR" else reply["code"]
    send({"type": "LOGIN", "username": "dana_7", "password": "wrong!!"})
    wrong_password = recv()
    send({"type": "LOGIN", "username": "nobody_here", "password": "secret1"})
    unknown_user = recv()
    got["wrong password"] = wrong_password.get("code")
    got["unknown user"] = unknown_user.get("code")
    send({"type": "LOGIN", "username": "dana_7", "password": "secret1"})
    got["login"] = recv()["type"]
    session_row = db_rows(db_path, "SELECT ip, port, client_name, processes, disconnected_at FROM sessions")
    last_login = db_rows(db_path, "SELECT last_login_at FROM users WHERE is_admin = 0")[0][0]
    sock.close()
    time.sleep(0.5)
    closed = db_rows(db_path, "SELECT disconnected_at FROM sessions")[0][0]
    server.terminate()
    expected = {"work before login": "NOT_LOGGED_IN", "register": "REGISTERED", "same name again": "USERNAME_TAKEN",
                "short name": "INVALID_USERNAME", "bad characters": "INVALID_USERNAME",
                "injection as name": "INVALID_USERNAME", "weak password": "WEAK_PASSWORD",
                "wrong password": "BAD_LOGIN", "unknown user": "BAD_LOGIN", "login": "LOGIN_OK"}
    for key in expected:
        print(f"   {key:20} -> {got[key]}")
    report("register, login and their errors give the codes from the spec", got == expected)
    report("wrong password and unknown user get exactly the same reply",
           wrong_password == unknown_user, f"{wrong_password}")
    ok = (len(session_row) == 1 and session_row[0][0] == "127.0.0.1" and session_row[0][2] == "anon"
          and session_row[0][3] == 1 and session_row[0][4] is None and last_login and closed)
    report("LOGIN writes a sessions row (ip, port, client_name, processes) and last_login_at; disconnect fills disconnected_at",
           ok, f"row {session_row}, disconnected_at set: {closed is not None}")


def check_blocked_login():
    server, port, log = helpers.start_server()
    db_path = os.path.join(helpers.TMP, f"test_{port}.db")
    sock, send, recv = helpers.raw_client(port, "victim")
    sock.close()
    time.sleep(0.3)
    import sqlite3
    conn = sqlite3.connect(db_path, timeout=5)
    conn.execute("UPDATE users SET is_blocked = 1 WHERE username_hash = ?",
                 (__import__("hashlib").md5(b"user_victim").hexdigest(),))
    conn.commit()
    conn.close()
    before = db_rows(db_path, "SELECT COUNT(*) FROM sessions")[0][0]
    sock, send, recv = hello_only(port, "victim")
    send({"type": "LOGIN", "username": "user_victim", "password": "secret1"})
    reply = recv()
    send({"type": "LOGIN", "username": "user_victim", "password": "wrong!!"})
    wrong = recv()
    after = db_rows(db_path, "SELECT COUNT(*) FROM sessions")[0][0]
    sock.close()
    server.terminate()
    report("a blocked user gets BLOCKED and no new sessions row (a wrong password still gets BAD_LOGIN)",
           reply.get("code") == "BLOCKED" and after == before and wrong.get("code") == "BAD_LOGIN",
           f"reply {reply.get('code')}, sessions {before} -> {after}, wrong password -> {wrong.get('code')}")


def check_version_and_order():
    server, port, log = helpers.start_server()
    import socket as socket_module
    sock = socket_module.create_connection(("127.0.0.1", port))
    sock.sendall(b'{"version":1,"type":"HELLO","client_name":"old","processes":1}\n')
    old = sock.recv(4096)
    sock.close()
    sock = socket_module.create_connection(("127.0.0.1", port))
    sock.sendall(b'{"version":2,"type":"LOGIN","username":"dana_7","password":"secret1"}\n')
    first = sock.recv(4096)
    closed = sock.recv(4096)
    sock.close()
    server.terminate()
    report("version 1 gets UNSUPPORTED_VERSION; LOGIN before HELLO gets ERROR and the connection is closed",
           b"UNSUPPORTED_VERSION" in old and b"HELLO must be the first message" in first and closed == b"",
           f"{old.strip()[:60]}...")


def check_five_threads_register():
    server, port, log = helpers.start_server()
    replies = []
    barrier = threading.Barrier(5)

    def worker(i):
        sock, send, recv = hello_only(port, f"t{i}")
        barrier.wait()
        send({"type": "REGISTER", "username": "same_name", "password": f"secret{i}x"})
        reply = recv()
        replies.append(reply["type"] if reply["type"] != "ERROR" else reply["code"])
        sock.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    server.terminate()
    report("five threads register the same name at once: exactly one succeeds",
           sorted(replies) == ["REGISTERED"] + ["USERNAME_TAKEN"] * 4, f"{sorted(replies)}")


def check_no_readable_secrets():
    server, port, log = helpers.start_server()
    db_path = os.path.join(helpers.TMP, f"test_{port}.db")
    secret = "Same_Pass_42"
    for name in ("alice_secret", "bob_secret"):
        sock, send, recv = hello_only(port, "display_name")
        send({"type": "REGISTER", "username": name, "password": secret})
        recv()
        send({"type": "LOGIN", "username": name, "password": secret})
        recv()
        sock.close()
    time.sleep(0.5)
    server.terminate()
    time.sleep(0.5)
    rows = db_rows(db_path, "SELECT username_hash, salt, password_hash FROM users")
    data = b""
    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(db_path + suffix):
            data += open(db_path + suffix, "rb").read()
    log_text = open(log, encoding="utf-8").read()
    leaked = [w for w in ("alice_secret", "bob_secret", secret) if w.encode() in data or w in log_text]
    report("same password, different salt and password_hash; no username or password in the db files or server log",
           len(rows) == 2 and rows[0][1] != rows[1][1] and rows[0][2] != rows[1][2] and not leaked,
           f"hashes {rows[0][2][:8]}... and {rows[1][2][:8]}..., leaked: {leaked}")


def check_create_admin():
    config, path = helpers.make_config()
    import create_admin
    import contextlib
    import io
    answers = iter(["root_admin"])
    secrets = iter(["admin_pw1", "admin_pw1"])
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = create_admin.main(["create_admin.py", path], ask=lambda _: next(answers), ask_secret=lambda _: next(secrets))
    rows = db_rows(config["db_path"], "SELECT is_admin FROM users")
    source = open(os.path.join(helpers.ROOT, "create_admin.py"), encoding="utf-8").read()
    report("create_admin.py makes a user with is_admin = 1 and reads the password with getpass",
           code == 0 and rows == [(1,)] and "ask_secret=getpass.getpass" in source, f"{out.getvalue().strip()} rows {rows}")


HOLES_SQL = """SELECT prev_end, range_start FROM (
    SELECT range_start, LAG(range_end) OVER (ORDER BY range_start) AS prev_end
    FROM jobs WHERE target = ?)
WHERE prev_end IS NOT NULL AND range_start <> prev_end + 1"""
DOUBLE_SQL = """SELECT range_start, COUNT(*) FROM jobs
WHERE target = ?
GROUP BY range_start HAVING COUNT(*) > 1"""
NEVER = "0" * 32


def checklist_queries(db_path, target):
    return db_rows(db_path, HOLES_SQL, target), db_rows(db_path, DOUBLE_SQL, target)


def job_setup(name, jobs=30, lease=60, sessions=2):
    from job_manager import JobManager
    from user_manager import UserManager
    db, path = temp_db(name)
    users = UserManager(db)
    users.register("job_user", "secret1")
    sids = [users.login("job_user", "secret1", "127.0.0.1", i, "t", 1)[1] for i in range(sessions)]
    jm = JobManager(db, NEVER, 1000, 1000 + jobs * 10 - 1, 10, lease)
    return db, path, jm, sids


def check_done_against_reaper():
    db, path, jm, (sid, _) = job_setup("race", jobs=40, lease=0.05)
    wins = {"done": 0, "reaper": 0}
    bad = []
    for _ in range(40):
        job_id = jm.assign(sid)[1]["job_id"]
        attempts = db_rows(path, "SELECT attempts FROM jobs WHERE job_id = ?", job_id)[0][0]
        time.sleep(0.07)
        barrier = threading.Barrier(2)
        result = {}

        def finisher():
            barrier.wait()
            result["done"] = jm.done(job_id, sid)

        def reaper():
            barrier.wait()
            jm.release_expired()

        threads = [threading.Thread(target=finisher), threading.Thread(target=reaper)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        row = db_rows(path, "SELECT status, attempts FROM jobs WHERE job_id = ?", job_id)[0]
        expected = ("DONE", attempts) if result["done"] else ("WAITING", attempts + 1)
        wins["done" if result["done"] else "reaper"] += 1
        if row != expected:
            bad.append((job_id, row, expected))
    report("DONE racing the reaper on the same job: exactly one of them changes it",
           not bad, f"40 rounds: DONE won {wins['done']}, reaper won {wins['reaper']}, wrong rows {bad[:3]}")


def check_progress_updates_db():
    db, path, jm, (sid, _) = job_setup("progress", lease=5)
    job_id = jm.assign(sid)[1]["job_id"]
    before = db_rows(path, "SELECT lease_until FROM jobs WHERE job_id = ?", job_id)[0][0]
    seen_before = db_rows(path, "SELECT last_seen_at FROM sessions WHERE session_id = ?", sid)[0][0]
    time.sleep(1.1)
    ok = jm.progress(job_id, sid)
    after = db_rows(path, "SELECT lease_until FROM jobs WHERE job_id = ?", job_id)[0][0]
    seen_after = db_rows(path, "SELECT last_seen_at FROM sessions WHERE session_id = ?", sid)[0][0]
    report("PROGRESS moves lease_until forward and updates last_seen_at",
           ok and after - before >= 1 and seen_after > seen_before, f"lease_until +{after - before:.1f} s")


def check_same_user_two_sessions():
    db, path, jm, (first, second) = job_setup("twosessions")
    job_a = jm.assign(first)[1]["job_id"]
    job_b = jm.assign(second)[1]["job_id"]
    released = jm.release(first)
    rows = db_rows(path, "SELECT job_id, status, session_id FROM jobs WHERE job_id IN (?, ?) ORDER BY job_id", job_a, job_b)
    report("same user on two machines: one disconnect releases only that session's job",
           released == [job_a] and rows == [(job_a, "WAITING", None), (job_b, "ASSIGNED", second)], f"{rows}")


def check_jobs_in_db_many_clients():
    start, chunk = 1000000000, 5_000_000
    end = start + 40 * chunk - 1
    server, port, log = helpers.start_server(search_start=start, search_end=end, chunk_size=chunk, lease_seconds=3)
    db_path = os.path.join(helpers.TMP, f"test_{port}.db")
    clients = [helpers.start_client(port, f"w{i}") for i in range(3)]
    victim, _ = helpers.start_client(port, "victim", display="victim")
    silent, send_s, recv_s = helpers.raw_client(port, "silent")
    send_s({"type": "REQUEST_WORK"})
    silent_job = int(recv_s()["job_id"][4:])
    victim_job = wait_until(lambda: db_rows(
        db_path, "SELECT j.job_id FROM jobs j JOIN sessions s ON j.session_id = s.session_id "
                 "WHERE s.client_name = 'victim' AND j.status = 'ASSIGNED'"), step=0.1)
    helpers.kill_tree(victim)
    for proc, _ in clients:
        proc.wait(timeout=900)
    silent.close()
    server.terminate()
    status = db_rows(db_path, "SELECT status, COUNT(*) FROM jobs GROUP BY status")
    retried = db_rows(db_path, "SELECT job_id, attempts, status FROM jobs WHERE attempts > 0 ORDER BY job_id")
    holes, doubles = checklist_queries(db_path, NEVER)
    victim_id = victim_job[0][0] if victim_job else None
    ok = (status == [("DONE", 40)] and not holes and not doubles
          and sorted(r[0] for r in retried) == sorted({silent_id for silent_id in (silent_job, victim_id)})
          and all(r[1] == 1 for r in retried))
    report("3 clients + 1 killed + 1 silent work to the end: all 40 jobs DONE, both checklist queries empty",
           ok, f"status {status}, killed client's job {victim_id}, silent client's job {silent_job}, "
               f"retried (job_id, attempts, status): {retried}, holes {holes}, doubles {doubles}")


def check_restart_continues():
    start = 1000000000
    config, path = helpers.make_config(search_start=start, search_end=start + 999999, chunk_size=100000)
    port, db_path = config["port"], config["db_path"]
    server, log = helpers.start_server_from(path, port, "restart.log")
    first, _ = helpers.start_client(port, "before", max_jobs=3)
    first.wait(timeout=120)
    silent, send_s, recv_s = helpers.raw_client(port, "held")
    send_s({"type": "REQUEST_WORK"})
    held = recv_s()["job_id"]
    helpers.kill_tree(server)
    time.sleep(0.5)
    before = db_rows(db_path, "SELECT job_id, status, attempts FROM jobs WHERE job_id <= 4 ORDER BY job_id")
    open_sessions = db_rows(db_path, "SELECT COUNT(*) FROM sessions WHERE disconnected_at IS NULL")[0][0]
    server, log = helpers.start_server_from(path, port, "restart.log")
    after_start = db_rows(db_path, "SELECT job_id, status, attempts FROM jobs WHERE job_id <= 4 ORDER BY job_id")
    still_open = db_rows(db_path, "SELECT COUNT(*) FROM sessions WHERE disconnected_at IS NULL")[0][0]
    second, second_log = helpers.start_client(port, "after", max_jobs=1)
    second.wait(timeout=120)
    server.terminate()
    first_work = next(line for line in open(second_log, encoding="utf-8") if "'type': 'WORK'" in line)
    count = db_rows(db_path, "SELECT COUNT(*) FROM jobs")[0][0]
    print(f"   before restart: {before}, open sessions {open_sessions}")
    print(f"   after restart:  {after_start}, open sessions {still_open}")
    report("server killed after 3 jobs and restarted: continues from job 4, held job back to WAITING, sessions closed",
           held == "job-000004" and after_start[3] == (4, "WAITING", 1) and still_open == 0
           and "'job_id': 'job-000004'" in first_work and count == 10,
           f"first job after restart: job-000004, jobs in db {count} (not created twice)")


def check_client_class_and_blocked():
    import ast
    tree = ast.parse(open(os.path.join(helpers.ROOT, "client.py"), encoding="utf-8").read())
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Client")
    calls = [n.func.id for n in ast.walk(cls) if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)]
    report("the Client class has no input() or print()", "print" not in calls and "input" not in calls)

    server, port, log = helpers.start_server(chunk_size=20_000_000)
    db_path = os.path.join(helpers.TMP, f"test_{port}.db")
    sock, send, recv = helpers.raw_client(port, "wrongpw")
    sock.close()
    bad, bad_log = helpers.start_client(port, "wrongpw", register=False, password="not_it_1")
    bad.wait(timeout=60)
    good, good_log = helpers.start_client(port, "blockme")
    for _ in range(300):
        if db_rows(db_path, "SELECT COUNT(*) FROM jobs WHERE status = 'DONE'")[0][0] >= 1:
            break
        time.sleep(0.1)
    import sqlite3
    conn = sqlite3.connect(db_path, timeout=5)
    conn.execute("UPDATE users SET is_blocked = 1 WHERE username_hash = ?",
                 (__import__("hashlib").md5(b"user_blockme").hexdigest(),))
    conn.commit()
    conn.close()
    code = good.wait(timeout=120)
    gone = helpers.workers_gone()
    server.terminate()
    bad_text = open(bad_log, encoding="utf-8").read()
    good_text = open(good_log, encoding="utf-8").read()
    rate = [line for line in good_text.splitlines() if "numbers/s" in line]
    report("wrong password: the client ends with BAD_LOGIN", "Disconnected: BAD_LOGIN" in bad_text)
    report("client prints numbers per second for each job", bool(rate), rate[0].strip() if rate else "")
    report("blocked user: client prints BLOCKED, exits, and all its processes end",
           "BLOCKED: this user was blocked" in good_text and code == 0 and gone,
           f"exit {code}, pool processes left: {0 if gone else len(helpers.pool_workers())}")


def admin_setup(name, **overrides):
    from user_manager import UserManager
    config, path = helpers.make_config(**overrides)
    db = Database(config["db_path"])
    db.init_db()
    from job_manager import JobManager
    JobManager(db, config["target_hash"], config["search_start"], config["search_end"], config["chunk_size"], 60)
    users = UserManager(db)
    users.register("boss_admin", "admin_pw1", is_admin=1)
    users.register("plain_user", "plain_pw1")
    return config, path, db


def csrf_of(client):
    with client.session_transaction() as sess:
        return sess.get("csrf")


def check_admin_web():
    import admin_web
    import sqlite3
    config, path, db = admin_setup("admin")
    written = []
    import common.db as common_db
    original = common_db.Database._on_connect

    def tracing_connect(dbapi_connection, record):
        original(dbapi_connection, record)
        dbapi_connection.set_trace_callback(
            lambda sql: written.append(sql) if sql.split(" ")[0] in ("INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "REPLACE") else None)

    common_db.Database._on_connect = staticmethod(tracing_connect)
    try:
        app = admin_web.create_app(config)
    finally:
        common_db.Database._on_connect = staticmethod(original)
    app.testing = True
    client = app.test_client()

    def snapshot():
        conn = sqlite3.connect(config["db_path"])
        data = {t: conn.execute(f"SELECT * FROM {t}").fetchall() for t in ("users", "sessions", "jobs", "commands")}
        conn.close()
        return data

    before = snapshot()
    anon = client.get("/jobs")
    plain = client.post("/login", data={"username": "plain_user", "password": "plain_pw1"})
    wrong = client.post("/login", data={"username": "boss_admin", "password": "nope_nope"})
    inject = client.post("/login", data={"username": "' OR 1=1 --", "password": "' OR 1=1 --"})
    admin = client.post("/login", data={"username": "boss_admin", "password": "admin_pw1"})
    pages = {url: client.get(url) for url in ("/users", "/sessions", "/jobs", "/jobs?status=WAITING",
                                              "/jobs?status=DONE", "/commands")}
    token = csrf_of(client)
    salt = sqlite3.connect(config["db_path"]).execute("SELECT salt, password_hash FROM users").fetchone()
    no_csrf = client.post("/command", data={"command": "SET_CHUNK_SIZE", "argument": "5"})
    get_command = client.get("/command")
    sent = [client.post("/command", data={"csrf": token, "command": c, "argument": a})
            for c, a in (("BLOCK_USER", "2"), ("UNBLOCK_USER", "2"), ("SET_CHUNK_SIZE", "50000000"),
                         ("BLOCK_USER", "1"), ("SET_CHUNK_SIZE", "0"), ("BLOCK_USER", "999"), ("DROP_ALL", "1"))]
    after = snapshot()
    commands = after["commands"]
    unchanged = all(before[t] == after[t] for t in ("users", "sessions", "jobs"))
    only_commands = all(" commands " in f" {sql} " or sql.startswith("INSERT INTO commands") for sql in written)
    text = pages["/users"].get_data(as_text=True)
    report("admin web: not logged in -> login page, regular user and wrong password and injection rejected",
           anon.status_code == 302 and "/login" in anon.headers["Location"] and plain.status_code == 401
           and wrong.status_code == 401 and inject.status_code == 401 and admin.status_code == 302,
           f"anon {anon.status_code}, regular {plain.status_code}, wrong {wrong.status_code}, injection {inject.status_code}, admin {admin.status_code}")
    report("admin web: all pages load, users page shows no salt or password_hash",
           all(r.status_code == 200 for r in pages.values()) and salt[0] not in text and salt[1] not in text
           and "Checked" in pages["/jobs"].get_data(as_text=True),
           f"{ {u: r.status_code for u, r in pages.items()} }")
    report("admin web: POST without csrf -> 400, GET /command -> 405",
           no_csrf.status_code == 400 and get_command.status_code == 405)
    report("admin web: only valid commands become rows; admin, 0, unknown user and unknown command are refused",
           [(c[1], c[2]) for c in commands] == [("BLOCK_USER", 2), ("UNBLOCK_USER", 2), ("SET_CHUNK_SIZE", 50000000)],
           f"rows {[(c[1], c[2], c[5]) for c in commands]}")
    report("admin web writes ONLY to commands (tables compared + SQLite trace of every write, including login)",
           unchanged and only_commands and len(written) == 3, f"writes seen: {[w[:40] for w in written]}")


def check_server_commands():
    from sqlalchemy import insert as sa_insert
    config, path, db = admin_setup("commands", search_start=1000000000, search_end=1000999999, chunk_size=100000)
    with db.session() as s, s.begin():
        s.execute(update(Job).where(Job.range_start == 1000500000).values(status="DONE"))
    server, log = helpers.start_server_from(path, config["port"])
    sock, send, recv = helpers.raw_client(config["port"], "victim")
    send({"type": "REQUEST_WORK"})
    work = recv()
    victim_id = db_rows(config["db_path"], "SELECT user_id FROM users WHERE username_hash = ?",
                        __import__("hashlib").md5(b"user_victim").hexdigest())[0][0]
    commands = [("BLOCK_USER", victim_id), ("BLOCK_USER", 1), ("UNBLOCK_USER", victim_id),
                ("SET_CHUNK_SIZE", 0), ("SET_CHUNK_SIZE", 1), ("SET_CHUNK_SIZE", 30000)]
    with db.session() as s, s.begin():
        for command, argument in commands:
            s.execute(sa_insert(Command).values(command=command, argument=argument, created_by=1, created_at=time.time()))
    blocked_msg = recv(timeout=10)
    closed = recv(timeout=10)
    for _ in range(50):
        if not db_rows(config["db_path"], "SELECT 1 FROM commands WHERE status = 'PENDING'"):
            break
        time.sleep(0.2)
    rows = db_rows(config["db_path"], "SELECT command, argument, status, result, done_at IS NOT NULL FROM commands")
    for row in rows:
        print("   ", row)
    holes, doubles = checklist_queries(config["db_path"], config["target_hash"])
    statuses = db_rows(config["db_path"], "SELECT status, COUNT(*) FROM jobs GROUP BY status ORDER BY status")
    victim_job = db_rows(config["db_path"], "SELECT status, attempts FROM jobs WHERE range_start = ?", work["start"])
    sock.close()
    server.terminate()
    expected = ["DONE", "FAILED", "DONE", "FAILED", "FAILED", "DONE"]
    report("server runs commands: block closes the session and releases the job, admin cannot be blocked",
           [r[2] for r in rows] == expected and blocked_msg.get("code") == "BLOCKED" and closed is None
           and rows[0][3] == "closed 1 session(s), released 1 job(s)" and rows[1][3] == "an admin cannot be blocked"
           and all(r[4] for r in rows), f"client got {blocked_msg.get('code')}, then the connection closed")
    report("SET_CHUNK_SIZE: 0 and 1 refused, 30000 splits WAITING around the DONE job, no holes or doubles",
           not holes and not doubles and dict(statuses).get("DONE") == 1, f"statuses {statuses}, released job {victim_job}")


def wait_until(condition, timeout=120, step=0.3):
    end = time.time() + timeout
    while time.time() < end:
        value = condition()
        if value:
            return value
        time.sleep(step)
    return None


def check_demo_scenario():
    import admin_web
    start = 1000000000
    config, path, db = admin_setup("demo", search_start=start, search_end=start + 400_000_000 - 1,
                                   chunk_size=20_000_000, lease_seconds=60)
    dbp = config["db_path"]
    server, log = helpers.start_server_from(path, config["port"])
    app = admin_web.create_app(config)
    web = app.test_client()
    web.post("/login", data={"username": "boss_admin", "password": "admin_pw1"})
    token = csrf_of(web)
    steps = []

    def step(name, ok, detail=""):
        steps.append(bool(ok))
        print(f"   {'ok ' if ok else 'BAD'} {name}: {detail}")

    page = web.get("/sessions").get_data(as_text=True)
    statuses = db_rows(dbp, "SELECT status, COUNT(*) FROM jobs GROUP BY status")
    step("1-2 sessions page empty, all jobs WAITING", "Connected now (0)" in page and statuses == [("WAITING", 20)],
         f"{statuses}")

    clients = {n: helpers.start_client(config["port"], f"demo_{n}", display=f"client_{n}", username=f"user_{n}")
               for n in "ABCD"}
    assigned = wait_until(lambda: (lambda r: r if len(r) == 4 else None)(db_rows(
        dbp, "SELECT j.session_id, s.client_name FROM jobs j JOIN sessions s ON j.session_id = s.session_id "
             "WHERE j.status = 'ASSIGNED'")))
    page = web.get("/sessions").get_data(as_text=True)
    step("3-4 four active sessions, four ASSIGNED jobs with different session_id",
         assigned and len({r[0] for r in assigned}) == 4 and "Connected now (4)" in page,
         f"{sorted(r[1] for r in assigned or [])}")

    web.post("/command", data={"csrf": token, "command": "SET_CHUNK_SIZE", "argument": "500000"})
    chunk = wait_until(lambda: (lambda r: r if r and r[0][0] != "PENDING" else None)(
        db_rows(dbp, "SELECT status, result FROM commands WHERE command = 'SET_CHUNK_SIZE'")))
    done_before = db_rows(dbp, "SELECT COUNT(*) FROM jobs WHERE status = 'DONE'")[0][0]
    more_done = wait_until(lambda: db_rows(dbp, "SELECT COUNT(*) FROM jobs WHERE status = 'DONE'")[0][0] >= done_before + 4,
                           timeout=240)
    step("5-6 chunk_size reduced: command DONE, WAITING split, more DONE rows appear",
         chunk and chunk[0][0] == "DONE" and more_done, f"{chunk[0][1] if chunk else None}")

    c_user = db_rows(dbp, "SELECT user_id FROM users WHERE username_hash = ?",
                     __import__("hashlib").md5(b"user_C").hexdigest())[0][0]
    c_session = db_rows(dbp, "SELECT session_id FROM sessions WHERE client_name = 'client_C'")[0][0]
    c_job = wait_until(lambda: db_rows(dbp, "SELECT job_id FROM jobs WHERE session_id = ? AND status = 'ASSIGNED'", c_session))
    web.post("/command", data={"csrf": token, "command": "BLOCK_USER", "argument": str(c_user), "back": "/sessions"})
    block = wait_until(lambda: (lambda r: r if r and r[0][0] != "PENDING" else None)(
        db_rows(dbp, "SELECT status, result FROM commands WHERE command = 'BLOCK_USER'")))
    c_proc, c_log = clients["C"]
    c_code = c_proc.wait(timeout=60)
    c_text = open(c_log, encoding="utf-8").read()
    released = db_rows(dbp, "SELECT job_id, status, attempts FROM jobs WHERE attempts > 0")
    taken = wait_until(lambda: db_rows(dbp, "SELECT session_id, status FROM jobs WHERE job_id = ? AND session_id IS NOT NULL",
                                       released[0][0]) if len(released) == 1 else None, timeout=120)
    step("7 block client_C: DONE 'closed 1 session, released 1 job', client prints BLOCKED, its job back with attempts=1, another client takes it",
         block and block[0][0] == "DONE" and "closed 1 session(s), released 1 job(s)" == block[0][1]
         and "BLOCKED" in c_text and c_code == 0 and len(released) == 1 and released[0][2] == 1
         and taken and taken[0][0] != c_session,
         f"{block[0][1] if block else None}; released job {released}; then taken by session {taken[0][0] if taken else None} (client_C was {c_session})")

    time.sleep(3)
    c_closed = db_rows(dbp, "SELECT disconnected_at FROM sessions WHERE session_id = ?", c_session)[0][0]
    c_new_jobs = db_rows(dbp, "SELECT COUNT(*) FROM jobs j JOIN sessions s ON j.session_id = s.session_id "
                              "WHERE s.user_id = ? AND j.assigned_at > ?", c_user, c_closed or 0)[0][0]
    others = db_rows(dbp, "SELECT COUNT(DISTINCT j.session_id) FROM jobs j WHERE j.status = 'ASSIGNED'")[0][0]
    step("8 client_C session has disconnected_at, no new jobs for client_C, the other three keep working",
         c_closed and c_new_jobs == 0 and others == 3, f"new jobs for C: {c_new_jobs}, sessions working: {others}")

    sessions_before = db_rows(dbp, "SELECT COUNT(*) FROM sessions")[0][0]
    again, again_log = helpers.start_client(config["port"], "demo_C2", display="client_C", username="user_C", register=False)
    again.wait(timeout=60)
    sessions_after = db_rows(dbp, "SELECT COUNT(*) FROM sessions")[0][0]
    step("9 client_C logs in again: BLOCKED, no new sessions row",
         "Disconnected: BLOCKED" in open(again_log, encoding="utf-8").read() and sessions_after == sessions_before,
         f"sessions {sessions_before} -> {sessions_after}")

    web.post("/command", data={"csrf": token, "command": "UNBLOCK_USER", "argument": str(c_user)})
    wait_until(lambda: db_rows(dbp, "SELECT 1 FROM commands WHERE command = 'UNBLOCK_USER' AND status = 'DONE'"))
    back, back_log = helpers.start_client(config["port"], "demo_C3", display="client_C", username="user_C", register=False)
    new_session = wait_until(lambda: db_rows(dbp, "SELECT session_id FROM sessions WHERE client_name = 'client_C' "
                                                  "AND disconnected_at IS NULL"))
    got_job = wait_until(lambda: db_rows(dbp, "SELECT job_id FROM jobs WHERE session_id = ?", new_session[0][0])
                         if new_session else None)
    step("10 unblock client_C: LOGIN_OK, new sessions row, new jobs for the new session",
         new_session and got_job and "Logged in." in open(back_log, encoding="utf-8").read(),
         f"new session {new_session[0][0] if new_session else None}, jobs {len(got_job or [])}")

    for proc, _ in list(clients.values()) + [(back, None)]:
        helpers.kill_tree(proc)
    time.sleep(1)
    holes, doubles = checklist_queries(dbp, config["target_hash"])
    commands_page = web.get("/commands").get_data(as_text=True)
    step("11 both checklist queries return no rows; commands page shows status and result",
         not holes and not doubles and "closed 1 session(s), released 1 job(s)" in commands_page,
         f"holes {holes}, doubles {doubles}")
    server.terminate()
    report("demo scenario from checklist section 8 (4 clients, chunk change, block, unblock)", all(steps),
           f"{sum(steps)}/{len(steps)} steps")


def check_found_in_db():
    start = 1000000000
    number = start + 12_345_678
    target = __import__("hashlib").md5(str(number).encode()).hexdigest()
    server, port, log = helpers.start_server(target_hash=target, search_start=start, search_end=start + 99_999_999,
                                             chunk_size=5_000_000)
    dbp = os.path.join(helpers.TMP, f"test_{port}.db")
    clients = [helpers.start_client(port, f"find{i}") for i in range(3)]
    codes = [proc.wait(timeout=600) for proc, _ in clients]
    gone = helpers.workers_gone()
    late, send_l, recv_l = helpers.raw_client(port, "late")
    send_l({"type": "REQUEST_WORK"})
    late_reply = recv_l()
    late.close()
    server.terminate()
    found = db_rows(dbp, "SELECT status, found_number FROM jobs WHERE status = 'FOUND'")
    stops = sum("'type': 'STOP'" in open(path, encoding="utf-8").read() for _, path in clients)
    report("one client finds the number: FOUND row in the db, all 3 clients get STOP, all processes end, later REQUEST_WORK gets STOP",
           found == [("FOUND", number)] and stops == 3 and codes == [0, 0, 0] and gone and late_reply["type"] == "STOP",
           f"jobs row {found}, STOP in {stops}/3, late client got {late_reply['type']}")


def check_injection_is_data():
    server, port, log = helpers.start_server()
    dbp = os.path.join(helpers.TMP, f"test_{port}.db")
    sock, send, recv = hello_only(port)
    evil = "' OR 1=1 --"
    send({"type": "REGISTER", "username": "real_user", "password": evil})
    reg = recv()["type"]
    send({"type": "LOGIN", "username": evil, "password": evil})
    by_name = recv().get("code")
    send({"type": "LOGIN", "username": "real_user", "password": "' OR '1'='1"})
    other = recv().get("code")
    send({"type": "LOGIN", "username": "real_user", "password": evil})
    exact = recv()["type"]
    sock.close()
    server.terminate()
    tables = [r[0] for r in db_rows(dbp, "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")]
    report("' OR 1=1 -- is plain data: as a password it works only exactly, as a username it is BAD_LOGIN",
           reg == "REGISTERED" and by_name == "BAD_LOGIN" and other == "BAD_LOGIN" and exact == "LOGIN_OK"
           and tables == ["commands", "jobs", "sessions", "users"],
           f"register {reg}, login as {evil!r} -> {by_name}, other injection -> {other}, exact password -> {exact}")


def check_teacher_tests():
    import subprocess
    r = subprocess.run([sys.executable, "test_protocol.py"], cwd=helpers.ROOT, capture_output=True, text=True)
    tail = r.stderr.strip().splitlines()[-3:]
    report("python test_protocol.py ends with OK (20 tests)", r.returncode == 0 and tail[-1] == "OK"
           and "Ran 20 tests" in r.stderr, " | ".join(tail))


CHECKS = {
    "teacher": check_teacher_tests,
    "demo": check_demo_scenario,
    "found_db": check_found_in_db,
    "injection": check_injection_is_data,
    "admin_web": check_admin_web,
    "server_commands": check_server_commands,
    "client_class": check_client_class_and_blocked,
    "race": check_done_against_reaper,
    "progress_db": check_progress_updates_db,
    "two_sessions": check_same_user_two_sessions,
    "many_clients": check_jobs_in_db_many_clients,
    "restart": check_restart_continues,
    "register": check_register_and_login,
    "blocked_login": check_blocked_login,
    "version": check_version_and_order,
    "five": check_five_threads_register,
    "secrets": check_no_readable_secrets,
    "create_admin": check_create_admin,
    "trace": check_trace_real_sql,
    "ddl": check_ddl,
    "pragmas": check_pragmas,
    "begin_log": check_begin_immediate_log,
    "writers": check_second_writer_waits,
    "defaults": check_defaults,
    "rejections": check_rejections,
}

if __name__ == "__main__":
    names = sys.argv[1:] or list(CHECKS)
    for name in names:
        CHECKS[name]()
    print(f"\n{sum(ok for _, ok in RESULTS)}/{len(RESULTS)} passed, temp files in {helpers.TMP}")
