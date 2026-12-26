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


CHECKS = {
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
