import hashlib
import time

from sqlalchemy import delete, func, insert, select, update

from models import Job, User, UserSession

WAITING = "WAITING"
ASSIGNED = "ASSIGNED"
DONE = "DONE"
FOUND = "FOUND"
MAX_NEW_JOBS = 100_000


class ChunkSizeError(Exception):
    pass


class JobManager:
    def __init__(self, db, target_hash, search_start, search_end, chunk_size, lease_seconds):
        self.db = db
        self.target_hash = target_hash
        self.search_start = search_start
        self.search_end = search_end
        self.lease_seconds = lease_seconds
        self.created = self._create_missing_jobs(chunk_size)
        self.recovered = self._recover()

    def _create_missing_jobs(self, chunk_size):
        with self.db.immediate() as s, s.begin():
            exists = s.execute(select(Job.job_id).where(Job.target == self.target_hash).limit(1)).first()
            if exists:
                return 0
            rows = []
            start = self.search_start
            while start <= self.search_end:
                end = min(start + chunk_size - 1, self.search_end)
                rows.append({"target": self.target_hash, "range_start": start, "range_end": end})
                start = end + 1
            s.execute(insert(Job), rows)
            return len(rows)

    def _recover(self):
        with self.db.session() as s, s.begin():
            return s.execute(
                update(Job)
                .where(Job.target == self.target_hash, Job.status == ASSIGNED)
                .values(status=WAITING, session_id=None, lease_until=None, attempts=Job.attempts + 1)
            ).rowcount

    def _touch(self, s, session_id, now):
        s.execute(update(UserSession).where(UserSession.session_id == session_id).values(last_seen_at=now))

    def assign(self, owner):
        now = time.time()
        with self.db.immediate() as s, s.begin():
            found_number = s.execute(
                select(Job.found_number).where(Job.target == self.target_hash, Job.status == FOUND).limit(1)
            ).scalar()
            if found_number is not None:
                return "STOP", found_number

            blocked = s.execute(
                select(User.is_blocked).join(UserSession, UserSession.user_id == User.user_id)
                .where(UserSession.session_id == owner)
            ).scalar()
            if blocked != 0:
                return "BLOCKED", None

            job = s.execute(
                select(Job.job_id, Job.range_start, Job.range_end)
                .where(Job.target == self.target_hash, Job.status == WAITING)
                .order_by(Job.range_start).limit(1)
            ).first()
            if job is not None:
                changed = s.execute(
                    update(Job).where(Job.job_id == job.job_id, Job.status == WAITING)
                    .values(status=ASSIGNED, session_id=owner, assigned_at=now, lease_until=now + self.lease_seconds)
                ).rowcount
                if changed == 1:
                    self._touch(s, owner, now)
                    return "WORK", {"job_id": job.job_id, "start": job.range_start, "end": job.range_end}

            assigned = s.execute(
                select(Job.job_id).where(Job.target == self.target_hash, Job.status == ASSIGNED).limit(1)
            ).first()
            if assigned is not None:
                return "WAIT", None
            return "NO_MORE_WORK", None

    def _held(self, job_id, owner):
        return (Job.job_id == job_id, Job.session_id == owner, Job.status == ASSIGNED)

    def progress(self, job_id, owner):
        now = time.time()
        with self.db.session() as s, s.begin():
            changed = s.execute(
                update(Job).where(*self._held(job_id, owner)).values(lease_until=now + self.lease_seconds)
            ).rowcount
            self._touch(s, owner, now)
            return changed == 1

    def release(self, owner):
        with self.db.session() as s, s.begin():
            return list(s.execute(
                update(Job).where(Job.session_id == owner, Job.status == ASSIGNED)
                .values(status=WAITING, session_id=None, lease_until=None, attempts=Job.attempts + 1)
                .returning(Job.job_id)
            ).scalars())

    def release_expired(self):
        now = time.time()
        with self.db.immediate() as s, s.begin():
            expired = s.execute(
                select(Job.job_id, Job.session_id)
                .where(Job.target == self.target_hash, Job.status == ASSIGNED, Job.lease_until < now)
            ).all()
            released = []
            for job_id, owner in expired:
                changed = s.execute(
                    update(Job).where(*self._held(job_id, owner), Job.lease_until < now)
                    .values(status=WAITING, session_id=None, lease_until=None, attempts=Job.attempts + 1)
                ).rowcount
                if changed == 1:
                    released.append((job_id, owner))
            return released

    def done(self, job_id, owner):
        now = time.time()
        with self.db.session() as s, s.begin():
            changed = s.execute(
                update(Job).where(*self._held(job_id, owner)).values(status=DONE, finished_at=now, lease_until=None)
            ).rowcount
            self._touch(s, owner, now)
            return changed == 1

    def found(self, job_id, owner, number):
        now = time.time()
        with self.db.immediate() as s, s.begin():
            job = s.execute(select(Job.range_start, Job.range_end).where(*self._held(job_id, owner))).first()
            if job is None:
                return "UNKNOWN_JOB"
            if not job.range_start <= number <= job.range_end:
                return "INVALID_RESULT"
            if hashlib.md5(str(number).encode("utf-8")).hexdigest() != self.target_hash:
                return "INVALID_RESULT"
            changed = s.execute(
                update(Job).where(*self._held(job_id, owner))
                .values(status=FOUND, found_number=number, finished_at=now, lease_until=None)
            ).rowcount
            self._touch(s, owner, now)
            return "OK" if changed == 1 else "UNKNOWN_JOB"

    def counts(self):
        with self.db.session() as s:
            rows = s.execute(
                select(Job.status, func.count()).where(Job.target == self.target_hash).group_by(Job.status)
            ).all()
        result = {WAITING: 0, ASSIGNED: 0, DONE: 0, FOUND: 0}
        result.update(dict(rows))
        return result

    def set_chunk_size(self, chunk_size):
        if chunk_size < 1:
            raise ChunkSizeError("chunk size must be a positive number")
        with self.db.immediate() as s, s.begin():
            waiting = s.execute(
                select(Job.range_start, Job.range_end)
                .where(Job.target == self.target_hash, Job.status == WAITING).order_by(Job.range_start)
            ).all()
            runs = []
            for start, end in waiting:
                if runs and runs[-1][1] + 1 == start:
                    runs[-1][1] = end
                else:
                    runs.append([start, end])
            new_count = sum((end - start) // chunk_size + 1 for start, end in runs)
            if new_count > MAX_NEW_JOBS:
                raise ChunkSizeError(f"chunk size {chunk_size} would create {new_count} jobs (limit {MAX_NEW_JOBS})")

            deleted = s.execute(
                delete(Job).where(Job.target == self.target_hash, Job.status == WAITING)
            ).rowcount
            if deleted != len(waiting):
                raise ChunkSizeError("waiting jobs changed during the update")
            rows = []
            for start, end in runs:
                while start <= end:
                    part_end = min(start + chunk_size - 1, end)
                    rows.append({"target": self.target_hash, "range_start": start, "range_end": part_end})
                    start = part_end + 1
            if rows:
                s.execute(insert(Job), rows)

            ranges = s.execute(
                select(Job.range_start, Job.range_end).where(Job.target == self.target_hash).order_by(Job.range_start)
            ).all()
            expected = self.search_start
            for start, end in ranges:
                if start != expected:
                    raise ChunkSizeError(f"hole or overlap at {expected}, nothing was changed")
                expected = end + 1
            if expected != self.search_end + 1:
                raise ChunkSizeError("the ranges do not reach search_end, nothing was changed")
        return f"{len(waiting)} waiting jobs ({len(runs)} runs) became {len(rows)} jobs of up to {chunk_size:,}"
