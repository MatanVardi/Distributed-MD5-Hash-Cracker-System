import hashlib
import threading
import time

WAITING = "WAITING"
ASSIGNED = "ASSIGNED"
DONE = "DONE"
FOUND = "FOUND"


class JobManager:
    def __init__(self, target_hash, search_start, search_end, chunk_size, lease_seconds):
        self.target_hash = target_hash
        self.lease_seconds = lease_seconds
        self._lock = threading.Lock()
        self._jobs = {}
        self._found_number = None

        job_id = 1
        start = search_start
        while start <= search_end:
            end = min(start + chunk_size - 1, search_end)
            self._jobs[job_id] = {
                "start": start,
                "end": end,
                "status": WAITING,
                "owner": None,
                "lease_until": None,
                "attempts": 0,
            }
            job_id += 1
            start = end + 1

    def assign(self, owner):
        with self._lock:
            if self._found_number is not None:
                return "STOP", self._found_number

            for job_id, job in self._jobs.items():
                if job["status"] == WAITING:
                    job["status"] = ASSIGNED
                    job["owner"] = owner
                    job["lease_until"] = time.time() + self.lease_seconds
                    return "WORK", {"job_id": job_id, "start": job["start"], "end": job["end"]}

            return "NO_MORE_WORK", None

    def _held_by(self, job_id, owner):
        job = self._jobs.get(job_id)
        if job is None or job["status"] != ASSIGNED or job["owner"] != owner:
            return None
        return job

    def done(self, job_id, owner):
        with self._lock:
            job = self._held_by(job_id, owner)
            if job is None:
                return False
            job["status"] = DONE
            job["owner"] = None
            return True

    def found(self, job_id, owner, number):
        with self._lock:
            job = self._held_by(job_id, owner)
            if job is None:
                return "UNKNOWN_JOB"
            if not job["start"] <= number <= job["end"]:
                return "INVALID_RESULT"
            if hashlib.md5(str(number).encode("utf-8")).hexdigest() != self.target_hash:
                return "INVALID_RESULT"
            job["status"] = FOUND
            self._found_number = number
            return "OK"

    def counts(self):
        with self._lock:
            result = {WAITING: 0, ASSIGNED: 0, DONE: 0, FOUND: 0}
            for job in self._jobs.values():
                result[job["status"]] += 1
            return result
