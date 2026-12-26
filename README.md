# Distributed MD5 search

A server hands out ranges of 10-digit numbers to clients over TCP. Each client splits its range between
several processes and looks for the number whose MD5 equals the target hash. Users register and log in,
the search state lives in SQLite, and an admin web interface in Flask shows and controls everything.

Python 3.11. Class protocol version 2 (JSON Lines over TCP). Default port 50505.

## Setup

    python -m venv .venv
    .venv\Scripts\activate
    pip install -r requirements.txt

## Files

| File | Role |
|---|---|
| `protocol.py` | The whole protocol (teacher's skeleton, filled in): building, checking, sending and receiving messages. |
| `test_protocol.py` | The teacher's tests for `protocol.py`. Not changed. |
| `protocol_v1.py` | The old version 1 protocol from Parts A and B, kept for reference only. Nothing imports it. |
| `server.py` | Socket server: a thread per client, the reaper thread and the commands thread. |
| `job_manager.py` | `JobManager`: every job operation, in the `jobs` table. |
| `user_manager.py` | `UserManager`: register, login, sessions, block and unblock. |
| `client.py` | Client: asks for the address and the user, keeps one process pool, a listener thread and PROGRESS. |
| `admin_web.py`, `templates/` | Flask admin interface, run as a separate process. It writes only to `commands`. |
| `create_admin.py` | Creates the first admin user. |
| `server_config.json` | Server settings. |
| `common/` | `db.py` (the only engine setup), `config.py`, `passwords.py`, `log.py`, `base.py` |
| `models/` | SQLAlchemy models: `User`, `UserSession`, `Job`, `Command` |
| `timing.py` | Measures numbers per second and recommends a `chunk_size`. |
| `tests/` | Automatic checks for Parts B and C. They use temporary databases. |
| `NOTES.md` | Work notes in Hebrew: what was built, why, and the problems found. |

## Configuration (`server_config.json`)

| Key | Meaning |
|---|---|
| `host`, `port` | Address the socket server listens on |
| `admin_port` | Port of the admin web interface |
| `db_path` | SQLite file |
| `target_hash` | The MD5 we search for |
| `search_start`, `search_end` | The whole range, both ends included |
| `chunk_size` | Numbers per job when jobs are first created |
| `lease_seconds` | How long a client may hold a job without PROGRESS |

Nothing of this is written in the code. Another file can be given: `python server.py other.json`.
Choose `chunk_size` with `python timing.py`, so that one job takes several seconds.
The small Part A experiments need `chunk_size` 100000.

## How to run

    python create_admin.py          (once: asks for the admin's username and password)
    python server.py                (prints its IP addresses and port)
    python admin_web.py             (then open http://<server-ip>:8080)
    python client.py                (asks for IP, port, display name, register or not, username, password)
    python client.py 192.168.1.20 50505

Press Enter at the IP and port questions for 127.0.0.1 and 50505.
`ADMIN_SECRET_KEY` (environment variable) sets the Flask secret key. Without it, a random key is made at startup.

## Tests

    python test_protocol.py         (the teacher's 20 tests)
    cd tests
    python part_b_checks.py         (threads, locks, leases, WAIT, STOP, client processes)
    python part_c_checks.py         (database, login, jobs, recovery, admin, demo scenario)

A single check can be run by name, for example `python part_c_checks.py demo`.

## Known vulnerabilities

- The password travels over the network as plain text until the encryption stage. Wireshark shows it.
- MD5 with a salt is too fast for passwords: a stolen database lets an attacker try many passwords quickly
  against weak ones. The assignment requires MD5 for now.
- The admin interface uses plain HTTP, so its session cookie can also be sniffed on the network.
