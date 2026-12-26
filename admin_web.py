import functools
import hmac
import os
import secrets
import sys
import time
from datetime import datetime

from flask import Flask, abort, flash, redirect, render_template, request, session, url_for
from sqlalchemy import func, insert, select

from common.config import load_config
from common.db import Database
from models import Command, Job, User, UserSession
from user_manager import UserManager

DEFAULT_CONFIG = "server_config.json"
STATUSES = ["WAITING", "ASSIGNED", "DONE", "FOUND"]
COMMANDS = ["BLOCK_USER", "UNBLOCK_USER", "SET_CHUNK_SIZE"]
JOB_ROWS = 200


def create_app(config):
    app = Flask(__name__)
    app.secret_key = os.environ.get("ADMIN_SECRET_KEY") or secrets.token_hex(32)
    db = Database(config["db_path"])
    users = UserManager(db)
    target = config["target_hash"]
    total_numbers = config["search_end"] - config["search_start"] + 1

    @app.template_filter("when")
    def when(value):
        return datetime.fromtimestamp(value).strftime("%Y-%m-%d %H:%M:%S") if value else ""

    def admin_required(view):
        @functools.wraps(view)
        def wrapper(*args, **kwargs):
            user_id = session.get("user_id")
            if user_id is None:
                return redirect(url_for("login"))
            with db.session() as s:
                is_admin = s.execute(select(User.is_admin).where(User.user_id == user_id)).scalar()
            if is_admin != 1:
                session.clear()
                return redirect(url_for("login"))
            if request.method == "POST" and not hmac.compare_digest(
                    request.form.get("csrf", ""), session.get("csrf", "")):
                abort(400)
            return view(*args, **kwargs)
        return wrapper

    @app.context_processor
    def summary():
        if session.get("user_id") is None:
            return {}
        with db.session() as s:
            counts = dict(s.execute(
                select(Job.status, func.count()).where(Job.target == target).group_by(Job.status)
            ).all())
            checked = s.execute(
                select(func.coalesce(func.sum(Job.range_end - Job.range_start + 1), 0))
                .where(Job.target == target, Job.status.in_(["DONE", "FOUND"]))
            ).scalar()
        return {
            "counts": {status: counts.get(status, 0) for status in STATUSES},
            "percent": 100 * checked / total_numbers,
            "csrf": session.get("csrf"),
        }

    @app.route("/login", methods=["GET", "POST"])
    def login():
        if request.method == "POST":
            user_id = users.admin_id(request.form.get("username", ""), request.form.get("password", ""))
            if user_id is None:
                flash("Wrong username or password, or not an admin.")
                return render_template("login.html"), 401
            session.clear()
            session["user_id"] = user_id
            session["csrf"] = secrets.token_hex(16)
            return redirect(url_for("jobs"))
        return render_template("login.html")

    @app.post("/logout")
    def logout():
        session.clear()
        return redirect(url_for("login"))

    @app.route("/")
    @admin_required
    def home():
        return redirect(url_for("jobs"))

    @app.route("/users")
    @admin_required
    def users_page():
        with db.session() as s:
            rows = s.execute(
                select(User.user_id, User.is_admin, User.is_blocked, User.created_at, User.last_login_at)
                .order_by(User.user_id)
            ).all()
        return render_template("users.html", rows=rows)

    @app.route("/sessions")
    @admin_required
    def sessions_page():
        with db.session() as s:
            columns = (UserSession.session_id, UserSession.user_id, UserSession.client_name, UserSession.ip,
                       UserSession.port, UserSession.processes, UserSession.connected_at,
                       UserSession.last_seen_at, UserSession.disconnected_at, User.is_admin, User.is_blocked)
            active = s.execute(
                select(*columns).join(User, User.user_id == UserSession.user_id)
                .where(UserSession.disconnected_at.is_(None)).order_by(UserSession.session_id)
            ).all()
            closed = s.execute(
                select(*columns).join(User, User.user_id == UserSession.user_id)
                .where(UserSession.disconnected_at.is_not(None))
                .order_by(UserSession.session_id.desc()).limit(50)
            ).all()
        return render_template("sessions.html", active=active, closed=closed)

    @app.route("/jobs")
    @admin_required
    def jobs():
        status = request.args.get("status", "")
        query = select(Job).where(Job.target == target)
        count_query = select(func.count()).select_from(Job).where(Job.target == target)
        if status in STATUSES:
            query = query.where(Job.status == status)
            count_query = count_query.where(Job.status == status)
        with db.session() as s:
            rows = s.execute(query.order_by(Job.range_start).limit(JOB_ROWS)).scalars().all()
            total = s.execute(count_query).scalar()
        return render_template("jobs.html", rows=rows, status=status, statuses=STATUSES, total=total,
                               limit=JOB_ROWS)

    @app.route("/commands")
    @admin_required
    def commands():
        with db.session() as s:
            rows = s.execute(select(Command).order_by(Command.command_id.desc()).limit(100)).scalars().all()
        return render_template("commands.html", rows=rows)

    @app.post("/command")
    @admin_required
    def add_command():
        command = request.form.get("command", "")
        try:
            argument = int(request.form.get("argument", ""))
        except ValueError:
            argument = None
        back = request.form.get("back") or url_for("commands")
        if not back.startswith("/"):
            back = url_for("commands")
        if command not in COMMANDS or argument is None:
            flash("Bad command.")
            return redirect(back)
        if command == "SET_CHUNK_SIZE" and argument < 1:
            flash("Chunk size must be a positive number.")
            return redirect(back)
        if command in ("BLOCK_USER", "UNBLOCK_USER"):
            with db.session() as s:
                is_admin = s.execute(select(User.is_admin).where(User.user_id == argument)).scalar()
            if is_admin is None:
                flash(f"No user {argument}.")
                return redirect(back)
            if command == "BLOCK_USER" and is_admin == 1:
                flash("An admin cannot be blocked.")
                return redirect(back)
        with db.session() as s, s.begin():
            s.execute(insert(Command).values(command=command, argument=argument,
                                             created_by=session["user_id"], created_at=time.time()))
        flash(f"{command} {argument} was sent to the server.")
        return redirect(url_for("commands"))

    return app


if __name__ == "__main__":
    config = load_config(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_CONFIG)
    create_app(config).run(host=config["host"], port=config["admin_port"], threaded=True)
