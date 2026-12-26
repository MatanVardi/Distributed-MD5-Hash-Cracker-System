import time

from sqlalchemy import insert, select, update
from sqlalchemy.exc import IntegrityError

import protocol as p
from common.passwords import md5_hex, new_password_hash, password_matches, valid_password, valid_username
from models import User, UserSession


class UserManager:
    def __init__(self, db):
        self.db = db

    def register(self, username, password, is_admin=0):
        if not valid_username(username):
            return p.INVALID_USERNAME
        if not valid_password(password):
            return p.WEAK_PASSWORD
        salt, password_hash = new_password_hash(password)
        try:
            with self.db.session() as s, s.begin():
                s.execute(insert(User).values(
                    username_hash=md5_hex(username), salt=salt, password_hash=password_hash,
                    is_admin=is_admin, created_at=time.time(),
                ))
        except IntegrityError:
            return p.USERNAME_TAKEN
        return "OK"

    def _check(self, s, username, password):
        user = s.execute(select(User).where(User.username_hash == md5_hex(username))).scalar_one_or_none()
        if user is None or not password_matches(user.salt, user.password_hash, password):
            return None
        return user

    def login(self, username, password, ip, port, client_name, processes):
        now = time.time()
        with self.db.immediate() as s, s.begin():
            user = self._check(s, username, password)
            if user is None:
                return p.BAD_LOGIN, None
            if user.is_blocked:
                return p.BLOCKED, None
            session_id = s.execute(insert(UserSession).values(
                user_id=user.user_id, ip=ip, port=port, client_name=client_name, processes=processes,
                connected_at=now, last_seen_at=now,
            )).inserted_primary_key[0]
            s.execute(update(User).where(User.user_id == user.user_id).values(last_login_at=now))
        return "OK", session_id

    def admin_id(self, username, password):
        with self.db.session() as s:
            user = self._check(s, username, password)
        if user is None or user.is_admin != 1:
            return None
        return user.user_id

    def close_session(self, session_id):
        with self.db.session() as s, s.begin():
            s.execute(update(UserSession)
                      .where(UserSession.session_id == session_id, UserSession.disconnected_at.is_(None))
                      .values(disconnected_at=time.time()))

    def close_open_sessions(self):
        with self.db.session() as s, s.begin():
            return s.execute(update(UserSession).where(UserSession.disconnected_at.is_(None))
                             .values(disconnected_at=time.time())).rowcount

    def set_blocked(self, user_id, blocked):
        with self.db.immediate() as s, s.begin():
            user = s.execute(select(User.is_admin).where(User.user_id == user_id)).first()
            if user is None:
                return "no such user"
            if blocked and user.is_admin == 1:
                return "an admin cannot be blocked"
            s.execute(update(User).where(User.user_id == user_id).values(is_blocked=1 if blocked else 0))
        return "OK"

    def active_sessions(self, user_id):
        with self.db.session() as s:
            return list(s.execute(
                select(UserSession.session_id)
                .where(UserSession.user_id == user_id, UserSession.disconnected_at.is_(None))
            ).scalars())
