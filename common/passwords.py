import hashlib
import hmac
import os
import re

USERNAME_PATTERN = re.compile(r"[A-Za-z0-9_]{3,20}")
MIN_PASSWORD_LENGTH = 6


def md5_hex(text):
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def valid_username(username):
    return USERNAME_PATTERN.fullmatch(username) is not None


def valid_password(password):
    return len(password) >= MIN_PASSWORD_LENGTH


def new_password_hash(password):
    salt = os.urandom(16).hex()
    return salt, md5_hex(salt + password)


def password_matches(salt, password_hash, password):
    return hmac.compare_digest(md5_hex(salt + password), password_hash)
