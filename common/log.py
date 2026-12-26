import threading

SECRET_FIELDS = ("username", "password")

_print_lock = threading.Lock()


def log(text):
    with _print_lock:
        print(text, flush=True)


def describe(msg):
    shown = {key: ("***" if key in SECRET_FIELDS else value) for key, value in msg.items()}
    return repr(shown)
