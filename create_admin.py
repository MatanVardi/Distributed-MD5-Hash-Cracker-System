import getpass
import sys

import protocol as p
from common.config import load_config
from common.db import Database
from user_manager import UserManager

DEFAULT_CONFIG = "server_config.json"

MESSAGES = {
    "OK": "Admin user created.",
    p.INVALID_USERNAME: "Username must be 3-20 English letters, digits or _.",
    p.WEAK_PASSWORD: "Password must be at least 6 characters.",
    p.USERNAME_TAKEN: "This username already exists.",
}


def main(argv, ask=input, ask_secret=getpass.getpass):
    config = load_config(argv[1] if len(argv) > 1 else DEFAULT_CONFIG)
    db = Database(config["db_path"])
    db.init_db()
    username = ask("Admin username: ").strip()
    password = ask_secret("Admin password: ")
    if password != ask_secret("Repeat password: "):
        print("The passwords are different.")
        return 1
    result = UserManager(db).register(username, password, is_admin=1)
    print(MESSAGES[result])
    return 0 if result == "OK" else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
