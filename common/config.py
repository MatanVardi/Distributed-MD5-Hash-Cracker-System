import json

CONFIG_KEYS = {
    "host": str,
    "port": int,
    "admin_port": int,
    "db_path": str,
    "target_hash": str,
    "search_start": int,
    "search_end": int,
    "chunk_size": int,
    "lease_seconds": int,
}


def load_config(path):
    with open(path, encoding="utf-8") as f:
        config = json.load(f)
    for key, key_type in CONFIG_KEYS.items():
        if type(config.get(key)) is not key_type:
            raise ValueError(f"{path}: '{key}' is missing or is not {key_type.__name__}")
    if config["search_end"] < config["search_start"] or config["chunk_size"] < 1 or config["lease_seconds"] < 1:
        raise ValueError(f"{path}: bad search range, chunk_size or lease_seconds")
    return config
