from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

import models
from common.base import Base

BEGIN_STATEMENTS = {"deferred": "BEGIN", "immediate": "BEGIN IMMEDIATE"}


class Database:
    def __init__(self, db_path, echo=False):
        self.engine = create_engine(
            f"sqlite:///{db_path}",
            connect_args={"timeout": 5},
            poolclass=NullPool,
            echo=echo,
        )
        event.listen(self.engine, "connect", self._on_connect)
        event.listen(self.engine, "begin", self._on_begin)
        self._sessions = sessionmaker(self.engine.execution_options(begin="deferred"), expire_on_commit=False)
        self._immediate = sessionmaker(self.engine.execution_options(begin="immediate"), expire_on_commit=False)

    @staticmethod
    def _on_connect(dbapi_connection, connection_record):
        dbapi_connection.isolation_level = None
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys = ON")
        cursor.close()

    @staticmethod
    def _on_begin(connection):
        mode = connection.get_execution_options().get("begin", "deferred")
        connection.exec_driver_sql(BEGIN_STATEMENTS[mode])

    def init_db(self):
        raw = self.engine.raw_connection()
        try:
            mode = raw.cursor().execute("PRAGMA journal_mode = WAL").fetchone()[0]
        finally:
            raw.close()
        if mode != "wal":
            raise RuntimeError(f"could not turn on WAL, journal_mode is {mode}")
        Base.metadata.create_all(self.engine)

    def session(self):
        return self._sessions()

    def immediate(self):
        return self._immediate()
