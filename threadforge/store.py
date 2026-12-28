"""Single-controller durable state using SQLite, with atomic snapshots.

This is deliberately not a distributed database lock: one controller owns a
database. Workers communicate with that controller over HTTP.
"""
from contextlib import contextmanager
import json
import sqlite3
from pathlib import Path


class JobStore:
    def __init__(self, path):
        self.path = str(Path(path).expanduser())
        with self.connect() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS scheduler_state "
                "(id INTEGER PRIMARY KEY CHECK(id=1), jobs TEXT NOT NULL)"
            )

    @contextmanager
    def connect(self):
        connection = sqlite3.connect(self.path, timeout=5)
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def load(self):
        with self.connect() as connection:
            row = connection.execute("SELECT jobs FROM scheduler_state WHERE id=1").fetchone()
        return json.loads(row[0]) if row else {}

    def save(self, jobs):
        body = json.dumps(jobs, ensure_ascii=False, allow_nan=False)
        with self.connect() as connection:
            connection.execute(
                "INSERT INTO scheduler_state(id,jobs) VALUES(1,?) "
                "ON CONFLICT(id) DO UPDATE SET jobs=excluded.jobs", (body,)
            )
