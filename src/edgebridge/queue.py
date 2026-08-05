from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Iterator, Mapping


class DurableQueue:
    def __init__(self, path: str | Path = "edgebridge.sqlite") -> None:
        self.connection = sqlite3.connect(str(path))
        self.connection.execute("PRAGMA journal_mode = WAL")
        self.connection.execute(
            """CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY,
                payload_json TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            )"""
        )

    def enqueue(self, payload: Mapping[str, object]) -> int:
        with self.connection:
            cursor = self.connection.execute(
                "INSERT INTO outbox(payload_json) VALUES (?)",
                (json.dumps(payload, sort_keys=True, separators=(",", ":")),),
            )
        return int(cursor.lastrowid)

    def pending(self, limit: int = 100) -> Iterator[tuple[int, dict[str, object]]]:
        rows = self.connection.execute(
            "SELECT id, payload_json FROM outbox ORDER BY id LIMIT ?", (limit,)
        ).fetchall()
        for item_id, payload in rows:
            yield item_id, json.loads(payload)

    def acknowledge(self, item_id: int) -> None:
        with self.connection:
            self.connection.execute("DELETE FROM outbox WHERE id = ?", (item_id,))

    def fail(self, item_id: int, error: str) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE outbox SET attempts = attempts + 1, last_error = ? WHERE id = ?",
                (error[:500], item_id),
            )

    def count(self) -> int:
        return int(self.connection.execute("SELECT COUNT(*) FROM outbox").fetchone()[0])

