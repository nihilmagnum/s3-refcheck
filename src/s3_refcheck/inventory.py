from __future__ import annotations

import sqlite3
from collections.abc import AsyncIterator, Callable, Iterable, Iterator
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from .plan import CleanupPlan, Finding, StoredObject
from .worker import Worker


class Inventory:
    def __init__(self, path: Path) -> None:
        self._path = path

    @classmethod
    @contextmanager
    def temporary(cls) -> Iterator[Inventory]:
        with TemporaryDirectory(prefix="s3-refcheck-") as directory:
            yield cls(Path(directory) / "inventory.sqlite")

    def load_objects(self, objects: Iterable[StoredObject], cutoff: datetime) -> None:
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("""
                CREATE TABLE inventory (
                    key TEXT PRIMARY KEY, size INTEGER, etag TEXT, modified TEXT, kind TEXT
                ) WITHOUT ROWID
            """)
            db.executemany(
                "INSERT INTO inventory (key, size, etag, modified, kind) VALUES (?, ?, ?, ?, ?)",
                (
                    (
                        obj.key,
                        obj.size,
                        obj.etag,
                        obj.modified.isoformat(),
                        obj.unreferenced_kind(cutoff),
                    )
                    for obj in objects
                ),
            )

    def load_references(self, keys: Iterable[str]) -> None:
        with closing(sqlite3.connect(self._path)) as db, db:
            db.executemany(
                "INSERT INTO inventory (key, kind) VALUES (?, 'missing') "
                "ON CONFLICT(key) DO UPDATE SET kind = NULL WHERE size IS NOT NULL",
                ((key,) for key in keys),
            )

    def review(
        self,
        plan: CleanupPlan,
        *,
        on_finding: Callable[[Finding], None] | None,
        check_cancelled: Callable[[], None],
    ) -> None:
        with closing(sqlite3.connect(self._path)) as db:
            rows = db.execute("SELECT key, size, etag, modified, kind FROM inventory ORDER BY key")
            for key, size, etag, modified, kind in rows:
                check_cancelled()
                if kind is None:
                    plan.record_match()
                    continue
                if kind == "missing":
                    finding = plan.record_missing(key)
                else:
                    finding = plan.record_unreferenced(
                        key=key, size=size, kind=kind, etag=etag, modified=modified
                    )
                if on_finding is not None:
                    on_finding(finding)

    async def batches(self, worker: Worker) -> AsyncIterator[dict[str, str]]:
        after = None
        while batch := await worker.run(self._deletion_batch, after):
            yield batch
            after = next(reversed(batch))

    def _deletion_batch(self, after: str | None) -> dict[str, str]:
        query = "SELECT key, etag FROM inventory WHERE kind = 'orphan'"
        if after is not None:
            query += " AND key > ?"
        query += " ORDER BY key LIMIT 1000"
        with closing(sqlite3.connect(self._path)) as db:
            return dict(db.execute(query, () if after is None else (after,)))
