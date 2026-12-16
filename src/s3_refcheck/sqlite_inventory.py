from __future__ import annotations

import sqlite3
from collections.abc import AsyncIterator, Generator, Iterable, Iterator
from contextlib import ExitStack, asynccontextmanager, closing, contextmanager
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from .errors import CleanupError, StorageError
from .inventory import Inventory, InventoryEntry, MissingObject
from .plan import StoredObject, UnreferencedObject
from .worker import Worker


class SQLiteInventory(Inventory):
    def __init__(self, cursor: sqlite3.Cursor) -> None:
        self._cursor = cursor

    @classmethod
    @asynccontextmanager
    async def temporary(cls, directory: Path) -> AsyncIterator[SQLiteInventory]:
        worker = Worker()
        files = ExitStack()

        def create() -> sqlite3.Cursor:
            try:
                location = files.enter_context(
                    TemporaryDirectory(prefix="s3-refcheck-", dir=directory.absolute())
                )
            except OSError as error:
                raise CleanupError(
                    f"Cannot create temporary inventory in {directory}: {error.strerror}"
                ) from error
            # Вызовы одной сверки последовательны, но пул может сменить поток между ними.
            with cls._translate_errors():
                db = sqlite3.connect(Path(location) / "inventory.sqlite", check_same_thread=False)
                files.enter_context(closing(db))
                return files.enter_context(closing(db.cursor()))

        def close() -> None:
            try:
                files.close()
            except (OSError, sqlite3.Error) as error:
                raise CleanupError(f"Cannot close temporary inventory: {error}") from error

        try:
            yield cls(await worker.run(create))
        finally:
            await worker.run_to_completion(close)

    def load_objects(self, objects: Iterable[StoredObject], cutoff: datetime) -> None:
        with self._translate_errors():
            self._cursor.execute("""
                CREATE TABLE inventory (
                    key TEXT PRIMARY KEY, size INTEGER, etag TEXT, modified TEXT, kind TEXT
                ) WITHOUT ROWID
            """)
            try:
                self._cursor.executemany(
                    "INSERT INTO inventory (key, size, etag, modified, kind) "
                    "VALUES (?, ?, ?, ?, ?)",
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
            except sqlite3.IntegrityError as error:
                raise StorageError("Duplicate object key in S3 listing") from error

    def mark_referenced(self, keys: Iterable[str]) -> None:
        with self._translate_errors():
            self._cursor.executemany(
                "INSERT INTO inventory (key, kind) VALUES (?, 'missing') "
                "ON CONFLICT(key) DO UPDATE SET kind = NULL WHERE size IS NOT NULL",
                ((key,) for key in keys),
            )

    async def batches(self, worker: Worker) -> AsyncIterator[dict[str, str]]:
        with self._translate_errors():
            rows = await worker.run(
                self._cursor.execute,
                "SELECT key, etag FROM inventory WHERE kind = 'orphan' ORDER BY key",
            )
            while batch := await worker.run(rows.fetchmany, self.BATCH_SIZE):
                yield dict(batch)

    def _entries(self) -> Generator[InventoryEntry]:
        with self._translate_errors():
            rows = self._cursor.execute(
                "SELECT key, size, etag, modified, kind FROM inventory ORDER BY key"
            )
            for key, size, etag, modified, kind in rows:
                if kind is None:
                    yield None
                elif kind == "missing":
                    yield MissingObject(key=key)
                else:
                    yield UnreferencedObject(
                        key=key, size=size, kind=kind, etag=etag, modified=modified
                    )

    @staticmethod
    @contextmanager
    def _translate_errors() -> Iterator[None]:
        try:
            yield
        except sqlite3.Error as error:
            raise CleanupError(f"Temporary inventory error: {error}") from error
