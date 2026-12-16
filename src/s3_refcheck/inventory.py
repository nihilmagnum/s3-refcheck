from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Callable, Generator, Iterable
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from mypy_boto3_s3.type_defs import ObjectIdentifierTypeDef


@dataclass(frozen=True, kw_only=True)
class StoredObject:
    key: str
    size: int
    etag: str | None
    modified: datetime


@dataclass(frozen=True, kw_only=True)
class Finding:
    key: str
    kind: Literal["missing", "orphan", "recent"]
    size_bytes: int | None


@dataclass(frozen=True, kw_only=True)
class ScanReport:
    total_objects: int
    referenced_objects: int
    orphaned_objects: int
    recent_objects: int
    missing_keys: int
    reclaimable_bytes: int
    confirmation: str | None


class Inventory:
    def __init__(self, path: Path) -> None:
        self._path = path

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
                        "orphan" if obj.modified < cutoff else "recent",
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

    def report(
        self,
        *,
        endpoint: str,
        bucket: str,
        on_finding: Callable[[Finding], None] | None,
        check_cancelled: Callable[[], None],
    ) -> ScanReport:
        digest = hashlib.sha256(json.dumps([endpoint, bucket]).encode())
        referenced = missing = recent = orphans = size_bytes = 0
        have_etags = True
        with closing(sqlite3.connect(self._path)) as db:
            rows = db.execute("SELECT key, size, etag, modified, kind FROM inventory ORDER BY key")
            for key, size, etag, modified, kind in rows:
                check_cancelled()
                if kind is None:
                    referenced += 1
                    continue
                if kind == "orphan":
                    orphans += 1
                    size_bytes += size
                    have_etags = have_etags and bool(etag)
                    digest.update(json.dumps([key, size, etag, modified]).encode())
                elif kind == "recent":
                    recent += 1
                else:
                    missing += 1
                if on_finding is not None:
                    on_finding(Finding(key=key, size_bytes=size, kind=kind))

        # Если выбран другой бакет или пустая БД, удалять по такому отчёту нельзя.
        can_clean = referenced > 0 and orphans > 0 and have_etags
        return ScanReport(
            total_objects=referenced + orphans + recent,
            referenced_objects=referenced,
            orphaned_objects=orphans,
            recent_objects=recent,
            missing_keys=missing,
            reclaimable_bytes=size_bytes,
            confirmation=digest.hexdigest()[:24] if can_clean else None,
        )

    def batches(self) -> Generator[list[ObjectIdentifierTypeDef], None, None]:
        with closing(sqlite3.connect(self._path)) as db:
            rows = db.execute("SELECT key, etag FROM inventory WHERE kind = 'orphan' ORDER BY key")
            while batch := rows.fetchmany(1000):
                yield [{"Key": key, "ETag": etag} for key, etag in batch]
