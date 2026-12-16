from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from sqlalchemy import Connection, Engine, SQLColumnExpression
from sqlalchemy.ext.asyncio import AsyncEngine

from .inventory import Finding, Inventory, ScanReport, StoredObject
from .references import References
from .storage import CleanupError, Storage
from .worker import Worker

if TYPE_CHECKING:
    from minio import Minio
    from mypy_boto3_s3 import S3Client


class S3Cleaner:
    def __init__(
        self,
        *,
        client: S3Client | Minio,
        engine: Engine | AsyncEngine,
        bucket: str,
        references: Sequence[SQLColumnExpression[str | None]],
        prefix: str = "",
        url_prefix: str | None = None,
        root_only: bool = False,
        min_age: timedelta = timedelta(days=1),
    ) -> None:
        if min_age < timedelta(0):
            raise ValueError("Minimum age cannot be negative")
        self._storage = Storage.from_client(client, bucket)
        self._engine = engine
        self._references = References(
            columns=tuple(references), prefix=prefix, root_only=root_only, url_prefix=url_prefix
        )
        self._min_age = min_age

    async def scan(self, *, on_finding: Callable[[Finding], None] | None = None) -> ScanReport:
        async with self._scan(on_finding) as (_, report):
            return report

    async def clean(self, confirmation: str) -> int:
        async with self._scan(None) as (inventory, report):
            if not report.confirmation or report.confirmation != confirmation:
                raise CleanupError("No matching cleanup plan. Review a new scan before deleting.")
            with closing(inventory.batches()) as batches:
                for batch in batches:
                    await self._storage.delete(batch)
            return report.orphaned_objects

    @asynccontextmanager
    async def _scan(
        self, on_finding: Callable[[Finding], None] | None
    ) -> AsyncIterator[tuple[Inventory, ScanReport]]:
        with TemporaryDirectory(prefix="s3-refcheck-") as directory:
            worker = Worker()
            inventory = Inventory(Path(directory) / "inventory.sqlite")
            cutoff = datetime.now(UTC) - self._min_age
            await worker.run(inventory.load_objects, self._objects(worker), cutoff)
            await self._read_references(inventory, worker)
            report = await worker.run(
                inventory.report,
                endpoint=self._storage.endpoint,
                bucket=self._storage.bucket,
                supports_delete=self._storage.supports_delete,
                on_finding=on_finding,
                check_cancelled=worker.check_cancelled,
            )
            yield inventory, report

    def _objects(self, worker: Worker) -> Iterator[StoredObject]:
        objects = self._storage.objects(
            self._references.prefix, self._references.root_only, worker.check_cancelled
        )
        return (obj for obj in objects if self._references.in_scope(obj.key))

    async def _read_references(self, inventory: Inventory, worker: Worker) -> None:
        def collect(connection: Connection) -> None:
            inventory.load_references(self._references.keys(connection, worker.check_cancelled))

        def read_sync(engine: Engine) -> None:
            with engine.connect() as connection:
                collect(connection)

        if isinstance(self._engine, AsyncEngine):
            async with self._engine.connect() as connection:
                await connection.run_sync(collect)
        elif self._engine.dialect.name == "sqlite":
            # У SQLite в памяти другой поток может получить отдельную пустую базу.
            read_sync(self._engine)
        else:
            await worker.run(read_sync, self._engine)
