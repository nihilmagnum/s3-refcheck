from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractAsyncContextManager, nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from sqlalchemy import Engine, SQLColumnExpression
from sqlalchemy.ext.asyncio import AsyncEngine

from .inventory import Inventory, MemoryInventory
from .plan import CleanupPlan, Finding, ScanReport, StoredObject
from .references import References
from .scope import ObjectScope
from .storage import Storage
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
        spill_dir: str | Path | None = None,
    ) -> None:
        if min_age < timedelta(0):
            raise ValueError("Minimum age cannot be negative")
        self._storage = Storage.from_client(client, bucket)
        self._references = References(engine=engine, columns=tuple(references))
        self._scope = ObjectScope(prefix=prefix, root_only=root_only, url_prefix=url_prefix)
        self._min_age = min_age
        self._spill_dir = Path(spill_dir) if spill_dir is not None else None

    async def scan(self, *, on_finding: Callable[[Finding], None] | None = None) -> ScanReport:
        async with self._inventory() as inventory:
            plan = await self._scan(inventory, Worker(), on_finding)
            return plan.report

    async def clean(self, confirmation: str) -> int:
        async with self._inventory(for_deletion=True) as inventory:
            worker = Worker()
            plan = await self._scan(inventory, worker, None)
            plan.confirm(confirmation)
            async for batch in inventory.batches(worker):
                await self._storage.delete(batch)
            return plan.report.orphaned_objects

    def _inventory(self, *, for_deletion: bool = False) -> AbstractAsyncContextManager[Inventory]:
        if self._spill_dir is None:
            return nullcontext(MemoryInventory(for_deletion=for_deletion))
        from .sqlite_inventory import SQLiteInventory

        return SQLiteInventory.temporary(self._spill_dir)

    async def _scan(
        self,
        inventory: Inventory,
        worker: Worker,
        on_finding: Callable[[Finding], None] | None,
    ) -> CleanupPlan:
        cutoff = datetime.now(UTC) - self._min_age
        await worker.run(inventory.load_objects, self._objects(worker), cutoff)

        def collect(values: Sequence[str | None]) -> None:
            inventory.mark_referenced(self._scope.keys(values))

        await self._references.read(collect, worker)
        plan = CleanupPlan(
            endpoint=self._storage.endpoint,
            bucket=self._storage.bucket,
            supports_delete=self._storage.supports_delete,
        )
        await worker.run(
            inventory.review,
            plan,
            on_finding=on_finding,
            check_cancelled=worker.check_cancelled,
        )
        return plan

    def _objects(self, worker: Worker) -> Iterator[StoredObject]:
        objects = self._storage.objects(
            self._scope.prefix, self._scope.root_only, worker.check_cancelled
        )
        return (obj for obj in objects if self._scope.in_scope(obj.key))
