from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, closing
from contextvars import copy_context
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from typing import TYPE_CHECKING, ParamSpec, TypeVar

from sqlalchemy import Connection, Engine, SQLColumnExpression
from sqlalchemy.ext.asyncio import AsyncEngine

from .inventory import Finding, Inventory, ScanReport, StoredObject
from .references import References

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_s3.type_defs import ObjectIdentifierTypeDef

P = ParamSpec("P")
T = TypeVar("T")


class _Worker:
    def __init__(self) -> None:
        self._stop = Event()

    def check_cancelled(self) -> None:
        if self._stop.is_set():
            raise asyncio.CancelledError

    async def run(self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> T:
        def execute() -> T:
            self.check_cancelled()
            return fn(*args, **kwargs)

        work = asyncio.get_running_loop().run_in_executor(None, copy_context().run, execute)
        # Отмена задачи не останавливает поток. До его выхода нельзя закрывать ресурсы сверки.
        cancellation = None
        while not work.done():
            try:
                await asyncio.wait([work])
            except asyncio.CancelledError as error:
                self._stop.set()
                cancellation = error
        if cancellation is not None:
            raise cancellation from work.exception()
        return work.result()


class CleanupError(RuntimeError):
    """Очистка отклонена или S3 не подтвердил удаление всей партии."""


class S3Cleaner:
    _RETRYABLE = {"InternalError", "RequestTimeout", "ServiceUnavailable", "SlowDown", "Throttling"}

    def __init__(
        self,
        *,
        client: S3Client,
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
        self._client = client
        self._engine = engine
        self._bucket = bucket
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
                    await self._delete(batch)
            return report.orphaned_objects

    @asynccontextmanager
    async def _scan(
        self, on_finding: Callable[[Finding], None] | None
    ) -> AsyncIterator[tuple[Inventory, ScanReport]]:
        with TemporaryDirectory(prefix="s3-refcheck-") as directory:
            worker = _Worker()
            inventory = Inventory(Path(directory) / "inventory.sqlite")
            cutoff = datetime.now(UTC) - self._min_age
            await worker.run(inventory.load_objects, self._objects(worker), cutoff)
            await self._read_references(inventory, worker)
            report = await worker.run(
                inventory.report,
                endpoint=self._client.meta.endpoint_url,
                bucket=self._bucket,
                on_finding=on_finding,
                check_cancelled=worker.check_cancelled,
            )
            yield inventory, report

    def _objects(self, worker: _Worker) -> Iterator[StoredObject]:
        paginator = self._client.get_paginator("list_objects_v2")
        pages = paginator.paginate(
            Bucket=self._bucket,
            Prefix=self._references.prefix,
            Delimiter="/" if self._references.root_only else "",
        )
        for page in pages:
            worker.check_cancelled()
            for obj in page.get("Contents", ()):
                if "Key" not in obj or "Size" not in obj or "LastModified" not in obj:
                    raise ValueError("Incomplete object metadata from S3")
                if not self._references.in_scope(obj["Key"]):
                    continue
                yield StoredObject(
                    key=obj["Key"],
                    size=obj["Size"],
                    etag=obj.get("ETag"),
                    modified=obj["LastModified"],
                )
            worker.check_cancelled()

    async def _read_references(self, inventory: Inventory, worker: _Worker) -> None:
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

    async def _delete(self, batch: list[ObjectIdentifierTypeDef]) -> None:
        pending = {obj["Key"]: obj for obj in batch}
        worker = _Worker()
        for attempt in range(3):
            result = await worker.run(
                self._client.delete_objects,
                Bucket=self._bucket,
                Delete={"Objects": list(pending.values()), "Quiet": False},
            )
            for deleted in result.get("Deleted", ()):
                if "Key" not in deleted or deleted["Key"] not in pending:
                    raise CleanupError("Unexpected deletion confirmation from S3")
                del pending[deleted["Key"]]
            errors = result.get("Errors", ())
            for error in errors:
                if error.get("Code") not in self._RETRYABLE or attempt == 2:
                    raise CleanupError(
                        f"Deletion failed for {error.get('Key')!r}: {error.get('Code')}"
                    )
            if {error.get("Key") for error in errors} != pending.keys():
                raise CleanupError("S3 did not confirm every requested key")
            if not pending:
                return
            await asyncio.sleep(2**attempt)
