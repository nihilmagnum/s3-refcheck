from __future__ import annotations

from collections.abc import Callable, Generator, Sequence
from contextlib import closing
from dataclasses import dataclass

from sqlalchemy import Engine, Select, SQLColumnExpression, select
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import SingletonThreadPool, StaticPool

from .worker import Worker

_BATCH_SIZE = 1000


@dataclass(frozen=True, kw_only=True)
class References:
    engine: Engine | AsyncEngine
    columns: tuple[SQLColumnExpression[str | None], ...]

    def __post_init__(self) -> None:
        if not self.columns:
            raise ValueError("Provide at least one reference column")

    async def read(self, consume: Callable[[Sequence[str | None]], None], worker: Worker) -> None:
        if isinstance(self.engine, AsyncEngine):
            async with self.engine.connect() as connection:
                for column in self.columns:
                    async with connection.stream_scalars(self._query(column)) as rows:
                        async for values in rows.partitions(_BATCH_SIZE):
                            await worker.run(consume, values)
            return

        engine = self.engine
        # У SQLite в памяти другой поток может получить отдельную пустую базу.
        if engine.dialect.name == "sqlite" and isinstance(
            engine.pool, (SingletonThreadPool, StaticPool)
        ):
            with closing(self._batches(engine)) as batches:
                for values in batches:
                    await worker.run(consume, values)
            return

        def read_sync() -> None:
            with closing(self._batches(engine)) as batches:
                for values in batches:
                    worker.check_cancelled()
                    consume(values)

        await worker.run(read_sync)

    def _batches(self, engine: Engine) -> Generator[Sequence[str | None], None, None]:
        with engine.connect() as connection:
            for column in self.columns:
                with connection.execute(self._query(column)) as rows:
                    yield from rows.scalars().partitions(_BATCH_SIZE)

    @staticmethod
    def _query(column: SQLColumnExpression[str | None]) -> Select[str | None]:
        return select(column).where(column.is_not(None)).execution_options(yield_per=_BATCH_SIZE)
