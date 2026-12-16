from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Callable, Generator, Iterable
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from itertools import chain, islice

from .errors import StorageError
from .plan import CleanupPlan, Finding, StoredObject, UnreferencedObject
from .worker import Worker


@dataclass(frozen=True, kw_only=True, slots=True)
class MissingObject:
    key: str


InventoryEntry = UnreferencedObject | MissingObject | None


class Inventory(ABC):
    BATCH_SIZE = 1000

    @abstractmethod
    def load_objects(self, objects: Iterable[StoredObject], cutoff: datetime) -> None: ...

    @abstractmethod
    def mark_referenced(self, keys: Iterable[str]) -> None: ...

    def review(
        self,
        plan: CleanupPlan,
        *,
        on_finding: Callable[[Finding], None] | None,
        check_cancelled: Callable[[], None],
    ) -> None:
        with closing(self._entries()) as entries:
            for entry in entries:
                check_cancelled()
                if entry is None:
                    plan.record_match()
                    continue
                if isinstance(entry, MissingObject):
                    finding = plan.record_missing(entry.key)
                else:
                    finding = plan.record_unreferenced(entry)
                if on_finding is not None:
                    on_finding(finding)

    @abstractmethod
    def batches(self, worker: Worker) -> AsyncIterator[dict[str, str]]: ...

    @abstractmethod
    def _entries(self) -> Generator[InventoryEntry]: ...


class MemoryInventory(Inventory):
    def __init__(self, *, for_deletion: bool) -> None:
        self._objects: dict[str, StoredObject | None] = {}
        self._missing: set[str] = set()
        self._for_deletion = for_deletion
        self._etags: dict[str, str] = {}

    def load_objects(self, objects: Iterable[StoredObject], cutoff: datetime) -> None:
        self._cutoff = cutoff
        for obj in objects:
            if obj.key in self._objects:
                raise StorageError("Duplicate object key in S3 listing")
            self._objects[obj.key] = obj

    def mark_referenced(self, keys: Iterable[str]) -> None:
        for key in keys:
            if key in self._objects:
                # Для повторных ссылок нужен только сам ключ.
                self._objects[key] = None
            else:
                self._missing.add(key)

    async def batches(self, worker: Worker) -> AsyncIterator[dict[str, str]]:
        remaining = iter(self._etags.items())
        while batch := dict(islice(remaining, self.BATCH_SIZE)):
            yield batch

    def _entries(self) -> Generator[InventoryEntry]:
        # Порядок страниц S3 не должен влиять на подтверждение плана.
        for key in sorted(chain(self._objects, self._missing)):
            if key in self._missing:
                yield MissingObject(key=key)
            elif (obj := self._objects.pop(key)) is not None:
                kind = obj.unreferenced_kind(self._cutoff)
                if self._for_deletion and kind == "orphan" and obj.etag:
                    self._etags[key] = obj.etag
                yield UnreferencedObject(
                    key=key,
                    size=obj.size,
                    kind=kind,
                    etag=obj.etag,
                    modified=obj.modified.isoformat(),
                )
            else:
                yield None
        self._objects.clear()
        self._missing.clear()
