from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from .errors import PlanChangedError


@dataclass(frozen=True, kw_only=True, slots=True)
class StoredObject:
    key: str
    size: int
    etag: str | None
    modified: datetime

    def unreferenced_kind(self, cutoff: datetime) -> Literal["orphan", "recent"]:
        return "orphan" if self.modified < cutoff else "recent"


@dataclass(frozen=True, kw_only=True, slots=True)
class UnreferencedObject:
    key: str
    size: int
    etag: str | None
    modified: str
    kind: Literal["orphan", "recent"]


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


class CleanupPlan:
    def __init__(
        self, *, endpoint: str, bucket: str, supports_delete: Callable[[str], bool]
    ) -> None:
        self._digest = hashlib.sha256(json.dumps([endpoint, bucket]).encode())
        self._supports_delete = supports_delete
        self._all_deletable = True
        self._referenced = self._missing = self._recent = self._orphans = self._bytes = 0

    @property
    def report(self) -> ScanReport:
        return ScanReport(
            total_objects=self._referenced + self._orphans + self._recent,
            referenced_objects=self._referenced,
            orphaned_objects=self._orphans,
            recent_objects=self._recent,
            missing_keys=self._missing,
            reclaimable_bytes=self._bytes,
            confirmation=self._confirmation,
        )

    @property
    def _confirmation(self) -> str | None:
        # Ноль совпадений может означать, что выбрали чужой бакет или пустую базу.
        if not self._referenced or not self._orphans or not self._all_deletable:
            return None
        return self._digest.hexdigest()[:24]

    def record_match(self) -> None:
        self._referenced += 1

    def record_missing(self, key: str) -> Finding:
        self._missing += 1
        return Finding(key=key, kind="missing", size_bytes=None)

    def record_unreferenced(self, obj: UnreferencedObject) -> Finding:
        if obj.kind == "recent":
            self._recent += 1
        else:
            self._orphans += 1
            self._bytes += obj.size
            if not obj.etag or not self._supports_delete(obj.key):
                self._all_deletable = False
            self._digest.update(json.dumps([obj.key, obj.size, obj.etag, obj.modified]).encode())
        return Finding(key=obj.key, kind=obj.kind, size_bytes=obj.size)

    def confirm(self, token: str) -> None:
        expected = self._confirmation
        if expected is None or token != expected:
            raise PlanChangedError("No matching cleanup plan. Review a new scan before deleting.")
