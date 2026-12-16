from __future__ import annotations

import asyncio
import re
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

from .errors import (
    AccessDeniedError,
    CleanupError,
    ObjectChangedError,
    ObjectMissingError,
    StorageError,
)
from .plan import StoredObject
from .worker import Worker

if TYPE_CHECKING:
    from minio import Minio
    from mypy_boto3_s3 import S3Client


@dataclass(frozen=True, kw_only=True)
class Storage(ABC):
    _RETRYABLE = {"InternalError", "RequestTimeout", "ServiceUnavailable", "SlowDown", "Throttling"}

    bucket: str

    @property
    @abstractmethod
    def endpoint(self) -> str: ...

    @staticmethod
    def from_client(client: S3Client | Minio, bucket: str) -> Storage:
        if hasattr(client, "get_paginator"):
            return Boto3Storage(client=cast("S3Client", client), bucket=bucket)
        from minio import Minio

        if not isinstance(client, Minio):
            raise TypeError("Expected a boto3 S3 client or minio.Minio")
        return MinioStorage(client=client, bucket=bucket)

    @staticmethod
    @abstractmethod
    def translate_errors() -> AbstractContextManager[None]: ...

    def objects(
        self, prefix: str, root_only: bool, check_cancelled: Callable[[], None]
    ) -> Iterator[StoredObject]:
        with self.translate_errors():
            yield from self._objects(prefix, root_only, check_cancelled)

    @staticmethod
    def supports_delete(key: str) -> bool:
        return True

    async def delete(self, etags: Mapping[str, str]) -> None:
        worker = Worker()
        for attempt in range(3):
            with self.translate_errors():
                failures = await worker.run(self._delete_batch, etags, worker.check_cancelled)
            if not failures:
                return
            # Пропавший объект не должен скрыть отказ в доступе к другому ключу.
            for code in failures.values():
                if code != "NoSuchKey" and code not in self._RETRYABLE:
                    raise self._request_error(code)
            if "NoSuchKey" in failures.values():
                raise self._request_error("NoSuchKey")
            if attempt == 2:
                raise self._request_error(next(iter(failures.values())))
            etags = {key: etags[key] for key in failures}
            await asyncio.sleep(2**attempt)

    @staticmethod
    def _request_error(code: str | None) -> CleanupError:
        message = f"S3 request failed ({code!r})"
        if code in {"AccessDenied", "Forbidden", "403"}:
            return AccessDeniedError(message)
        if code == "NoSuchKey":
            return ObjectMissingError(message)
        if code == "PreconditionFailed":
            return ObjectChangedError(message)
        return StorageError(message)

    @abstractmethod
    def _objects(
        self, prefix: str, root_only: bool, check_cancelled: Callable[[], None]
    ) -> Iterator[StoredObject]: ...

    @abstractmethod
    def _delete_batch(
        self, etags: Mapping[str, str], check_cancelled: Callable[[], None]
    ) -> dict[str, str]: ...


@dataclass(frozen=True, kw_only=True)
class Boto3Storage(Storage):
    client: S3Client

    @property
    def endpoint(self) -> str:
        return self.client.meta.endpoint_url

    @staticmethod
    @contextmanager
    def translate_errors() -> Iterator[None]:
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            yield
        except ClientError as error:
            raise Storage._request_error(error.response.get("Error", {}).get("Code")) from error
        except BotoCoreError as error:
            raise StorageError(f"S3 client error ({type(error).__name__})") from error

    def _objects(
        self, prefix: str, root_only: bool, check_cancelled: Callable[[], None]
    ) -> Iterator[StoredObject]:
        paginator = self.client.get_paginator("list_objects_v2")
        pages = paginator.paginate(
            Bucket=self.bucket, Prefix=prefix, Delimiter="/" if root_only else ""
        )
        for page in pages:
            check_cancelled()
            for obj in page.get("Contents", ()):
                if "Key" not in obj or "Size" not in obj or "LastModified" not in obj:
                    raise StorageError("Incomplete object metadata from S3")
                yield StoredObject(
                    key=obj["Key"],
                    size=obj["Size"],
                    etag=obj.get("ETag"),
                    modified=obj["LastModified"],
                )
            check_cancelled()

    def _delete_batch(
        self, etags: Mapping[str, str], check_cancelled: Callable[[], None]
    ) -> dict[str, str]:
        check_cancelled()
        result = self.client.delete_objects(
            Bucket=self.bucket,
            Delete={
                "Objects": [{"Key": key, "ETag": etag} for key, etag in etags.items()],
                "Quiet": False,
            },
        )
        pending = set(etags)
        for deleted in result.get("Deleted", ()):
            if "Key" not in deleted or deleted["Key"] not in pending:
                raise StorageError("Unexpected deletion confirmation from S3")
            pending.remove(deleted["Key"])
        failures = {}
        for error in result.get("Errors", ()):
            if "Key" not in error or "Code" not in error or error["Key"] in failures:
                raise StorageError("Invalid deletion error from S3")
            failures[error["Key"]] = error["Code"]
        if failures.keys() != pending:
            raise StorageError("S3 did not confirm every requested key")
        return failures


@dataclass(frozen=True, kw_only=True)
class MinioStorage(Storage):
    # XML заменяет возврат каретки переводом строки и запрещает ряд управляющих символов.
    _UNSAFE_IN_XML = re.compile(r"[\x00-\x08\x0b-\x1f\ufffe\uffff]")

    client: Minio

    @property
    def endpoint(self) -> str:
        # У Minio нет публичного свойства с адресом сервера.
        url = self.client._base_url
        scheme = "https" if url.is_https else "http"
        return f"minio+{scheme}://{url.host}"

    @staticmethod
    @contextmanager
    def translate_errors() -> Iterator[None]:
        from minio.error import MinioException, S3Error
        from urllib3.exceptions import HTTPError

        try:
            yield
        except S3Error as error:
            raise Storage._request_error(error.code) from error
        except (MinioException, HTTPError) as error:
            raise StorageError(f"S3 client error ({type(error).__name__})") from error

    @staticmethod
    def supports_delete(key: str) -> bool:
        from minio.helpers import check_object_name

        try:
            check_object_name(key)
        except ValueError:
            return False
        return True

    def _objects(
        self, prefix: str, root_only: bool, check_cancelled: Callable[[], None]
    ) -> Iterator[StoredObject]:
        for obj in self.client.list_objects(self.bucket, prefix=prefix, recursive=not root_only):
            check_cancelled()
            if root_only and obj.is_dir and obj.object_name != prefix:
                continue
            if obj.object_name is None or obj.size is None or obj.last_modified is None:
                raise StorageError("Incomplete object metadata from S3")
            yield StoredObject(
                key=obj.object_name, size=obj.size, etag=obj.etag, modified=obj.last_modified
            )
            check_cancelled()

    def _delete_batch(
        self, etags: Mapping[str, str], check_cancelled: Callable[[], None]
    ) -> dict[str, str]:
        from minio.deleteobjects import DeleteObject
        from minio.error import S3Error

        # remove_objects не принимает ETag, поэтому проверяем всю партию до отправки.
        individual = []
        batch = {}
        for key, etag in etags.items():
            check_cancelled()
            if self.client.stat_object(self.bucket, key).etag != etag:
                raise ObjectChangedError(f"Object changed before deletion: {key!r}")
            if self._UNSAFE_IN_XML.search(key):
                individual.append(key)
            else:
                batch[key] = DeleteObject(key)

        failures = {}
        for key in individual:
            check_cancelled()
            try:
                self.client.remove_object(self.bucket, key)
            except S3Error as error:
                if error.code not in self._RETRYABLE:
                    raise
                failures[key] = error.code

        if not batch:
            return failures
        check_cancelled()
        for error in self.client.remove_objects(self.bucket, list(batch.values())):
            if error.name is None or error.name not in batch or error.name in failures:
                raise StorageError(f"Unexpected deletion error from S3: {error.code!r}")
            failures[error.name] = error.code
        return failures
