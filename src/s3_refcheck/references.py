from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from urllib.parse import SplitResult, unquote, urlsplit

from sqlalchemy import Connection, SQLColumnExpression, select

_C0_AND_SPACE = "".join(chr(code) for code in range(0x21))


@dataclass(frozen=True, kw_only=True)
class References:
    columns: Sequence[SQLColumnExpression[str | None]]
    prefix: str
    root_only: bool
    url_prefix: str | None

    def __post_init__(self) -> None:
        if not self.columns:
            raise ValueError("Provide at least one reference column")
        if self.url_prefix is None:
            return
        prefix = self._parse_url(self.url_prefix)
        if prefix is None or (prefix.scheme and not prefix.hostname):
            raise ValueError("The URL prefix must be an absolute path or a full URL")
        if prefix.query or prefix.fragment or not self.url_prefix.endswith("/"):
            raise ValueError("The URL prefix must end with '/' and have no query or fragment")
        self._decode_path(prefix.path)

    def in_scope(self, key: str) -> bool:
        return key.startswith(self.prefix) and (
            not self.root_only or "/" not in key[len(self.prefix) :]
        )

    def keys(self, connection: Connection, check_cancelled: Callable[[], None]) -> Iterator[str]:
        for column in self.columns:
            check_cancelled()
            query = select(column).where(column.is_not(None)).execution_options(yield_per=1000)
            with connection.execute(query) as result:
                for value in result.scalars():
                    check_cancelled()
                    if value == "":
                        continue
                    key = self._key(value)
                    if self.in_scope(key):
                        yield key

    def _key(self, value: object) -> str:
        if not isinstance(value, str):
            raise ValueError("Reference columns must contain strings")
        url = self._parse_url(value)
        if url is None:
            return value
        if not self.url_prefix or not value.startswith(self.url_prefix):
            raise ValueError("A reference does not match the configured URL prefix")
        key = self._decode_path(url.path.removeprefix(urlsplit(self.url_prefix).path))
        if not key:
            raise ValueError("URL has no object key")
        return key

    @staticmethod
    def _parse_url(value: str) -> SplitResult | None:
        candidate = value.strip(_C0_AND_SPACE).replace("\t", "").replace("\r", "").replace("\n", "")
        absolute_path = candidate.startswith("/")
        if not absolute_path and "://" not in candidate:
            return None
        url = urlsplit(candidate)
        if not absolute_path and not (url.scheme and candidate.startswith("://", len(url.scheme))):
            return None
        if candidate != value or candidate.startswith("//"):
            raise ValueError("Ambiguous URL or URL prefix")
        return url

    @staticmethod
    def _decode_path(path: str) -> str:
        decoded = unquote(path, errors="strict")
        # HTTP-клиент может изменить путь до запроса, а S3 хранит ключ буквально.
        if "\\" in decoded or any(part in (".", "..") for part in decoded.split("/")):
            raise ValueError("Ambiguous URL path with a dot segment or backslash")
        return decoded
