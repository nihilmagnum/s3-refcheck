from __future__ import annotations

import argparse
import asyncio
import json
import os
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import asdict
from datetime import timedelta
from importlib.util import find_spec
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from sqlalchemy import SQLColumnExpression, String, column, create_engine, make_url, table
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from . import CleanupError, Finding, S3Cleaner
from .storage import Boto3Storage, MinioStorage

if TYPE_CHECKING:
    from minio import Minio
    from mypy_boto3_s3 import S3Client

_BACKENDS = ("boto3", "minio")


def _reference(name: str) -> SQLColumnExpression[str]:
    parts = name.split(".")
    if len(parts) not in (2, 3) or not all(parts):
        raise argparse.ArgumentTypeError("Expected table.column or schema.table.column")
    schema = parts[0] if len(parts) == 3 else None
    source = table(parts[-2], column(parts[-1], String), schema=schema)
    return source.c[parts[-1]]


@contextmanager
def _client(backend: str, endpoint_url: str | None) -> Iterator[S3Client | Minio]:
    endpoint = urlsplit(endpoint_url or "")
    if endpoint.username is not None or endpoint.query or endpoint.fragment:
        raise ValueError("Use --endpoint-url without credentials, query or fragment")
    if backend == "boto3":
        import boto3

        with Boto3Storage.translate_errors():
            client = boto3.client("s3", endpoint_url=endpoint_url)
        with closing(client):
            yield client
        return

    from minio import Minio
    from minio.credentials.providers import EnvAWSProvider

    if (
        endpoint.scheme not in ("http", "https")
        or not endpoint.hostname
        or endpoint.path not in ("", "/")
    ):
        raise ValueError("MinIO requires --endpoint-url in the form http[s]://host[:port]")
    with MinioStorage.translate_errors():
        minio = Minio(
            endpoint.netloc,
            secure=endpoint.scheme == "https",
            credentials=EnvAWSProvider(),
            region=os.environ.get("AWS_DEFAULT_REGION"),
        )
    yield minio


async def _run(args: argparse.Namespace) -> None:
    try:
        url = make_url(os.environ["DATABASE_URL"])
        engine = create_async_engine(url) if url.get_dialect().is_async else create_engine(url)
    except ValueError as error:
        raise ValueError("Invalid DATABASE_URL") from error
    try:
        with _client(args.backend, args.endpoint_url) as client:
            cleaner = S3Cleaner(
                engine=engine,
                client=client,
                bucket=args.bucket,
                references=args.reference,
                min_age=timedelta(hours=args.min_age_hours),
                spill_dir=args.spill_dir,
                prefix=args.prefix,
                root_only=args.root_only,
                url_prefix=args.url_prefix,
            )
            if args.apply is not None:
                deleted = await cleaner.clean(args.apply)
                print(json.dumps({"deleted": deleted}))
                return
            if args.details:
                with open(
                    args.details,
                    "x",
                    encoding="utf-8",
                    opener=lambda path, flags: os.open(path, flags, 0o600),
                ) as file:

                    def write_finding(finding: Finding) -> None:
                        print(json.dumps(asdict(finding)), file=file)

                    report = await cleaner.scan(on_finding=write_finding)
            else:
                report = await cleaner.scan()
            print(json.dumps(asdict(report), indent=2))
    finally:
        if isinstance(engine, AsyncEngine):
            await engine.dispose()
        else:
            engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Check an S3 bucket against DATABASE_URL. Read-only unless --apply is given.",
        allow_abbrev=False,
    )
    parser.add_argument("--bucket", required=True)
    parser.add_argument(
        "--reference",
        metavar="[SCHEMA.]TABLE.COLUMN",
        type=_reference,
        action="append",
        required=True,
        help="Repeat for every column that can reference this bucket.",
    )
    parser.add_argument(
        "--backend",
        choices=_BACKENDS,
        help="Use boto3 by default, or minio if it is the only SDK installed.",
    )
    parser.add_argument("--endpoint-url", help="S3-compatible endpoint, e.g. http://localhost:9000")
    parser.add_argument("--prefix", default="", help="Only check keys starting with this prefix.")
    parser.add_argument(
        "--root-only", action="store_true", help="Skip directories under the prefix."
    )
    parser.add_argument(
        "--url-prefix", help="Strip an absolute path or full URL ending in '/', e.g. /media/."
    )
    parser.add_argument("--min-age-hours", type=int, default=24, help="Default: 24.")
    parser.add_argument(
        "--spill-dir",
        type=Path,
        metavar="DIR",
        help="Store the inventory in a temporary SQLite file in DIR. Default: in memory.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--details", type=Path, help="Stream findings into a new JSONL file.")
    mode.add_argument("--apply", metavar="TOKEN", help="Recheck and delete the confirmed orphans.")
    args = parser.parse_args()
    backends = (args.backend,) if args.backend else _BACKENDS
    args.backend = next((name for name in backends if find_spec(name)), None)
    if args.backend is None:
        packages = " or ".join(f"'s3-refcheck[{name}]'" for name in backends)
        parser.error(f"Install {packages}")
    if not os.environ.get("DATABASE_URL"):
        parser.error("Set DATABASE_URL to a SQLAlchemy connection URL")
    try:
        asyncio.run(_run(args))
    except SQLAlchemyError as error:
        parser.exit(
            1, f"Database error ({type(error).__name__}). Check DATABASE_URL and columns.\n"
        )
    except (
        CleanupError,
        OSError,
        ValueError,
        ImportError,
        OverflowError,
    ) as error:
        parser.exit(1, f"{error}\n")
