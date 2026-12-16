import argparse
import asyncio
import json
import os
import sqlite3
from contextlib import closing
from dataclasses import asdict
from datetime import timedelta
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import SQLColumnExpression, String, column, create_engine, make_url, table
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from .cleaner import CleanupError, S3Cleaner
from .inventory import Finding


def _reference(name: str) -> SQLColumnExpression[str]:
    parts = name.split(".")
    if len(parts) not in (2, 3) or not all(parts):
        raise argparse.ArgumentTypeError("Expected table.column or schema.table.column")
    schema = parts[0] if len(parts) == 3 else None
    source = table(parts[-2], column(parts[-1], String), schema=schema)
    return source.c[parts[-1]]


async def _run(args: argparse.Namespace) -> None:
    url = make_url(os.environ["DATABASE_URL"])
    engine = create_async_engine(url) if url.get_dialect().is_async else create_engine(url)
    try:
        client = boto3.client("s3", endpoint_url=args.endpoint_url)
        with closing(client):
            cleaner = S3Cleaner(
                engine=engine,
                client=client,
                bucket=args.bucket,
                references=args.reference,
                min_age=timedelta(hours=args.min_age_hours),
                prefix=args.prefix,
                root_only=args.root_only,
                url_prefix=args.url_prefix,
            )
            if args.apply is not None:
                deleted = await cleaner.clean(args.apply)
                print(json.dumps({"deleted": deleted}))
                return
            if args.details:
                with args.details.open("x", encoding="utf-8") as file:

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
        description="Check an S3 bucket against DATABASE_URL. Read-only unless --apply is given."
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
    parser.add_argument("--endpoint-url", help="S3-compatible endpoint, e.g. http://localhost:9000")
    parser.add_argument("--prefix", default="", help="Only check keys starting with this prefix.")
    parser.add_argument(
        "--root-only", action="store_true", help="Skip directories under the prefix."
    )
    parser.add_argument(
        "--url-prefix", help="Strip an absolute path or full URL ending in '/', e.g. /media/."
    )
    parser.add_argument("--min-age-hours", type=int, default=24, help="Default: 24.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--details", type=Path, help="Stream findings into a new JSONL file.")
    mode.add_argument("--apply", metavar="TOKEN", help="Recheck and delete the confirmed orphans.")
    args = parser.parse_args()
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
        BotoCoreError,
        ClientError,
        OSError,
        sqlite3.Error,
        ValueError,
        ImportError,
        OverflowError,
    ) as error:
        parser.exit(1, f"{error}\n")
