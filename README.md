# s3-refcheck

Compare the current objects in an S3 bucket with keys or URLs in existing
SQLAlchemy columns. Find unused files, estimate their size and spot references
to missing files. Scans are read-only and require no database migrations.

## Install

Use Python 3.11 or newer. From a checkout, install the package and the driver
for your database. For example, with PostgreSQL and asyncpg, run
`python -m pip install . asyncpg`. The CLI uses the standard boto3 credentials
and region configuration.

## CLI

Set `DATABASE_URL` to a SQLAlchemy URL such as
`postgresql+asyncpg://localhost/catalog`. List **every** column that can
reference an object in the selected scope.

```sh
s3-refcheck --bucket media \
  --reference users.avatar_key --reference articles.cover_url \
  --url-prefix https://cdn.example.org/media/ \
  --prefix images/ --details findings.jsonl
```

This prints a JSON summary and creates a new JSON Lines file. Existing files
are never overwritten. Each line contains a key, a kind and a size in bytes.

| Kind | Meaning |
| --- | --- |
| `orphan` | No reference, older than the age limit. Counted in `reclaimable_bytes`. |
| `recent` | No reference, still protected by the age limit (default 24 hours). |
| `missing` | Referenced but absent from the listing. Size is null. |

References are counted once per distinct key. The summary also gives
`total_objects`, `referenced_objects`, `orphaned_objects`, `recent_objects`,
`missing_keys` and a `confirmation` token when cleanup is available.

Review the findings before deleting. **Pause writers that can add references
or replace objects for the entire cleanup run.** Repeat the same command,
replacing `--details findings.jsonl` with `--apply TOKEN` using the reviewed
token. The CLI repeats the scan and exits with an error if the plan changed.

## Python

Pass a boto3 S3 client and a SQLAlchemy `Engine` or `AsyncEngine`. The caller
owns both. ORM attributes and Core columns work with the same API.

```python
import asyncio
import os
from contextlib import closing

import boto3
from sqlalchemy import column, table
from sqlalchemy.ext.asyncio import create_async_engine

from s3_refcheck import S3Cleaner


async def main():
    users = table("users", column("avatar_key"))
    articles = table("articles", column("cover_url"))
    engine = create_async_engine(os.environ["DATABASE_URL"])
    try:
        with closing(boto3.client("s3")) as client:
            cleaner = S3Cleaner(
                client=client,
                engine=engine,
                bucket="media",
                references=[users.c.avatar_key, articles.c.cover_url],
                url_prefix="https://cdn.example.org/media/",
                prefix="images/",
            )
            report = await cleaner.scan(on_finding=print)
            print(report)
    finally:
        await engine.dispose()


asyncio.run(main())
```

The optional synchronous callback runs in a worker thread. Omit it for a
summary only. For a reviewed plan, `await cleaner.clean(confirmation)` returns
the number of deletions confirmed by S3. An invalid plan or failed batch
raises `CleanupError`. SDK and database exceptions propagate to the caller.

Cancelling `scan()` or `clean()` waits for any running worker call or callback
to finish before raising `CancelledError`. After that, no more findings,
requests or retries will be issued. Keep writers paused until `clean()`
finishes. A delete batch already sent to S3 may have taken effect.

## Scope and key format

- `--reference` accepts `table.column` or `schema.table.column`. Nulls and empty
  strings are skipped. Other values must be strings.
- Raw keys such as `pics/a://b` and `pics:v1/a://b` are compared literally,
  including any spaces.
- `--url-prefix` requires an absolute path or full URL ending in `/`, without
  a query or fragment. With `--url-prefix /media/`, the value
  `/media/images/a%20b.jpg?v=1` maps to `images/a b.jpg`. Use a full prefix
  for absolute URLs. Unmatched URLs and absolute paths abort the scan.
  URL parsing stops the scan on surrounding ASCII spaces or control characters,
  or on embedded tabs and line breaks. Use `%20` for a trailing space in a key.
  URL paths containing backslashes or `.` or `..` segments, even when
  percent-encoded, abort the scan before scope filtering.
- `--prefix images/` limits both sides of the comparison. Add `--root-only`
  to exclude nested keys, or use it alone for files in the bucket root.
- `--min-age-hours` sets the grace period (`min_age=timedelta(...)` in Python).
  Choose a value longer than the delay between uploads and database commits.
- For an S3-compatible service, pass `--endpoint-url` or configure the boto3
  client directly.

## Cleanup guarantees and limits

A scan lists S3 pages and reads database rows in batches. A temporary SQLite
file holds the distinct keys and metadata, so provide enough local temporary
space. No object bodies are downloaded. The application database needs only
read access. A synchronous SQLite engine runs on the calling thread.

- Cleanup is disabled when no referenced object matches, no candidates exist
  or a candidate lacks an ETag. An omitted column or incorrect prefix can still
  lead to an incomplete reference set. Verify the scope and the report.
- The token covers the endpoint, bucket and each candidate's key, size, ETag
  and modification time. Cleanup rescans both sources before the first delete.
  It cannot lock writers across the database and S3.
- Requests include the listed ETag for each key. On AWS, scans require
  `s3:ListBucket`. [Conditional deletes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html)
  also require `s3:GetObject` and `s3:DeleteObject`. Some compatible servers
  [omit ETags from the delete request model](https://github.com/minio/minio/blob/RELEASE.2025-09-07T16-13-09Z/cmd/api-datatypes.go#L52-L71).
  Treat cleanup on those servers as unconditional after the rescan.
- Deletes run in batches of up to 1,000. Individual transient failures get
  up to two retries. An error can leave earlier deletions in place. Rescan
  before trying again.
- Only current objects are listed. In versioned buckets, a delete can create
  a delete marker and leave older versions billable. The byte estimate sums
  current candidates only.

## Development

```sh
uv sync --locked
uv run pytest
uv run ruff check
uv run ruff format --check
uv build
```

The tests use Moto and temporary SQLite databases. No live S3 credentials
or database server are needed.
