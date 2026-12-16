# s3-refcheck

Compare the current objects in an S3 bucket with keys or URLs in existing
SQLAlchemy columns. Find unused files, estimate their size and spot references
to missing files. Scans are read-only and require no database migrations.

## Install

Use Python 3.11 or newer. Choose one SDK and install the driver for your
database. For PostgreSQL with asyncpg, run one of these commands.

```sh
python -m pip install 's3-refcheck[boto3]' asyncpg
python -m pip install 's3-refcheck[minio]' asyncpg
```

## CLI

Set `DATABASE_URL` to a SQLAlchemy URL such as
`postgresql+asyncpg://localhost/catalog`. List **every** column that can
reference an object in the selected scope.

The CLI uses the installed SDK. If both are present it defaults to boto3.
Use `--backend boto3` or `--backend minio` to choose explicitly. Boto3 uses
its standard credential and region configuration.

```sh
s3-refcheck --bucket media \
  --reference users.avatar_key --reference articles.cover_url \
  --url-prefix https://cdn.example.org/media/ \
  --prefix images/ --details findings.jsonl
```

With the MinIO SDK, supply an HTTP or HTTPS endpoint with just the host
and optional port. Set
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. The CLI also reads
`AWS_SESSION_TOKEN` and `AWS_DEFAULT_REGION` when set.

```sh
s3-refcheck --backend minio --endpoint-url http://localhost:9000 \
  --bucket media --reference users.avatar_key --reference articles.cover_url \
  --url-prefix https://cdn.example.org/media/ \
  --prefix images/ --details findings.jsonl
```

Both commands print a JSON summary and create a new JSON Lines file. Existing
files are never overwritten. Each line contains a key, a kind and a size in bytes.
Object names can contain private data. Keep reports in a private directory.
On POSIX systems the CLI creates the file with owner-only permissions.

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

For large scans, pass `--spill-dir /path/to/scratch` to both the scan and
`--apply`. See [Inventory storage](#inventory-storage) for disk requirements.

## Python

Pass a boto3 S3 client or a `minio.Minio` instance and a SQLAlchemy `Engine`
or `AsyncEngine`. The caller owns both. ORM attributes and Core columns work
with the same API.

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

For an existing MinIO client, use the same cleaner directly.

```python
cleaner = S3Cleaner(
    client=minio_client,
    engine=engine,
    bucket="media",
    references=[users.c.avatar_key, articles.c.cover_url],
    url_prefix="https://cdn.example.org/media/",
    prefix="images/",
)
report = await cleaner.scan()
```

The optional synchronous callback runs in a worker thread. Omit it for a
summary only. For a reviewed plan, `await cleaner.clean(confirmation)` returns
the number of deletions confirmed by S3.

### Handling errors in 0.3

Catch `s3_refcheck.CleanupError` for all cleanup and storage failures.
If you previously caught SDK exceptions, switch to these subclasses.

- `PlanChangedError` means the token does not match the current plan.
  No delete requests were sent.
- `ObjectMissingError` means S3 reported `NoSuchKey`.
- `ObjectChangedError` means an ETag check failed. Review the replacement
  before attempting another cleanup.
- `StorageError` covers SDK failures and incomplete responses. Its subclass
  `AccessDeniedError` signals a permissions problem.

An SDK exception, when available, is chained as `__cause__`. Database and
callback exceptions still propagate unchanged. A failed operation may have
deleted some objects. Review a new scan before retrying.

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
- For an S3-compatible service, pass `--endpoint-url` or configure the SDK
  client directly.

## Inventory storage

Each scan lists S3 objects first, then reads database references in batches.
No object bodies are downloaded.

- **Memory (default)**. Both `scan()` and `clean()` keep the inventory in
  process memory. Allow room for all object keys and metadata in scope and
  any distinct missing keys.
- **Disk**. Set `spill_dir="/path/to/scratch"` on `S3Cleaner` or pass
  `--spill-dir /path/to/scratch` on the CLI. This uses Python's `sqlite3`
  module from the start of each operation. Choose an existing writable
  directory on a disk with enough space for the inventory. A memory-backed
  directory such as a `tmpfs` mount still consumes RAM.

Each operation creates its own temporary directory in disk mode and removes
it on completion, error or cancellation. The file can contain private object
keys. The optional JSONL report is separate. Both modes produce the same
confirmation token for the same plan.

The application database needs only read access. A synchronous SQLite source
with a `SingletonThreadPool` or `StaticPool` stays on the calling thread to
preserve access to in-memory databases.

## Cleanup guarantees and limits

Start with read-only credentials. Give the database account access only to
the columns being checked. Grant S3 delete access only for the reviewed scope
and only when applying a plan. The confirmation token identifies a plan and
grants no permissions. Use HTTPS for remote endpoints and keep credentials
out of URLs passed on the command line.

- Cleanup is disabled when no referenced object matches, no candidates exist
  or a candidate lacks an ETag. With the MinIO SDK, an orphan whose key
  contains a `.` or `..` path segment or consists entirely of whitespace
  also disables cleanup. The report still lists these orphans, but the
  confirmation token is null. An omitted column or incorrect prefix can still
  lead to an incomplete reference set. Verify the scope and the report.
- The token covers the SDK, endpoint, bucket and each candidate's key, size,
  ETag and modification time. Cleanup rescans both sources before the first
  delete. It cannot lock writers across the database and S3.
- **Boto3** sends the listed ETag for each key. On AWS, scans require
  `s3:ListBucket`. [Conditional deletes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html)
  also require `s3:GetObject` and `s3:DeleteObject`. Some compatible servers
  [omit ETags from the delete request model](https://github.com/minio/minio/blob/RELEASE.2025-09-07T16-13-09Z/cmd/api-datatypes.go#L52-L71).
  Treat cleanup on those servers as unconditional after the rescan.
- **MinIO SDK** checks each ETag with one extra `HEAD` request per candidate
  before each batch or retry. This requires permission to read object metadata.
  A mismatch stops the batch. The SDK's `remove_objects` operation cannot
  include ETags, so an object replaced after its check can still be deleted.
  Keep writers paused until cleanup finishes.
- Deletes run in batches of up to 1,000. The MinIO adapter deletes keys
  containing carriage returns or characters forbidden in XML individually
  so the server receives the exact key. Individual transient failures get up
  to two retries. An error can leave earlier deletions in place. Rescan before
  trying again.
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

The tests use Moto, a loopback HTTP server for the MinIO SDK, and temporary
SQLite databases. No live S3 credentials or database server are needed.

## Security and license

Follow the [security policy](https://github.com/nihilmagnum/s3-refcheck/security/policy)
to report a vulnerability privately. This project is distributed under the
[MIT License](https://github.com/nihilmagnum/s3-refcheck/blob/main/LICENSE).
