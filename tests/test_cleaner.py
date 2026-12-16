import asyncio
import json
import os
import sys
import tempfile
import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import boto3
import pytest
from botocore.exceptions import ClientError
from minio import Minio
from minio.datatypes import Object
from minio.deleteobjects import DeleteError, DeleteObject
from minio.error import S3Error
from moto import mock_aws
from moto.server import ThreadedMotoServer
from mypy_boto3_s3 import S3Client
from sqlalchemy import Engine, create_engine, insert
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from s3_refcheck import (
    AccessDeniedError,
    CleanupError,
    Finding,
    ObjectChangedError,
    PlanChangedError,
    S3Cleaner,
    StorageError,
)
from s3_refcheck.cli import _client, main


class Base(DeclarativeBase):
    pass


class Asset(Base):
    __tablename__ = "assets"

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str | None]
    url: Mapped[str | None]


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> Iterator[S3Client]:
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("MOTO_S3_DEFAULT_MAX_KEYS", "2")
    with mock_aws():
        client = boto3.client("s3")
        client.create_bucket(Bucket="media")
        yield client
        client.close()


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    db = create_engine(f"sqlite:///{tmp_path / 'test.db'}")
    Base.metadata.create_all(db)
    yield db
    db.dispose()


@pytest.fixture(params=["boto3", "minio"])
def minio_host(request: pytest.FixtureRequest) -> Iterator[str | None]:
    if request.param == "boto3":
        yield None
        return
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        yield f"{host}:{port}"
    finally:
        server.stop()


@pytest.fixture
def client(s3: S3Client, minio_host: str | None) -> S3Client | Minio:
    if minio_host is None:
        return s3
    return Minio(minio_host, access_key="test", secret_key="test", secure=False, region="us-east-1")


async def test_scan_respects_scope_and_deduplicates_keys(
    s3: S3Client, engine: Engine, client: S3Client | Minio
):
    for key in ["pics/a b.png ", "pics/x?#+%", "pics/unused", "pics/sub/unused", "other"]:
        s3.put_object(Bucket="media", Key=key, Body=b"abc")
    with engine.begin() as conn:
        conn.execute(
            insert(Asset),
            [
                {"key": "pics/x?#+%", "url": "/media/pics/a%20b.png%20?v=1#anchor"},
                {"key": "pics/a b.png ", "url": None},
                {"key": "pics/absent", "url": "/media/pics/absent"},
                {"key": None, "url": ""},
                {"key": "pics/sub/missing", "url": "/media/other"},
            ],
        )
    cleaner = S3Cleaner(
        client=client,
        engine=engine,
        bucket="media",
        references=[Asset.key, Asset.url],
        prefix="pics/",
        root_only=True,
        url_prefix="/media/",
        min_age=timedelta(0),
    )
    findings: list[Finding] = []
    report = await cleaner.scan(on_finding=findings.append)
    assert report.total_objects == 3
    assert report.referenced_objects == 2
    assert report.orphaned_objects == report.missing_keys == 1
    assert report.reclaimable_bytes == 3
    assert findings == [
        Finding(kind="missing", key="pics/absent", size_bytes=None),
        Finding(kind="orphan", key="pics/unused", size_bytes=3),
    ]


async def test_recheck_before_deleting(s3: S3Client, engine: Engine, client: S3Client | Minio):
    for key in ["old", "new", "unused"]:
        s3.put_object(Bucket="media", Key=key, Body=b"a")
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="old"))
    recent = await S3Cleaner(
        client=client, engine=engine, bucket="media", references=[Asset.key]
    ).scan()
    assert recent.recent_objects == 2 and recent.confirmation is None
    cleaner = S3Cleaner(
        client=client, engine=engine, bucket="media", references=[Asset.key], min_age=timedelta(0)
    )
    first = await cleaner.scan()
    assert first.confirmation
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="new"))
    with pytest.raises(PlanChangedError):
        await cleaner.clean(first.confirmation)
    second = await cleaner.scan()
    assert second.confirmation
    s3.put_object(Bucket="media", Key="unused", Body=b"b")
    with pytest.raises(PlanChangedError):
        await cleaner.clean(second.confirmation)
    final = await cleaner.scan()
    assert final.confirmation and final.total_objects == 3
    assert await cleaner.clean(final.confirmation) == 1
    assert (await cleaner.scan()).referenced_objects == 2


async def test_cleanup_needs_no_temporary_directory(
    s3: S3Client, engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="keep"))
    for key in ["keep", "remove"]:
        s3.put_object(Bucket="media", Key=key, Body=b"data")
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path / "unavailable"))
    db = create_async_engine(engine.url.set(drivername="sqlite+aiosqlite"))
    try:
        cleaner = S3Cleaner(
            client=s3, engine=db, bucket="media", references=[Asset.key], min_age=timedelta(0)
        )
        threads: list[int] = []
        report = await cleaner.scan(on_finding=lambda _: threads.append(threading.get_ident()))
        assert report.confirmation
        assert await cleaner.clean(report.confirmation) == 1
        assert threads and threading.get_ident() not in threads
    finally:
        await db.dispose()


async def test_disk_scan_matches_memory_and_cleans_up(
    s3: S3Client, engine: Engine, client: S3Client | Minio, tmp_path: Path
):
    with engine.begin() as conn:
        conn.execute(insert(Asset), [{"key": key} for key in ["keep", "keep", "gone", "gone"]])
    for key in ["keep", "unused", "another"]:
        s3.put_object(Bucket="media", Key=key, Body=b"data")
    directory = tmp_path / "inventory"
    directory.mkdir()

    def cleaner(spill_dir: Path | None) -> S3Cleaner:
        return S3Cleaner(
            client=client,
            engine=engine,
            bucket="media",
            references=[Asset.key],
            min_age=timedelta(0),
            spill_dir=spill_dir,
        )

    findings: list[Finding] = []
    expected = await cleaner(None).scan(on_finding=findings.append)
    on_disk = cleaner(directory)
    actual: list[Finding] = []

    def record(finding: Finding) -> None:
        assert any(directory.iterdir())
        actual.append(finding)

    assert await on_disk.scan(on_finding=record) == expected
    assert actual == findings
    assert not any(directory.iterdir())
    assert expected.confirmation
    assert await on_disk.clean(expected.confirmation) == 2
    assert not any(directory.iterdir())


async def test_cleanup_preserves_distinct_line_endings(
    s3: S3Client, engine: Engine, client: S3Client | Minio
):
    for key in ["name\nfile", "name\rfile", "unused"]:
        s3.put_object(Bucket="media", Key=key, Body=key.encode())
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="name\nfile"))
    cleaner = S3Cleaner(
        client=client, engine=engine, bucket="media", references=[Asset.key], min_age=timedelta(0)
    )
    report = await cleaner.scan()
    assert report.confirmation
    assert await cleaner.clean(report.confirmation) == 2
    remaining = s3.list_objects_v2(Bucket="media").get("Contents", [])
    assert [obj.get("Key") for obj in remaining] == ["name\nfile"]


@pytest.mark.parametrize("minio_host", ["minio"], indirect=True)
@pytest.mark.parametrize("key", ["a/../b", "   "])
async def test_minio_blocks_only_unaddressable_orphans(
    s3: S3Client, engine: Engine, client: Minio, key: str
):
    for name in ["keep", "unused", key]:
        s3.put_object(Bucket="media", Key=name, Body=b"data")
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="keep"))
    cleaner = S3Cleaner(
        client=client, engine=engine, bucket="media", references=[Asset.key], min_age=timedelta(0)
    )
    report = await cleaner.scan()
    assert report.orphaned_objects == 2 and report.confirmation is None
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key=key))
    assert (await cleaner.scan()).confirmation


async def test_no_matching_references(s3: S3Client, engine: Engine):
    s3.put_object(Bucket="media", Key="file", Body=b"data")
    cleaner = S3Cleaner(
        client=s3, engine=engine, bucket="media", references=[Asset.url], min_age=timedelta(0)
    )
    report = await cleaner.scan()
    assert report.orphaned_objects == 1 and report.confirmation is None
    with pytest.raises(CleanupError):
        await cleaner.clean("")
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(url="https://cdn.example.org/file"))
    with pytest.raises(ValueError, match="URL prefix"):
        await cleaner.scan()


def test_relative_url_prefix_cannot_strip_raw_keys(s3: S3Client, engine: Engine):
    with pytest.raises(ValueError, match="URL prefix"):
        S3Cleaner(
            client=s3, engine=engine, bucket="media", references=[Asset.key], url_prefix="images/"
        )


@pytest.mark.parametrize("path", ["dir/%2e%2e/photo.jpg", "photo.jpg "])
async def test_ambiguous_url_blocks_cleanup_before_scope_filtering(
    s3: S3Client, engine: Engine, path: str
):
    for key in ["keep", "photo.jpg"]:
        s3.put_object(Bucket="media", Key=key, Body=b"photo")
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="keep"))
    cleaner = S3Cleaner(
        client=s3,
        engine=engine,
        bucket="media",
        references=[Asset.key, Asset.url],
        root_only=True,
        url_prefix="https://cdn.example.org/media/",
        min_age=timedelta(0),
    )
    report = await cleaner.scan()
    assert report.confirmation
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(url=f"https://cdn.example.org/media/{path}"))
    with pytest.raises(ValueError, match="URL"):
        await cleaner.clean(report.confirmation)
    assert s3.list_objects_v2(Bucket="media")["KeyCount"] == 2


@pytest.mark.parametrize("stage", ["list", "callback", "delete"])
async def test_cancellation_waits_for_in_flight_work(
    s3: S3Client, engine: Engine, stage: str, tmp_path: Path
):
    for key in ["keep", "first", "second"]:
        s3.put_object(Bucket="media", Key=key, Body=b"data")
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="keep"))
    directory = tmp_path / "inventory"
    directory.mkdir()
    cleaner = S3Cleaner(
        client=s3,
        engine=engine,
        bucket="media",
        references=[Asset.key],
        min_age=timedelta(0),
        spill_dir=directory,
    )
    report = await cleaner.scan()
    assert report.confirmation
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()
    calls = []

    def block(*args, **kwargs):
        calls.append(stage)
        loop.call_soon_threadsafe(started.set)
        assert release.wait(timeout=5)

    if stage == "callback":
        task = asyncio.create_task(cleaner.scan(on_finding=block))
    else:
        operation = "ListObjectsV2" if stage == "list" else "DeleteObjects"
        s3.meta.events.register(f"before-call.s3.{operation}", block)
        task = asyncio.create_task(cleaner.clean(report.confirmation))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        for _ in range(2):
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == [stage]
    assert not any(directory.iterdir())
    remaining = s3.list_objects(Bucket="media", MaxKeys=10).get("Contents", [])
    assert len(remaining) == (1 if stage == "delete" else 3)


@pytest.mark.parametrize("disk", [False, True])
async def test_duplicate_s3_key_blocks_cleanup(engine: Engine, tmp_path: Path, disk: bool):
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="keep"))
    client = Mock()
    client.meta.endpoint_url = "https://s3.example.org"
    obj = {"Key": "old", "ETag": "a", "Size": 1, "LastModified": datetime(2000, 1, 1, tzinfo=UTC)}
    pages = [{"Contents": [obj, {**obj, "Key": "keep"}]}]
    client.get_paginator.return_value.paginate.return_value = pages
    cleaner = S3Cleaner(
        client=client,
        engine=engine,
        bucket="media",
        references=[Asset.key],
        spill_dir=tmp_path if disk else None,
    )
    report = await cleaner.scan()
    assert report.confirmation
    pages.append({"Contents": [obj]})
    with pytest.raises(StorageError):
        await cleaner.clean(report.confirmation)
    client.delete_objects.assert_not_called()


@pytest.mark.parametrize("disk", [False, True])
async def test_delete_uses_etags_and_retries_only_temporary_failures(
    engine: Engine, tmp_path: Path, disk: bool
):
    with engine.begin() as conn:
        conn.execute(insert(Asset), [{"key": "0000"}, {"key": "absent"}])
    client = Mock()
    client.meta.endpoint_url = "https://s3.example.org"
    objects = [
        {
            "Key": f"{i:04d}",
            "Size": 1,
            "LastModified": datetime(2000, 1, 1, tzinfo=UTC),
            "ETag": f'"etag-{i}"',
        }
        for i in range(1002)
    ]
    client.get_paginator.return_value.paginate.return_value = [
        {"Contents": objects[:1000]},
        {
            "Contents": [
                *objects[1000:],
                {**objects[0], "Key": "recent", "LastModified": datetime.now(UTC)},
            ]
        },
    ]
    client.delete_objects.side_effect = [
        {
            "Deleted": [{"Key": obj["Key"]} for obj in objects[1:1000]],
            "Errors": [{"Key": "1000", "Code": "SlowDown"}],
        },
        {"Deleted": [{"Key": "1000"}]},
        {"Errors": [{"Key": "1001", "Code": "PreconditionFailed"}]},
    ]
    cleaner = S3Cleaner(
        client=client,
        engine=engine,
        bucket="media",
        references=[Asset.key],
        spill_dir=tmp_path if disk else None,
    )
    findings: list[Finding] = []
    report = await cleaner.scan(on_finding=findings.append)
    assert report.confirmation
    assert report.recent_objects == report.missing_keys == 1
    client.get_paginator.return_value.paginate.return_value.reverse()
    with pytest.raises(ObjectChangedError, match="PreconditionFailed"):
        await cleaner.clean(report.confirmation)
    batches = [call.kwargs["Delete"]["Objects"] for call in client.delete_objects.call_args_list]
    assert {obj["Key"] for batch in batches for obj in batch} == {
        finding.key for finding in findings if finding.kind == "orphan"
    }
    assert len(batches[0]) == 1000
    assert batches[1:] == [
        [{"Key": "1000", "ETag": '"etag-1000"'}],
        [{"Key": "1001", "ETag": '"etag-1001"'}],
    ]


async def test_minio_rechecks_etags_before_retrying_failed_keys(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
):
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="keep"))
    client = Minio("storage.example.org")
    objects = [
        Object("media", key, datetime(2000, 1, 1, tzinfo=UTC), etag=key, size=1)
        for key in ["keep", "first", "second"]
    ]
    monkeypatch.setattr(client, "list_objects", Mock(return_value=objects))
    changed = Object("media", "second", etag="replacement")
    stat = Mock(side_effect=[objects[1], objects[2], changed])
    remove = Mock(return_value=iter([DeleteError("SlowDown", None, "second", None)]))
    monkeypatch.setattr(client, "stat_object", stat)
    monkeypatch.setattr(client, "remove_objects", remove)
    cleaner = S3Cleaner(client=client, engine=engine, bucket="media", references=[Asset.key])
    report = await cleaner.scan()
    assert report.confirmation
    with pytest.raises(ObjectChangedError, match="Object changed.*second"):
        await cleaner.clean(report.confirmation)
    remove.assert_called_once_with("media", [DeleteObject("first"), DeleteObject("second")])
    assert [call.args[1] for call in stat.call_args_list] == ["first", "second", "second"]


async def test_minio_stops_on_denied_individual_delete(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
):
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="keep"))
    client = Minio("storage.example.org")
    objects = {
        key: Object("media", key, datetime(2000, 1, 1, tzinfo=UTC), etag=key, size=1)
        for key in ["keep", "single\rfile", "other"]
    }
    failure = S3Error(Mock(), "AccessDenied", "Forbidden", "media", None, None)
    batch = Mock(return_value=[])
    monkeypatch.setattr(client, "list_objects", Mock(return_value=list(objects.values())))
    monkeypatch.setattr(client, "stat_object", Mock(side_effect=lambda bucket, key: objects[key]))
    monkeypatch.setattr(client, "remove_object", Mock(side_effect=failure))
    monkeypatch.setattr(client, "remove_objects", batch)
    cleaner = S3Cleaner(client=client, engine=engine, bucket="media", references=[Asset.key])
    report = await cleaner.scan()
    assert report.confirmation
    with pytest.raises(AccessDeniedError) as caught:
        await cleaner.clean(report.confirmation)
    assert caught.value.__cause__ is failure
    batch.assert_not_called()


async def test_missing_key_does_not_hide_access_denied(
    s3: S3Client, engine: Engine, monkeypatch: pytest.MonkeyPatch
):
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="keep"))
    for key in ["keep", "missing", "denied"]:
        s3.put_object(Bucket="media", Key=key, Body=b"data")
    errors = [{"Key": "missing", "Code": "NoSuchKey"}, {"Key": "denied", "Code": "AccessDenied"}]
    delete = Mock(return_value={"Errors": errors})
    monkeypatch.setattr(s3, "delete_objects", delete)
    cleaner = S3Cleaner(
        client=s3, engine=engine, bucket="media", references=[Asset.key], min_age=timedelta(0)
    )
    report = await cleaner.scan()
    assert report.confirmation
    with pytest.raises(AccessDeniedError):
        await cleaner.clean(report.confirmation)
    delete.assert_called_once()


async def test_scan_translates_sdk_errors(
    client: S3Client | Minio, engine: Engine, monkeypatch: pytest.MonkeyPatch
):
    if isinstance(client, Minio):
        failure = S3Error(Mock(), "AccessDenied", "private data", "media", None, None)
        monkeypatch.setattr(client, "list_objects", Mock(side_effect=failure))
    else:
        failure = ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "private data"}}, "ListObjectsV2"
        )
        monkeypatch.setattr(client, "get_paginator", Mock(side_effect=failure))
    cleaner = S3Cleaner(client=client, engine=engine, bucket="media", references=[Asset.key])
    with pytest.raises(AccessDeniedError) as caught:
        await cleaner.scan()
    assert caught.value.__cause__ is failure
    assert "private data" not in str(caught.value)


def test_minio_endpoint_requires_a_host():
    with pytest.raises(ValueError, match="endpoint-url"), _client("minio", "http:///"):
        pass


def test_cli_keeps_storage_response_out_of_errors(
    s3: S3Client,
    engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    failure = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "private request data"}}, "ListObjectsV2"
    )
    monkeypatch.setattr(s3, "get_paginator", Mock(side_effect=failure))
    monkeypatch.setattr(boto3, "client", Mock(return_value=s3))
    monkeypatch.setenv("DATABASE_URL", str(engine.url))
    monkeypatch.setattr(
        sys, "argv", ["s3-refcheck", "--bucket", "media", "--reference", "assets.key"]
    )

    with pytest.raises(SystemExit) as stopped:
        main()
    assert stopped.value.code == 1
    error = capsys.readouterr().err
    assert "AccessDenied" in error
    assert "private request data" not in error


def test_cli_requires_a_writable_directory_only_in_disk_mode(
    s3: S3Client,
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    unavailable = str(tmp_path / "unavailable")
    monkeypatch.setattr(tempfile, "tempdir", unavailable)
    monkeypatch.setenv("DATABASE_URL", str(engine.url))
    args = ["s3-refcheck", "--bucket", "media", "--reference", "assets.key"]
    monkeypatch.setattr(sys, "argv", args)
    main()
    assert json.loads(capsys.readouterr().out)["total_objects"] == 0

    monkeypatch.setattr(sys, "argv", [*args, "--spill-dir", unavailable])
    with pytest.raises(SystemExit) as stopped:
        main()
    assert stopped.value.code == 1
    assert unavailable in capsys.readouterr().err


def test_cli_with_async_engine(
    s3: S3Client,
    engine: Engine,
    minio_host: str | None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    with engine.begin() as conn:
        conn.execute(insert(Asset).values(key="pics:v1/a://b"))
    for key in ["pics:v1/a://b", "remove"]:
        s3.put_object(Bucket="media", Key=key, Body=b"data")
    monkeypatch.setenv("DATABASE_URL", str(engine.url.set(drivername="sqlite+aiosqlite")))
    args = [
        "s3-refcheck",
        "--bucket",
        "media",
        "--reference",
        "main.assets.key",
        "--min-age-hours",
        "0",
    ]
    if minio_host is not None:
        args.extend(["--backend", "minio", "--endpoint-url", f"HTTP://{minio_host}"])
    args.extend(["--spill-dir", str(tmp_path)])
    details = tmp_path / "report.jsonl"
    monkeypatch.setattr(sys, "argv", [*args, "--details", str(details)])
    main()
    report = json.loads(capsys.readouterr().out)
    assert json.loads(details.read_text()) == {"key": "remove", "kind": "orphan", "size_bytes": 4}
    if os.name == "posix":
        assert details.stat().st_mode & 0o077 == 0
    assert s3.list_objects_v2(Bucket="media")["KeyCount"] == 2
    monkeypatch.setattr(sys, "argv", [*args, "--apply", report["confirmation"]])
    main()
    assert json.loads(capsys.readouterr().out) == {"deleted": 1}
    assert [obj.get("Key") for obj in s3.list_objects_v2(Bucket="media").get("Contents", [])] == [
        "pics:v1/a://b"
    ]
