import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

import pytest

from s3_refcheck import CleanupError
from s3_refcheck.sqlite_inventory import SQLiteInventory


async def test_cancellation_waits_for_queued_cleanup(tmp_path: Path):
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
    closing = asyncio.Event()
    release = threading.Event()

    async def use_inventory() -> None:
        async with SQLiteInventory.temporary(tmp_path):
            loop.run_in_executor(None, release.wait, 5)
            closing.set()

    task = asyncio.create_task(use_inventory())
    try:
        await asyncio.wait_for(closing.wait(), timeout=5)
        for _ in range(2):
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not any(tmp_path.iterdir())


async def test_relative_directory_is_removed_after_chdir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.chdir(tmp_path)
    async with SQLiteInventory.temporary(Path("scratch")):
        monkeypatch.chdir(scratch)
    assert not any(scratch.iterdir())


async def test_temporary_directory_cleanup_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    failure = PermissionError("access denied")
    with pytest.raises(CleanupError) as caught:
        async with SQLiteInventory.temporary(tmp_path):
            monkeypatch.setattr(TemporaryDirectory, "cleanup", Mock(side_effect=failure))
    assert caught.value.__cause__ is failure
