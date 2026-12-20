import time

import pytest

from containers.scheduler_ingest.ingestor.discovery_ingestor.dedicated import (
    ShardCheckpoint,
    _acknowledge,
    _partition,
    run_dedicated,
    workspace_for,
)
from containers.scheduler_ingest.ingestor.libs.worker import Checkpoint
from containers.scheduler_ingest.tests.helpers.parquet_records import link, write_records
from libs.ipc.folder_reader import FolderReader, Progress
from libs.ipc.parquet import read_parquet_batches, routed_files


def test_partition_retains_shard_order_and_empty_shards(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    records = [link(f"https://example.test/{n}", sid=n % 2) for n in range(7)]
    write_records(source, records)
    target = tmp_path / "input" / "20000101" / "0000"
    _partition(source, target, tmp_path, range(3))

    for shard in range(3):
        urls = [
            row["url"]
            for path in routed_files(target / f"{shard:03d}", "discovery")
            for batch in read_parquet_batches(path, "discovery", preserve_row_groups=True)
            for row in batch.to_pylist()
        ]
        assert urls == [row["url"] for row in records if row["shard_id"] == shard]


def test_misrouted_folder_is_never_published(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    write_records(source, [link(sid=9)])
    target = tmp_path / "input" / "20000101" / "0000"
    with pytest.raises(ValueError, match="unexpected shard"):
        _partition(source, target, tmp_path, range(2))
    assert not target.exists()


def test_owner_checkpoint_waits_for_all_shards_and_cleanup_waits_for_content(tmp_path):
    checkpoint = Checkpoint(tmp_path / "owner.json", tmp_path / "legacy.json", tmp_path / "content.json")
    shards = [ShardCheckpoint(tmp_path / f"{shard}.json", ("", "")) for shard in range(2)]
    staged = tmp_path / "input" / "20000101" / "0000"
    staged.mkdir(parents=True)
    shards[0].advance("20000101", "0000")
    _acknowledge(checkpoint, shards, tmp_path / "input")
    assert staged.exists()
    assert not checkpoint.progress.seen("20000101", "0000")

    shards[1].advance("20000101", "0000")
    _acknowledge(checkpoint, shards, tmp_path / "input")
    assert not staged.exists()
    assert checkpoint.progress.seen("20000101", "0000")
    assert not Progress(str(tmp_path / "legacy.json")).seen("20000101", "0000")


def test_dedicated_workers_drain_and_allow_shared_restart(tmp_path):
    # The workers open their own database objects after forking.
    class Database:
        def process_batch(self, records):
            for record in records:
                (tmp_path / f"committed-{record['shard_id']}").write_text(record["url"])
            return [False] * len(records)

        def close(self):
            pass

    source = tmp_path / "source" / "20000101" / "0000"
    source.mkdir(parents=True)
    write_records(source, [link("https://example.test/a", sid=0), link("https://example.test/b", sid=1)])
    checkpoint = Checkpoint(tmp_path / "owner.json", tmp_path / "legacy.json", tmp_path / "content.json")
    workspace = workspace_for(checkpoint)
    reader = FolderReader(str(source.parents[1]), checkpoint.progress, 10)
    config = {
        "postgres": {"dsn": "postgresql://localhost/crawler"},
        "trap_filter": {"enabled": False},
        "discovery_ingestor": {"stats_dir": str(tmp_path / "stats"), "poll_seconds": .01},
    }
    deadline = time.monotonic() + 5
    target = workspace / "input" / "20000101" / "0000"

    def stopping():
        if time.monotonic() > deadline:
            raise TimeoutError("folder was not published")
        return target.exists()

    run_dedicated(config, 0, 2, range(2), tmp_path / "locks", checkpoint, reader, workspace,
                  lambda *_args, **_kwargs: Database(), stopping)
    assert checkpoint.progress.seen("20000101", "0000")
    assert not (workspace / "active").exists()
    assert (tmp_path / "committed-0").read_text() == "https://example.test/a"
    assert (tmp_path / "committed-1").read_text() == "https://example.test/b"
