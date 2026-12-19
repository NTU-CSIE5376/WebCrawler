"""Run one independent discovery pipeline per shard of a destination owner."""
from contextlib import ExitStack
import logging
import multiprocessing
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import time

import pyarrow.compute as pc
import pyarrow.parquet as pq
from sqlalchemy.engine import make_url

from libs.ipc.folder_reader import FolderReader, Progress
from libs.ipc.jsonio import atomic_write_json
from libs.ipc.parquet import read_parquet_batches, routed_files
from libs.stats.delta_writer import StatsDeltaWriter
from ..libs.config import _load_inline_scorers, _load_trap_filter
from ..libs.worker import ShardWriter
from .service import DiscoveryIngestor, FILTER_CACHE_CAPACITY


LOGGER = logging.getLogger("discovery_ingestor")
MAX_STAGED_FOLDERS = 4


def workspace_for(checkpoint):
    return checkpoint.progress.path.with_suffix(".shards")


def _mark(progress):
    state = progress.state
    return state["date"] or "", state["time"] or ""


class ShardCheckpoint:
    def __init__(self, path, owner_mark):
        self.progress = Progress(str(path))
        if owner_mark > _mark(self.progress):
            self.advance(*owner_mark)

    def advance(self, date, bucket):
        if (date, bucket) > _mark(self.progress):
            self.progress.state = {"date": date, "time": bucket}
            atomic_write_json(str(self.progress.path), self.progress.state)


def _partition(source, destination, workspace, shards):
    """Publish a complete folder after all shard files close."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=workspace) as temporary:
        payload = Path(temporary) / "payload"
        payload.mkdir()
        for shard in shards:
            (payload / f"{shard:03d}").mkdir()
        with ExitStack() as stack:
            writers = {}
            for path in routed_files(source, "discovery"):
                for batch in read_parquet_batches(path, "discovery"):
                    ids = batch["shard_id"]
                    for shard in pc.unique(ids).to_pylist():
                        if shard not in shards:
                            raise ValueError(f"unexpected shard {shard} in {source}")
                        chunk = batch.filter(pc.equal(ids, shard))
                        if shard not in writers:
                            target = payload / f"{shard:03d}" / "discovery-routed.parquet"
                            writers[shard] = stack.enter_context(pq.ParquetWriter(target, chunk.schema))
                        writers[shard].write_batch(chunk, row_group_size=chunk.num_rows)
        payload.rename(destination)


def _staged(input_dir):
    return sorted(path for path in input_dir.glob("*/*") if path.is_dir())


def _run_shard(raw, owner, shards_per_owner, shard, shard_count, lock_dir, checkpoint,
               input_dir, database_factory, scorers, dsn, finished, cancelled):
    settings = raw["discovery_ingestor"]
    db = database_factory(dsn, raw, pool_size=1, scorers=scorers)
    try:
        service = DiscoveryIngestor(
            ShardWriter(db, owner, shards_per_owner, lock_dir, True, shard_id=shard),
            StatsDeltaWriter(settings["stats_dir"]),
            checkpoint,
            trap_filter=_load_trap_filter(raw, owner, shard_id=shard),
            distinct_url_limit=int(settings.get("distinct_urls_per_shard", 64000)),
            max_buffer_bytes=int(settings.get("max_buffer_mib", 2048)) * 1024**2 // shard_count,
            idle_seconds=float(settings.get("idle_flush_seconds", 600)),
            max_age_seconds=float(settings.get("max_buffer_age_seconds", 600)),
            dedicated=True,
            filter_cache_capacity=max(1, FILTER_CACHE_CAPACITY // shard_count),
        )
        try:
            while not cancelled.is_set():
                # Read the flag before listing so the final scan follows the last publication.
                draining = finished.is_set()
                for folder in _staged(input_dir):
                    if cancelled.is_set():
                        break
                    date, bucket = folder.parent.name, folder.name
                    if not service.seen(date, bucket):
                        service.process_folder(folder / f"{shard:03d}", date, bucket)
                if cancelled.is_set():
                    break
                service.flush_if_due()
                if draining:
                    service.close()
                    return
                cancelled.wait(float(settings.get("poll_seconds", 1)))
        finally:
            service.shutdown()
    finally:
        db.close()


def _acknowledge(checkpoint, shard_checkpoints, input_dir):
    floor = _mark(checkpoint.progress)
    mark = min(max(floor, _mark(Progress(str(child.progress.path)))) for child in shard_checkpoints)
    if mark > floor:
        checkpoint.advance(*mark)
    for folder in _staged(input_dir):
        if (folder.parent.name, folder.name) <= mark:
            shutil.rmtree(folder)


def run_dedicated(raw, owner, shards_per_owner, shards, lock_dir, checkpoint, reader, workspace,
                  database_factory, stopping):
    settings = raw["discovery_ingestor"]
    hosts = settings.get("database", {}).get("hosts", [])
    if not isinstance(hosts, list) or any(not isinstance(host, str) or not host.strip() for host in hosts):
        raise ValueError("discovery database hosts must be a list of nonempty hostnames")
    dsn = str(raw["postgres"]["dsn"])
    endpoint = make_url(dsn)
    workspace.mkdir(parents=True, exist_ok=True)
    input_dir = workspace / "input"
    input_dir.mkdir(exist_ok=True)
    active = workspace / "active"
    scorers = _load_inline_scorers(raw)
    checkpoints = [ShardCheckpoint(workspace / f"{shard:03d}.json", _mark(checkpoint.progress))
                   for shard in shards]
    staged = _staged(input_dir)
    scanned = Progress(str(workspace / "input-cursor.json"))
    high_water = max([_mark(checkpoint.progress), *((p.parent.name, p.name) for p in staged)])
    scanned.state = dict(zip(("date", "time"), high_water))
    source = FolderReader(str(reader.base), scanned, reader.interval_minutes,
                          close_grace_minutes=reader.close_grace_minutes)
    # Fork before any Arrow work or database connections, sharing the read-only ranker.
    context = multiprocessing.get_context("fork")
    finished, cancelled = context.Event(), context.Event()
    processes = []
    try:
        active.touch()
        for shard, shard_checkpoint in zip(shards, checkpoints, strict=True):
            shard_dsn = (endpoint.set(host=hosts[shard % len(hosts)]).render_as_string(hide_password=False)
                         if hosts else dsn)
            child = context.Process(
                name=f"discovery-shard-{shard:03d}", target=_run_shard,
                args=(raw, owner, shards_per_owner, shard, len(shards), lock_dir, shard_checkpoint,
                      input_dir, database_factory, scorers, shard_dsn, finished, cancelled),
            )
            child.start()
            processes.append(child)
        while not stopping():
            if any(child.exitcode is not None for child in processes):
                raise RuntimeError("dedicated discovery shard stopped before the drain")
            _acknowledge(checkpoint, checkpoints, input_dir)
            if len(_staged(input_dir)) < MAX_STAGED_FOLDERS:
                next_folder = next(iter(source.iter_ready_folders()), None)
                if next_folder is not None:
                    date, bucket, folder = next_folder
                    _partition(folder, input_dir / date / bucket, workspace, shards)
                    scanned.state = {"date": date, "time": bucket}
                    continue
            time.sleep(float(settings.get("poll_seconds", 1)))
        finished.set()
        while any(child.is_alive() for child in processes):
            if any(child.exitcode not in (None, 0) for child in processes):
                raise RuntimeError("dedicated discovery shard failed during drain")
            _acknowledge(checkpoint, checkpoints, input_dir)
            time.sleep(.1)
        if any(child.exitcode != 0 for child in processes):
            raise RuntimeError("dedicated discovery shard failed during drain")
        _acknowledge(checkpoint, checkpoints, input_dir)
        if _staged(input_dir):
            raise RuntimeError("dedicated discovery drain did not checkpoint all staged folders")
        active.unlink()
        LOGGER.info("dedicated discovery shards drained for owner %s", owner)
    finally:
        cancelled.set()
        for child in processes:
            child.join()
