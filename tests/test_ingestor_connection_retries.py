"""Exercise retry boundaries against real transactions without production writes."""
import sqlite3
from unittest.mock import MagicMock

import psycopg2
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.orm import sessionmaker

from containers.scheduler_ingest.ingestor.libs.database import IngestionDatabase
from containers.scheduler_ingest.ingestor.discovery_ingestor.database import DiscoveryDatabase
from containers.scheduler_ingest.ingestor.discovery_ingestor.service import DiscoveryIngestor
from containers.scheduler_ingest.tests.helpers.parquet_records import write_records
from containers.scheduler_ingest.ingestor.libs.worker import Checkpoint, ShardWriter


class Cursor(sqlite3.Cursor):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class Connection(sqlite3.Connection):
    def cursor(self, *args, **kwargs):
        kwargs.setdefault("factory", Cursor)
        return super().cursor(*args, **kwargs)


class StateError(psycopg2.OperationalError):
    def __init__(self, code, message="query failed"):
        super().__init__(message)
        self.code = code

    @property
    def pgcode(self):
        return self.code


@pytest.fixture
def transaction_db(tmp_path, monkeypatch):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'retry.sqlite'}",
        connect_args={"factory": Connection}, pool_size=1, max_overflow=0,
    )
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE tally (value INTEGER NOT NULL)"))
        conn.execute(text("INSERT INTO tally VALUES (0)"))
    sleep = MagicMock()
    monkeypatch.setattr(IngestionDatabase._execute_batch.retry, "sleep", sleep)
    monkeypatch.setattr(IngestionDatabase._process_batch_once.retry, "sleep", sleep)
    db = DiscoveryDatabase(sessionmaker(bind=engine, autoflush=False))
    invalidations = []
    event.listen(engine, "invalidate", lambda *args: invalidations.append(args))
    yield db, engine, sleep, invalidations
    engine.dispose()


def value(engine):
    with engine.connect() as conn:
        return conn.scalar(text("SELECT value FROM tally"))


def link(shard=1):
    return {"url": f"https://example.test/{shard}", "status": "new", "shard_id": shard}


@pytest.mark.parametrize("wrapped", [False, True])
@pytest.mark.parametrize("message", ["connection already closed", "cursor already closed"])
def test_disconnect_retries_entire_transaction_and_discards_connection(transaction_db, wrapped, message):
    db, engine, sleep, invalidations = transaction_db
    connections = []
    calls = []

    def bulk(cur, shard, items):
        connections.append(cur.connection)
        calls.append(shard)
        cur.execute("UPDATE tally SET value=value+1")
        if len(calls) == 2:
            # SQLAlchemy's psycopg2 dialect treats both messages as disconnects.
            error = psycopg2.InterfaceError(message)
            if wrapped:
                error = InterfaceError(None, None, error)
            raise error
        return [(idx, True) for idx, rec in items]

    db.write_shard = bulk
    assert db.process_batch([link(1), link(2)]) == [True, True]
    assert calls == [1, 2, 1, 2]
    assert connections[0] is connections[1]
    assert connections[2] is connections[3]
    assert connections[0] is not connections[2]
    assert len(invalidations) == 1
    assert value(engine) == 2  # Failed attempt's increments were rolled back.
    sleep.assert_called_once_with(0.2)


def test_checkout_disconnect_gets_a_fresh_session(transaction_db):
    db, engine, sleep, invalidations = transaction_db
    checkouts = []

    def checkout(*args):
        checkouts.append(args)
        if len(checkouts) == 1:
            raise OperationalError(None, None, psycopg2.OperationalError("connection refused"))

    event.listen(engine, "checkout", checkout)
    db.write_shard = lambda cur, shard, items: [(idx, True) for idx, rec in items]
    assert db.process_batch([link()]) == [True]
    assert len(checkouts) == 2
    sleep.assert_called_once_with(0.2)


def test_exhaustion_is_bounded_and_preserves_original_error(transaction_db):
    db, engine, sleep, invalidations = transaction_db
    error = psycopg2.InterfaceError("connection already closed")
    calls = []

    def bulk(cur, shard, items):
        calls.append(cur.connection)
        cur.execute("UPDATE tally SET value=value+1")
        raise error

    db.write_shard = bulk
    with pytest.raises(psycopg2.InterfaceError) as caught:
        db.process_batch([link()])
    assert caught.value is error
    assert len(calls) == len(invalidations) == 3
    assert len({id(conn) for conn in calls}) == 3
    assert [call.args[0] for call in sleep.call_args_list] == [0.2, 0.4]
    assert value(engine) == 0


@pytest.mark.parametrize("error", [
    psycopg2.ProgrammingError("syntax error"),
    StateError("57014"),  # Statement timeout.
    ValueError("invalid record"),
])
def test_non_retryable_errors_are_not_retried(transaction_db, error):
    db, engine, sleep, invalidations = transaction_db
    bulk = MagicMock(side_effect=error)
    db.write_shard = bulk
    with pytest.raises(type(error)) as caught:
        db.process_batch([link()])
    assert caught.value is error
    bulk.assert_called_once()
    sleep.assert_not_called()
    assert not invalidations


@pytest.mark.parametrize("code", ["40001", "40P01"])
@pytest.mark.parametrize("wrapped", [False, True])
def test_confirmed_abort_retries_entire_transaction_after_rollback(transaction_db, code, wrapped):
    db, engine, sleep, invalidations = transaction_db
    calls = []

    def bulk(cur, shard, items):
        calls.append(shard)
        cur.execute("UPDATE tally SET value=value+1")
        if len(calls) == 2:
            error = StateError(code)
            if wrapped:
                error = OperationalError(None, None, error)
            raise error
        return [(idx, True) for idx, _ in items]

    db.write_shard = bulk
    assert db.process_batch([link(1), link(2)]) == [True, True]
    assert calls == [1, 2, 1, 2]
    assert value(engine) == 2  # No duplicated increments from the failed attempt.
    assert not invalidations  # An aborted transaction is not a broken connection.
    sleep.assert_called_once()
    assert 0 <= sleep.call_args.args[0] <= 0.2


@pytest.mark.parametrize("code", ["40001", "40P01"])
def test_confirmed_abort_exhaustion_rolls_back_and_stays_bounded(transaction_db, code):
    db, engine, sleep, invalidations = transaction_db
    error = StateError(code)
    calls = []

    def bulk(cur, shard, items):
        calls.append(shard)
        cur.execute("UPDATE tally SET value=value+1")
        raise error

    db.write_shard = bulk
    with pytest.raises(StateError) as caught:
        db.process_batch([link()])
    assert caught.value is error
    assert calls == [1, 1, 1]
    assert value(engine) == 0
    assert not invalidations
    assert len(sleep.call_args_list) == 2
    for call, cap in zip(sleep.call_args_list, [0.2, 0.4]):
        assert 0 <= call.args[0] <= cap


@pytest.mark.parametrize("code", ["40001", "40P01"])
def test_explicit_commit_abort_can_retry_without_replaying_a_success(transaction_db, monkeypatch, code):
    db, engine, sleep, invalidations = transaction_db
    original_commit = engine.dialect.do_commit
    commits = []

    def bulk(cur, shard, items):
        cur.execute("UPDATE tally SET value=value+1")
        return [(idx, True) for idx, _ in items]

    def commit(connection):
        commits.append(connection)
        if len(commits) == 1:
            # Server explicitly rejected this COMMIT; it never took effect.
            connection.rollback()
            raise StateError(code)
        return original_commit(connection)

    db.write_shard = bulk
    monkeypatch.setattr(engine.dialect, "do_commit", commit)
    assert db.process_batch([link()]) == [True]
    assert len(commits) == 2
    assert value(engine) == 1
    assert not invalidations
    sleep.assert_called_once()


def test_lost_commit_acknowledgment_never_replays_additive_writes(transaction_db, monkeypatch):
    db, engine, sleep, invalidations = transaction_db
    original_commit = engine.dialect.do_commit
    calls = []

    def bulk(cur, shard, items):
        calls.append(shard)
        cur.execute("UPDATE tally SET value=value+1")
        return [(idx, True) for idx, rec in items]

    def lost_ack(connection):
        original_commit(connection)
        raise psycopg2.OperationalError("server closed the connection unexpectedly")

    db.write_shard = bulk
    monkeypatch.setattr(engine.dialect, "do_commit", lost_ack)
    with pytest.raises((OperationalError, psycopg2.OperationalError)):
        db.process_batch([link()])
    assert value(engine) == 1  # COMMIT succeeded before its acknowledgment was lost.
    assert calls == [1]
    sleep.assert_not_called()


def test_unknown_transaction_status_is_not_retried(transaction_db):
    db, engine, sleep, invalidations = transaction_db
    db.write_shard = MagicMock(side_effect=StateError("08007"))
    with pytest.raises(StateError):
        db.process_batch([link()])
    db.write_shard.assert_called_once()
    sleep.assert_not_called()


def test_service_counts_recovered_records_only_once(transaction_db, tmp_path):
    db, engine, sleep, invalidations = transaction_db
    attempts = []

    def bulk(cur, shard, items):
        cur.execute("UPDATE tally SET value=value+1")
        attempts.append(shard)
        if len(attempts) == 1:
            raise psycopg2.InterfaceError("connection already closed")
        return [(idx, True) for idx, rec in items]

    db.write_shard = bulk
    folder = tmp_path / "folder"
    folder.mkdir()
    write_records(folder, [link()])
    stats = MagicMock()
    checkpoint = Checkpoint(tmp_path/'discovery.json', tmp_path/'legacy.json', tmp_path/'content.json')
    service = DiscoveryIngestor(ShardWriter(db, 0, 16, tmp_path/'locks', True), stats, checkpoint)
    service.process_folder(folder, '20261128', '0000')
    service.close()
    stats.write.assert_called_once()
    counters = stats.write.call_args.kwargs["counters"]
    assert counters["new_links"] == 1
    assert counters.get("ingest_error", 0) == 0
    assert value(engine) == 1


def test_decorator_preserves_method_metadata():
    assert IngestionDatabase._execute_batch.__name__ == "_execute_batch"
    assert IngestionDatabase._execute_batch.__wrapped__.__name__ == "_execute_batch"


DUPLICATE_RPC = (
    "Duplicate request 808693154 from client "
    "fa1feb23-2310-4636-a3ed-6a9294edbf85 (min running 808693136)\n"
)


@pytest.mark.parametrize("wrapped", [False, True])
def test_duplicate_rpc_rolls_back_partial_writes_before_full_retry(transaction_db, wrapped):
    db, engine, sleep, invalidations = transaction_db
    calls = []

    def bulk(cur, shard, items):
        calls.append(shard)
        cur.execute("UPDATE tally SET value=value+1")
        if len(calls) == 2:
            error = StateError("XX000", DUPLICATE_RPC)
            if wrapped:
                error = OperationalError(None, None, error)
            raise error
        return [(idx, True) for idx, _ in items]

    def after_rollback(delay):
        assert value(engine) == 0  # Rollback happened before sleeping/retrying.

    sleep.side_effect = after_rollback
    db.write_shard = bulk
    assert db.process_batch([link(1), link(2)]) == [True, True]
    assert calls == [1, 2, 1, 2]
    assert value(engine) == 2
    assert not invalidations
    sleep.assert_called_once_with(0.2)


def test_duplicate_rpc_exhaustion_stops_without_committing(transaction_db):
    db, engine, sleep, invalidations = transaction_db
    error = StateError("XX000", DUPLICATE_RPC)
    calls = []

    def bulk(cur, shard, items):
        calls.append(shard)
        cur.execute("UPDATE tally SET value=value+1")
        raise error

    db.write_shard = bulk
    with pytest.raises(StateError) as caught:
        db.process_batch([link()])
    assert caught.value is error
    assert calls == [1, 1, 1]
    assert value(engine) == 0
    assert [c.args[0] for c in sleep.call_args_list] == [0.2, 0.4]


@pytest.mark.parametrize("error", [
    StateError("XX000", "unrelated internal error"),
    StateError("XX000", "Duplicate request from an unrelated subsystem"),
    StateError("XX000", DUPLICATE_RPC + "other context"),
    StateError("08007", DUPLICATE_RPC),
    psycopg2.InternalError(DUPLICATE_RPC),  # Message alone is not enough.
])
def test_duplicate_rpc_retry_requires_exact_server_error(transaction_db, error):
    db, engine, sleep, invalidations = transaction_db
    db.write_shard = MagicMock(side_effect=error)
    with pytest.raises(type(error)):
        db.process_batch([link()])
    db.write_shard.assert_called_once()
    sleep.assert_not_called()


def test_duplicate_rpc_at_commit_never_replays_successful_additive_writes(transaction_db, monkeypatch):
    db, engine, sleep, invalidations = transaction_db
    original_commit = engine.dialect.do_commit
    calls = []

    def bulk(cur, shard, items):
        calls.append(shard)
        cur.execute("UPDATE tally SET value=value+1")
        return [(idx, True) for idx, _ in items]

    def uncertain_commit(connection):
        original_commit(connection)
        raise StateError("XX000", DUPLICATE_RPC)

    db.write_shard = bulk
    monkeypatch.setattr(engine.dialect, "do_commit", uncertain_commit)
    with pytest.raises((OperationalError, StateError)):
        db.process_batch([link()])
    assert value(engine) == 1
    assert calls == [1]
    sleep.assert_not_called()


@pytest.mark.parametrize("disconnect_after_provisioning", [False, True])
def test_missing_partition_recovery_preserves_transaction_retry_boundary(
    transaction_db, monkeypatch, disconnect_after_provisioning,
):
    from datetime import datetime, timezone
    from containers.scheduler_ingest.ingestor.libs import database

    db, engine, sleep, invalidations = transaction_db
    attempts = []
    provisioned = []
    missing = (
        'no partition of relation "url_state_history_001" found for row\n'
        'DETAIL: Partition key of the failing row contains (snapshot_at) = '
        '(2026-11-03 01:14:17.513598+00).'
    )

    def bulk(cur, shard, items):
        attempts.append(shard)
        cur.execute("UPDATE tally SET value=value+1")
        if len(attempts) == 1:
            raise psycopg2.errors.CheckViolation(missing)
        if disconnect_after_provisioning and len(attempts) == 2:
            raise psycopg2.InterfaceError("connection already closed")
        return [(idx, True) for idx, _ in items]

    def provision(Session, parents, months):
        # The missing-partition attempt must roll back before provisioning.
        assert value(engine) == 0
        provisioned.append((parents, months))
        return parents

    monkeypatch.setattr(db, "write_shard", bulk)
    monkeypatch.setattr(database, "ensure_partitions", provision)

    assert db.process_batch([link()]) == [True]
    assert value(engine) == 1  # Neither failed attempt increments the counter.
    assert provisioned == [(
        ["url_state_history_001"],
        [datetime(2026, 11, 1, tzinfo=timezone.utc)],
    )]
    assert len(attempts) == 2 + int(disconnect_after_provisioning)
    assert len(invalidations) == int(disconnect_after_provisioning)
    assert sleep.call_count == int(disconnect_after_provisioning)


@pytest.mark.parametrize("mode", ["content", "discovery", "dedicated"])
@pytest.mark.parametrize("code", ["40001", "40P01"])
def test_aborted_batch_is_counted_once_and_next_batch_commits(
    transaction_db, tmp_path, caplog, mode, code
):
    from containers.scheduler_ingest.ingestor.content_ingestor.service import ContentIngestor

    db, engine, sleep, _ = transaction_db
    attempts = []

    def bulk(cur, shard, items):
        cur.execute("UPDATE tally SET value=value+1")
        attempts.append(shard)
        if len(attempts) <= 3:
            raise StateError(code)
        return [(idx, True) for idx, rec in items]

    db.write_shard = bulk
    folder = tmp_path / "folder"
    folder.mkdir()
    discovery = mode != "content"
    rows = [dict(link(), url=f"https://example.test/{i}", status="new" if discovery else "ok")
            for i in range(2)]
    write_records(folder, rows)
    stats = MagicMock()
    checkpoint = Checkpoint(tmp_path/'own.json', tmp_path/'legacy.json', tmp_path/'peer.json')
    writer = ShardWriter(db, 0, 16, tmp_path/'locks', discovery)
    if discovery:
        service = DiscoveryIngestor(writer, stats, checkpoint, distinct_url_limit=1,
                                    dedicated=mode == "dedicated")
    else:
        service = ContentIngestor(writer, stats, checkpoint, batch_size=1)
    caplog.set_level("INFO")
    service.process_folder(folder, '20261128', '0000')
    service.close()
    assert attempts == [1] * 4 and sleep.call_count == 2
    assert value(engine) == 1
    assert checkpoint.progress.seen('20261128', '0000')
    counters = [call.kwargs['counters'] for call in stats.write.call_args_list]
    for key in ("ingest_error", "error_count", "new_links"):
        assert sum(c.get(key, 0) for c in counters) == 1
    errors = [r for r in caplog.records if r.message == "ingest.batch_error"]
    assert len(errors) == 1 and errors[0].skipped and errors[0].shard_id == 1
    assert sum(r.message == 'ingest.shard_write' for r in caplog.records) == 1
    assert sum(r.message.endswith('.batch_done') for r in caplog.records) == 1


def test_writer_keeps_unknown_outcome_fatal(tmp_path):
    db = MagicMock()
    db.process_batch.side_effect = StateError("08007", "transaction resolution unknown")
    writer = ShardWriter(db, 0, 16, tmp_path/'locks', True)
    with pytest.raises(StateError, match="resolution unknown"):
        writer.process_batch([link()])
