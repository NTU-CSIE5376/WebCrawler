"""Connection pooling, transaction retries, and shard dispatch for ingestion."""
from __future__ import annotations

import logging
import re
import time
from abc import ABC, abstractmethod
from collections import defaultdict
from threading import local
from typing import Generic, TypeVar

import psycopg2
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql.psycopg2 import PGDialect_psycopg2
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker
from tenacity import before_sleep_log, retry, retry_if_exception, stop_after_attempt, wait_exponential, wait_random_exponential

from libs.db.sharding.history_partition import ensure_partitions, missing_partition_target

LOGGER = logging.getLogger("ingestor")
_DIALECT = PGDialect_psycopg2(dbapi=psycopg2)
EXISTING_URL_LOOKUP_BATCH_SIZE = 50000
MAX_URL_LEN = 2500
Result = TypeVar("Result")


def _connection_error(exc: Exception, raw_connection=None) -> bool:
    """YugabyteDB-only retry predicate for this ingestor's YSQL/psycopg2 connection."""
    original = exc.orig if isinstance(exc, DBAPIError) else exc
    sqlstate = getattr(original, "pgcode", None)
    if sqlstate:
        if sqlstate == "08007":  # Transaction resolution unknown: do not replay.
            return False
        return sqlstate.startswith("08") or sqlstate in {"57P01", "57P02", "57P03"}
    if isinstance(exc, DBAPIError) and exc.connection_invalidated:
        return True
    if raw_connection is None and isinstance(original, psycopg2.OperationalError):
        return True  # Connection acquisition failed; no transaction exists yet.
    return _DIALECT.is_disconnect(original, raw_connection, None)


def _transaction_aborted(exc: Exception) -> bool:
    """Only explicit server aborts are safe to replay, including at COMMIT.

    Do not infer an abort from timeout messages or lost commit acknowledgments:
    replaying an uncertain commit can double additive inlink/fetch counters.
    """
    original = exc.orig if isinstance(exc, DBAPIError) else exc
    return getattr(original, "pgcode", None) in {"40001", "40P01"}


def _duplicate_write_rpc(exc: Exception) -> bool:
    """Recognize Yugabyte's specific retryable-RPC replay error, not XX000 generally.

    This is safe to replay only before COMMIT, after rolling back the whole
    explicit transaction. A replicated RPC is not proof of a committed SQL
    transaction, nor is it proof that a COMMIT did not take effect.
    """
    original = exc.orig if isinstance(exc, DBAPIError) else exc
    if getattr(original, "pgcode", None) != "XX000":
        return False
    message = getattr(getattr(original, "diag", None), "message_primary", None) or str(original)
    return re.fullmatch(
        r"Duplicate request \d+ from client "
        r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12} "
        r"\(min running \d+\)", message.strip(),
    ) is not None


def _retryable_execution_error(exc: Exception) -> bool:
    return _connection_error(exc) or _duplicate_write_rpc(exc)

class _TimedCursor:
    """Record statement wall time without logging SQL or URL values."""

    def __init__(self, cursor, observer, classify):
        self.cursor = cursor
        self.observer = observer
        self.classify = classify

    def __getattr__(self, name):
        return getattr(self.cursor, name)

    def execute(self, query, *args, **kwargs):
        prefix = query[:1024].decode(errors="replace") if isinstance(query, bytes) else str(query)[:1024]
        prefix = prefix.lstrip().lower()
        if prefix.startswith("insert into url_state_history_"):
            stage = "history_insert"
        else:
            stage = self.classify(prefix)
        started = time.monotonic()
        try:
            return self.cursor.execute(query, *args, **kwargs)
        finally:
            self.observer(stage, time.monotonic() - started)


class IngestionDatabase(ABC, Generic[Result]):
    """Run a component's SQL in shared, retryable batch transactions."""

    def __init__(self, Session=None, *, dsn: str | None = None, pool_size: int = 1):
        self._engine = None
        if dsn is not None:
            self._engine = create_engine(
                dsn, pool_pre_ping=True, pool_recycle=1800, pool_size=pool_size, max_overflow=0,
                connect_args={"keepalives": 1, "keepalives_idle": 30,
                              "keepalives_interval": 5, "keepalives_count": 5},
            )
            Session = sessionmaker(bind=self._engine, autoflush=False, future=True)
        self.Session = Session
        # Parallel discovery transactions log into independent timing samples.
        self._timing = local()

    @property
    def timing_observer(self):
        return getattr(self._timing, "observer", None)

    @timing_observer.setter
    def timing_observer(self, observer):
        self._timing.observer = observer

    def close(self) -> None:
        if self._engine is not None:
            self._engine.dispose()

    @abstractmethod
    def write_shard(self, cur, shard_id: int, items: list[tuple[int, dict]]) -> list[tuple[int, Result]]:
        """Write one shard using the supplied transaction cursor.

        Return results keyed by their original batch positions. The caller owns
        the transaction and may rerun the hook after a confirmed abort.
        """

    @abstractmethod
    def statement_stage(self, prefix: str) -> str:
        """Name the timing stage for a lowercase SQL prefix or return `other_sql`."""

    def _tcur(self, shard_id: int) -> str:
        return f"url_state_current_{shard_id:03d}"

    def _this(self, shard_id: int) -> str:
        return f"url_state_history_{shard_id:03d}"

    @staticmethod
    def _chunks(items: list[str], size: int):
        for offset in range(0, len(items), size):
            yield items[offset:offset + size]

    def process_batch(self, recs: list[dict]) -> list[Result | None]:
        """Ingest one batch; if it fails only because a ``*_history`` month
        partition is missing, create that month's partition for every shard in
        the batch and retry once, so ingestion does not wait on the accounting
        pass to provision it."""
        try:
            return self._process_batch_once(recs)
        except Exception as e:
            target = missing_partition_target(str(e))
            if target is None:
                raise
        parent, month = target
        table = parent[: -len("_000")]
        shard_ids = {int(rec["shard_id"]) for rec in recs} | {int(parent[-3:])}
        try:
            created = ensure_partitions(
                self.Session, [f"{table}_{sid:03d}" for sid in shard_ids], [month]
            )
            LOGGER.warning(
                "ingest.history_partition_provisioned",
                extra={
                    "event": "ingest.history_partition_provisioned",
                    "table": table,
                    "month": f"{month:%Y-%m}",
                    "created": len(created),
                },
            )
        except Exception as e:
            # Most likely another ingestor created the same partition first;
            # the retry below tells whether the partition is there now.
            LOGGER.warning(
                "ingest.history_partition_provision_error",
                extra={"event": "ingest.history_partition_provision_error", "error": str(e)},
            )
        return self._process_batch_once(recs)

    @retry(
        retry=retry_if_exception(_transaction_aborted),
        stop=stop_after_attempt(3),
        wait=wait_random_exponential(multiplier=0.2, max=2),
        before_sleep=before_sleep_log(LOGGER, logging.WARNING),
        reraise=True,
    )
    def _process_batch_once(self, recs: list[dict]) -> list[Result | None]:
        """Retry confirmed aborts in a fresh transaction, with bounded jitter.

        Connection failures and exact duplicate-write-RPC errors are retried
        only during execution by _execute_batch; an uncertain COMMIT still
        escapes without replay.
        """
        sess, results = self._execute_batch(recs)
        try:
            # Keep COMMIT outside the connection retry: a lost acknowledgment
            # may mean the additive counters were already committed. Only an
            # explicit serialization/deadlock abort is eligible for replay.
            started = time.monotonic()
            sess.commit()
            if self.timing_observer is not None:
                self.timing_observer("commit", time.monotonic()-started)
            return results
        finally:
            sess.close()

    @retry(
        retry=retry_if_exception(_retryable_execution_error),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=0.2),
        before_sleep=before_sleep_log(LOGGER, logging.WARNING),
        reraise=True,
    )
    def _execute_batch(self, recs: list[dict]):
        """Execute shard writes in a fresh transaction and return the open session."""
        by_shard: dict[int, list[tuple[int, dict]]] = defaultdict(list)
        for i, rec in enumerate(recs):
            if len(rec.get("url", "")) > MAX_URL_LEN:
                continue
            by_shard[int(rec["shard_id"])].append((i, rec))

        results: list[Result | None] = [None] * len(recs)
        raw_connection = None
        sess = self.Session()
        try:
            sess.begin()
            connection = sess.connection().connection
            raw_connection = connection.driver_connection
            with connection.cursor() as raw_cur:
                cur = raw_cur
                if self.timing_observer is not None:
                    cur = _TimedCursor(raw_cur, self.timing_observer, self.statement_stage)
                for sid, items in by_shard.items():
                    for idx, result in self.write_shard(cur, sid, items):
                        results[idx] = result
            return sess, results
        except Exception as exc:
            if _connection_error(exc, raw_connection):
                # Raw cursor calls bypass SQLAlchemy's disconnect handling.
                sess.invalidate()
            else:
                sess.close()  # Roll back non-connection failures normally.
            raise
