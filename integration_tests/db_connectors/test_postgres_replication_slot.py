"""Streaming reads of ``pw.io.postgres.read`` from a replication slot managed by
the user, and the persistence they enable.

Every persisted run is a fresh ``subprocess.Popen`` (not a fork), so that no
engine state of an earlier run leaks into the next one; this mirrors the MySQL
and MongoDB streaming-persistence tests.
"""

import json
import os
import subprocess
import sys
import textwrap
import time

import pytest
from utils import POSTGRES_SETTINGS

import pathway as pw
from pathway.tests.utils import FileLinesNumberChecker, run

pytestmark = pytest.mark.xdist_group("postgres")

_WORKER_SCRIPT = textwrap.dedent(
    """\
    import json
    import sys

    cfg = json.loads(sys.argv[1])

    import pathway as pw
    from pathway.tests.utils import run

    if cfg["primary_key"]:
        class InputSchema(pw.Schema):
            id: int = pw.column_definition(primary_key=True)
            value: str
    else:
        class InputSchema(pw.Schema):
            id: int
            value: str

    table = pw.io.postgres.read(
        postgres_settings=cfg["postgres_settings"],
        table_name=cfg["table_name"],
        schema=InputSchema,
        mode="streaming",
        is_append_only=not cfg["primary_key"],
        publication_name=cfg["publication_name"],
        replication_slot_name=cfg["slot_name"],
        autocommit_duration_ms=10,
        name="postgres_replication_slot_source",
    )
    pw.io.jsonlines.write(table, cfg["output_path"])
    persistence_config = None
    if cfg["pstorage_path"] is not None:
        persistence_config = pw.persistence.Config(
            backend=pw.persistence.Backend.filesystem(cfg["pstorage_path"])
        )
    run(persistence_config=persistence_config)
    """
)


class _Worker:
    """One run of the reading pipeline in a subprocess."""

    def __init__(
        self,
        tmp_path,
        run_name,
        *,
        table_name,
        publication_name,
        slot_name,
        pstorage_path,
        primary_key=True,
    ):
        self.output_path = tmp_path / f"{run_name}.jsonl"
        self.log_path = tmp_path / f"{run_name}.log"
        cfg = json.dumps(
            {
                "postgres_settings": POSTGRES_SETTINGS,
                "table_name": table_name,
                "publication_name": publication_name,
                "slot_name": slot_name,
                "output_path": str(self.output_path),
                "pstorage_path": None if pstorage_path is None else str(pstorage_path),
                "primary_key": primary_key,
            }
        )
        self._log_file = open(self.log_path, "w")
        self.process = subprocess.Popen(
            [sys.executable, "-c", _WORKER_SCRIPT, cfg],
            env=os.environ,
            stdout=self._log_file,
            stderr=subprocess.STDOUT,
        )

    def log(self) -> str:
        return self.log_path.read_text()

    def wait_for_rows(self, n_rows, timeout_sec=90):
        checker = FileLinesNumberChecker(self.output_path, n_rows)
        deadline = time.monotonic() + timeout_sec
        while not checker():
            if self.process.poll() is not None:
                raise AssertionError(
                    f"The pipeline exited with {self.process.returncode} before "
                    f"producing {n_rows} rows. Log:\n{self.log()}"
                )
            if time.monotonic() > deadline:
                raise AssertionError(
                    f"Timed out waiting for {n_rows} rows. "
                    f"{checker.provide_information_on_failure()}\nLog:\n{self.log()}"
                )
            time.sleep(0.1)

    def stop(self, persistence_flush_sec=5.0):
        """Let the engine persist the last checkpoint, then terminate."""
        time.sleep(persistence_flush_sec)
        self.close()

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self._log_file.close()

    def wait_for_failure(self, timeout_sec=90) -> str:
        try:
            self.process.wait(timeout=timeout_sec)
        except subprocess.TimeoutExpired:
            self.close()
            raise AssertionError(
                f"The pipeline did not fail within {timeout_sec} s. Log:\n{self.log()}"
            )
        self._log_file.close()
        assert self.process.returncode != 0, self.log()
        return self.log()

    def rows(self):
        rows = []
        if self.output_path.exists():
            with open(self.output_path) as f:
                for line in f:
                    row = json.loads(line)
                    rows.append((row["id"], row["value"], row["diff"]))
        return sorted(rows)


def _run_until(worker, n_rows):
    try:
        worker.wait_for_rows(n_rows)
        worker.stop()
    finally:
        worker.close()
    return worker.rows()


def test_postgres_replication_slot_persistence_resumes_from_saved_position(
    tmp_path, postgres
):
    pstorage_path = tmp_path / "PStorage"
    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, value TEXT NOT NULL)"
        ) as table_name,
        postgres.publication(table_name) as publication_name,
        postgres.replication_slot() as slot_name,
    ):
        initial_slot_lsn = postgres.replication_slot_confirmed_flush_lsn(slot_name)
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")

        # Run 1: the initial snapshot, then a change streamed while running.
        worker = _Worker(
            tmp_path,
            "run_1",
            table_name=table_name,
            publication_name=publication_name,
            slot_name=slot_name,
            pstorage_path=pstorage_path,
        )
        try:
            worker.wait_for_rows(2)
            postgres.execute_sql(f"INSERT INTO {table_name} VALUES (3, 'c')")
            worker.wait_for_rows(3)
            # The persisted positions are confirmed to the slot, so that
            # PostgreSQL can recycle the WAL before them.
            deadline = time.monotonic() + 60
            while (
                postgres.replication_slot_confirmed_flush_lsn(slot_name)
                == initial_slot_lsn
            ):
                assert time.monotonic() < deadline, worker.log()
                time.sleep(0.5)
            worker.stop()
        finally:
            worker.close()
        assert worker.rows() == [(1, "a", 1), (2, "b", 1), (3, "c", 1)]
        assert "managed by the user" in worker.log()

        # Changes made while the pipeline is stopped.
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (4, 'd')")
        postgres.execute_sql(f"UPDATE {table_name} SET value = 'aa' WHERE id = 1")
        postgres.execute_sql(f"DELETE FROM {table_name} WHERE id = 2")

        # Run 2: only the changes since run 1, the table is not read again.
        rows = _run_until(
            _Worker(
                tmp_path,
                "run_2",
                table_name=table_name,
                publication_name=publication_name,
                slot_name=slot_name,
                pstorage_path=pstorage_path,
            ),
            4,
        )
        assert rows == [
            (1, "a", -1),
            (1, "aa", 1),
            (2, "b", -1),
            (4, "d", 1),
        ]

        # Run 3: nothing has changed, nothing is delivered.
        worker = _Worker(
            tmp_path,
            "run_3",
            table_name=table_name,
            publication_name=publication_name,
            slot_name=slot_name,
            pstorage_path=pstorage_path,
        )
        try:
            postgres.execute_sql(f"INSERT INTO {table_name} VALUES (5, 'e')")
            worker.wait_for_rows(1)
            worker.stop()
        finally:
            worker.close()
        assert worker.rows() == [(5, "e", 1)]


def test_postgres_replication_slot_persistence_keeps_rows_without_primary_key_exact(
    tmp_path, postgres
):
    pstorage_path = tmp_path / "PStorage"
    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT NOT NULL, value TEXT NOT NULL)"
        ) as table_name,
        postgres.publication(table_name) as publication_name,
        postgres.replication_slot() as slot_name,
    ):
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (1, 'a')")

        def worker(run_name):
            return _Worker(
                tmp_path,
                run_name,
                table_name=table_name,
                publication_name=publication_name,
                slot_name=slot_name,
                pstorage_path=pstorage_path,
                primary_key=False,
            )

        assert _run_until(worker("run_1"), 2) == [(1, "a", 1), (1, "a", 1)]

        # A transaction with several rows, some of them identical, made while
        # the pipeline is stopped.
        postgres.execute_sql(
            f"BEGIN; INSERT INTO {table_name} VALUES (2, 'b'), (2, 'b'); "
            f"INSERT INTO {table_name} VALUES (3, 'c'); COMMIT;"
        )
        assert _run_until(worker("run_2"), 3) == [
            (2, "b", 1),
            (2, "b", 1),
            (3, "c", 1),
        ]

        # A new row gets a key of its own: it neither replaces a restored row
        # nor is it replaced by one, so the run reports only its insertion.
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (4, 'd')")
        assert _run_until(worker("run_3"), 1) == [(4, "d", 1)]


def test_postgres_replication_slot_truncate_after_restart_deletes_restored_rows(
    tmp_path, postgres
):
    pstorage_path = tmp_path / "PStorage"
    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, value TEXT NOT NULL)"
        ) as table_name,
        postgres.publication(table_name) as publication_name,
        postgres.replication_slot() as slot_name,
    ):
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")

        def worker(run_name):
            return _Worker(
                tmp_path,
                run_name,
                table_name=table_name,
                publication_name=publication_name,
                slot_name=slot_name,
                pstorage_path=pstorage_path,
            )

        assert _run_until(worker("run_1"), 2) == [(1, "a", 1), (2, "b", 1)]
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (3, 'c')")

        run_2 = worker("run_2")
        try:
            run_2.wait_for_rows(1)
            postgres.execute_sql(f"TRUNCATE {table_name}")
            run_2.wait_for_rows(4)
            run_2.stop()
        finally:
            run_2.close()
        assert run_2.rows() == [
            (1, "a", -1),
            (2, "b", -1),
            (3, "c", -1),
            (3, "c", 1),
        ]


def test_postgres_replication_slot_without_persistence(tmp_path, postgres):
    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, value TEXT NOT NULL)"
        ) as table_name,
        postgres.publication(table_name) as publication_name,
        postgres.replication_slot() as slot_name,
    ):
        initial_slot_lsn = postgres.replication_slot_confirmed_flush_lsn(slot_name)
        assert initial_slot_lsn is not None
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'a')")

        def worker(run_name):
            return _Worker(
                tmp_path,
                run_name,
                table_name=table_name,
                publication_name=publication_name,
                slot_name=slot_name,
                pstorage_path=None,
            )

        run_1 = worker("run_1")
        try:
            run_1.wait_for_rows(1)
            postgres.execute_sql(f"INSERT INTO {table_name} VALUES (2, 'b')")
            postgres.execute_sql(f"UPDATE {table_name} SET value = 'aa' WHERE id = 1")
            run_1.wait_for_rows(4)
            run_1.stop(persistence_flush_sec=1.0)
        finally:
            run_1.close()
        assert run_1.rows() == [(1, "a", -1), (1, "a", 1), (1, "aa", 1), (2, "b", 1)]

        # The slot outlives the pipeline: it is the user's.
        slot_lsn = postgres.replication_slot_confirmed_flush_lsn(slot_name)
        assert slot_lsn is not None

        # Without persistence, every run reads the table from scratch.
        assert _run_until(worker("run_2"), 2) == [(1, "aa", 1), (2, "b", 1)]


def _wait_for_slot_past(postgres, slot_name_getter, other_table, worker):
    """Keep writing to a table outside the publication until the slot confirms
    a position past the first of those writes."""
    postgres.execute_sql(f"INSERT INTO {other_table} VALUES (0)")
    target_lsn = postgres.current_wal_lsn()
    deadline = time.monotonic() + 90
    n_writes = 1
    while True:
        slot_name = slot_name_getter()
        slot_lsn = (
            None
            if slot_name is None
            else postgres.replication_slot_confirmed_flush_lsn(slot_name)
        )
        if slot_lsn is not None and slot_lsn >= target_lsn:
            return
        if time.monotonic() >= deadline:
            try:
                diagnostics = (
                    None
                    if slot_name is None
                    else postgres.replication_slot_diagnostics(slot_name)
                )
            except Exception as exc:
                diagnostics = f"Could not query slot diagnostics: {exc}"
            raise AssertionError(
                f"The slot stays at {slot_lsn} behind {target_lsn}. "
                f"Slot and sender positions: {diagnostics}. Log:\n{worker.log()}"
            )
        postgres.execute_sql(f"INSERT INTO {other_table} VALUES ({n_writes})")
        n_writes += 1
        time.sleep(0.5)


def test_postgres_replication_slot_advances_while_table_is_idle(tmp_path, postgres):
    pstorage_path = tmp_path / "PStorage"
    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, value TEXT NOT NULL)"
        ) as table_name,
        postgres.temporary_table("CREATE TABLE {t} (id BIGINT)") as other_table,
        postgres.publication(table_name) as publication_name,
        postgres.replication_slot() as slot_name,
    ):
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'a')")

        def worker(run_name):
            return _Worker(
                tmp_path,
                run_name,
                table_name=table_name,
                publication_name=publication_name,
                slot_name=slot_name,
                pstorage_path=pstorage_path,
            )

        run_1 = worker("run_1")
        try:
            run_1.wait_for_rows(1)
            # Only the rest of the database is written: the slot still moves,
            # so that PostgreSQL can recycle the WAL.
            _wait_for_slot_past(postgres, lambda: slot_name, other_table, run_1)
            # A change after the confirmed position is still delivered.
            postgres.execute_sql(f"INSERT INTO {table_name} VALUES (2, 'b')")
            run_1.wait_for_rows(2)
            _wait_for_slot_past(postgres, lambda: slot_name, other_table, run_1)
            run_1.stop()
        finally:
            run_1.close()
        assert run_1.rows() == [(1, "a", 1), (2, "b", 1)]

        # The run resumes from the position saved while the table was idle.
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (3, 'c')")
        assert _run_until(worker("run_2"), 1) == [(3, "c", 1)]


def test_postgres_temporary_slot_advances_while_table_is_idle(tmp_path, postgres):
    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, value TEXT NOT NULL)"
        ) as table_name,
        postgres.temporary_table("CREATE TABLE {t} (id BIGINT)") as other_table,
        postgres.publication(table_name) as publication_name,
    ):
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'a')")
        worker = _Worker(
            tmp_path,
            "run",
            table_name=table_name,
            publication_name=publication_name,
            slot_name=None,
            pstorage_path=None,
        )
        try:
            worker.wait_for_rows(1)
            _wait_for_slot_past(
                postgres,
                lambda: postgres.temporary_replication_slot_for(table_name),
                other_table,
                worker,
            )
            postgres.execute_sql(f"INSERT INTO {table_name} VALUES (2, 'b')")
            worker.wait_for_rows(2)
            worker.stop(persistence_flush_sec=0.0)
        finally:
            worker.close()
        assert worker.rows() == [(1, "a", 1), (2, "b", 1)]


def test_postgres_replication_slot_resume_fails_when_slot_moved_past_saved_position(
    tmp_path, postgres
):
    pstorage_path = tmp_path / "PStorage"
    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, value TEXT NOT NULL)"
        ) as table_name,
        postgres.publication(table_name) as publication_name,
        postgres.replication_slot() as slot_name,
    ):
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'a')")

        def worker(run_name):
            return _Worker(
                tmp_path,
                run_name,
                table_name=table_name,
                publication_name=publication_name,
                slot_name=slot_name,
                pstorage_path=pstorage_path,
            )

        assert _run_until(worker("run_1"), 1) == [(1, "a", 1)]

        # Another consumer confirms a change the pipeline has never seen: it
        # can no longer be streamed from the slot.
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (2, 'b')")
        postgres.execute_sql(
            f"SELECT pg_replication_slot_advance('{slot_name}', pg_current_wal_lsn())"
        )

        run_2 = worker("run_2")
        log = run_2.wait_for_failure()
        assert "has already confirmed the changes" in log, log
        assert run_2.rows() == []


def test_postgres_replication_slot_must_exist(tmp_path, postgres):
    class InputSchema(pw.Schema):
        id: int = pw.column_definition(primary_key=True)

    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY)"
        ) as table_name,
        postgres.publication(table_name) as publication_name,
    ):
        table = pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS,
            table_name=table_name,
            schema=InputSchema,
            publication_name=publication_name,
            replication_slot_name="pw_test_slot_that_does_not_exist",
        )
        pw.io.null.write(table)
        with pytest.raises(Exception, match="does not exist"):
            run()


def test_postgres_replication_slot_must_use_pgoutput(tmp_path, postgres):
    class InputSchema(pw.Schema):
        id: int = pw.column_definition(primary_key=True)

    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY)"
        ) as table_name,
        postgres.publication(table_name) as publication_name,
        postgres.replication_slot(plugin="test_decoding") as slot_name,
    ):
        table = pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS,
            table_name=table_name,
            schema=InputSchema,
            publication_name=publication_name,
            replication_slot_name=slot_name,
        )
        pw.io.null.write(table)
        with pytest.raises(Exception, match="requires 'pgoutput'"):
            run()


def test_postgres_temporary_slot_with_persistence_asks_for_replication_slot(
    tmp_path, postgres
):
    class InputSchema(pw.Schema):
        id: int = pw.column_definition(primary_key=True)

    with (
        postgres.temporary_table(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY)"
        ) as table_name,
        postgres.publication(table_name) as publication_name,
    ):
        table = pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS,
            table_name=table_name,
            schema=InputSchema,
            publication_name=publication_name,
            name="postgres_temporary_slot_source",
        )
        pw.io.null.write(table)
        persistence_config = pw.persistence.Config(
            backend=pw.persistence.Backend.filesystem(tmp_path / "PStorage")
        )
        with pytest.raises(Exception, match="replication_slot_name"):
            run(persistence_config=persistence_config)


def test_postgres_replication_slot_is_rejected_in_static_mode(postgres):
    class InputSchema(pw.Schema):
        id: int = pw.column_definition(primary_key=True)

    with pytest.raises(ValueError, match="not needed for the static mode"):
        pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS,
            table_name="unused",
            schema=InputSchema,
            mode="static",
            replication_slot_name="unused",
        )
