"""Schema deduction in ``pw.io.postgres.read``: with ``schema`` omitted, the
columns, their types, their nullability and the primary key come from the
PostgreSQL catalog."""

import copy
import datetime
import json
import logging
import multiprocessing
import uuid

import pytest
from utils import POSTGRES_SETTINGS, POSTGRES_WITH_TLS_SETTINGS

import pathway as pw
from pathway.internals import dtype as dt
from pathway.tests.utils import FileLinesNumberChecker, run, wait_result_with_checker

pytestmark = pytest.mark.xdist_group("postgres")


def read_rows(path) -> list[dict]:
    with open(path) as f:
        return [json.loads(line) for line in f]


def test_psql_schema_deduction_follows_the_read_type_conversion(postgres, tmp_path):
    enum_name = f"mood_{uuid.uuid4().hex[:8]}"
    domain_name = f"positive_{uuid.uuid4().hex[:8]}"
    postgres.execute_sql(f"CREATE TYPE {enum_name} AS ENUM ('happy', 'sad')")
    postgres.execute_sql(
        f"CREATE DOMAIN {domain_name} AS INTEGER NOT NULL CHECK (VALUE > 0)"
    )
    ddl = f"""
        CREATE TABLE {{t}} (
            id BIGINT,
            part SMALLINT,
            flag BOOLEAN NOT NULL,
            amount NUMERIC,
            ratio REAL NOT NULL,
            label VARCHAR(10) NOT NULL,
            code UUID,
            mood {enum_name},
            positive {domain_name},
            payload JSONB,
            raw BYTEA,
            created_at TIMESTAMP,
            updated_at TIMESTAMPTZ,
            day DATE,
            elapsed INTERVAL,
            tags TEXT[],
            matrix INT[][] NOT NULL,
            PRIMARY KEY (id, part)
        )
    """
    try:
        with postgres.temporary_table(ddl_fmt=ddl) as table_name:
            postgres.execute_sql(
                f"""
                INSERT INTO {table_name} VALUES (
                    1, 2, TRUE, 12.5, 0.25, 'abc',
                    'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'happy', 7,
                    '{{"k": [1, 2]}}', '\\x0102', '2026-01-02 03:04:05',
                    '2026-01-02 03:04:05+00', '2026-01-02', '1 day 2 hours',
                    ARRAY['x', NULL], ARRAY[[1, 2], [3, 4]]
                )
                """
            )
            table = pw.io.postgres.read(
                postgres_settings=POSTGRES_SETTINGS,
                table_name=table_name,
                mode="static",
            )

            expected_dtypes = {
                "id": dt.INT,
                "part": dt.INT,
                "flag": dt.BOOL,
                "amount": dt.Optional(dt.FLOAT),
                "ratio": dt.FLOAT,
                "label": dt.STR,
                "code": dt.Optional(dt.STR),
                "mood": dt.Optional(dt.STR),
                # A NOT NULL constraint of the domain makes the column
                # non-nullable too.
                "positive": dt.INT,
                "payload": dt.Optional(dt.JSON),
                "raw": dt.Optional(dt.BYTES),
                "created_at": dt.Optional(dt.DATE_TIME_NAIVE),
                "updated_at": dt.Optional(dt.DATE_TIME_UTC),
                "day": dt.Optional(dt.DATE_TIME_NAIVE),
                "elapsed": dt.Optional(dt.DURATION),
                "tags": dt.Optional(dt.List(dt.Optional(dt.STR))),
                "matrix": dt.List(dt.List(dt.Optional(dt.INT))),
            }
            assert dict(table.schema._dtypes()) == expected_dtypes
            assert table.schema.primary_key_columns() == ["id", "part"]

            output_path = tmp_path / "out.jsonl"
            pw.io.jsonlines.write(table, output_path)
            run()

            [row] = read_rows(output_path)
            assert row["id"] == 1
            assert row["part"] == 2
            assert row["flag"] is True
            assert row["amount"] == 12.5
            assert row["label"] == "abc"
            assert row["code"] == "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
            assert row["mood"] == "happy"
            assert row["positive"] == 7
            assert row["payload"] == {"k": [1, 2]}
            assert row["day"] == "2026-01-02T00:00:00.000000000"
            assert row["tags"] == ["x", None]
            assert row["matrix"] == [[1, 2], [3, 4]]
    finally:
        postgres.execute_sql(f"DROP TYPE IF EXISTS {enum_name}")
        postgres.execute_sql(f"DROP DOMAIN IF EXISTS {domain_name}")


def test_psql_schema_deduction_matches_the_explicit_schema(postgres, tmp_path):
    """The deduced schema of a table is the one a user would write by hand,
    including the usual ``id`` primary key column, and reading with it gives
    the same rows."""

    class UsersSchema(pw.Schema):
        id: int = pw.column_definition(primary_key=True)
        login: str
        last_seen_at: int | None

    with postgres.temporary_table(
        ddl_fmt=(
            "CREATE TABLE {t} (id SERIAL PRIMARY KEY, login TEXT NOT NULL, "
            "last_seen_at BIGINT)"
        )
    ) as table_name:
        postgres.execute_sql(
            f"INSERT INTO {table_name} (login, last_seen_at) "
            "VALUES ('alice', 100), ('bob', NULL)"
        )
        deduced = pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS, table_name=table_name, mode="static"
        )
        explicit = pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS,
            table_name=table_name,
            schema=UsersSchema,
            mode="static",
        )
        assert deduced.schema._dtypes() == explicit.schema._dtypes()
        assert deduced.schema.primary_key_columns() == ["id"]
        deduced_path = tmp_path / "deduced.jsonl"
        explicit_path = tmp_path / "explicit.jsonl"
        pw.io.jsonlines.write(deduced, deduced_path)
        pw.io.jsonlines.write(explicit, explicit_path)
        run()

        def rows(path):
            return sorted(
                ((r["id"], r["login"], r["last_seen_at"]) for r in read_rows(path)),
            )

        assert rows(deduced_path) == [(1, "alice", 100), (2, "bob", None)]
        assert rows(deduced_path) == rows(explicit_path)


def test_psql_schema_deduction_logs_a_pastable_schema(postgres, caplog):
    with postgres.temporary_table(
        ddl_fmt="CREATE TABLE {t} (key INT PRIMARY KEY, value TEXT)"
    ) as table_name:
        with caplog.at_level(logging.INFO):
            pw.io.postgres.read(
                postgres_settings=POSTGRES_SETTINGS,
                table_name=table_name,
                mode="static",
            )
    [record] = [r for r in caplog.records if "Deduced the schema" in r.message]
    assert f"public.{table_name}" in record.message
    class_definition = record.message.split(":\n", 1)[1]
    namespace: dict = {"pw": pw}
    exec(class_definition, namespace)
    assert namespace["DeducedSchema"].primary_key_columns() == ["key"]
    assert namespace["DeducedSchema"].typehints() == {"key": int, "value": str | None}


def test_psql_schema_deduction_streaming_reads_changes(postgres, tmp_path):
    with postgres.temporary_table(
        ddl_fmt="CREATE TABLE {t} (key INT PRIMARY KEY, value TEXT NOT NULL)"
    ) as table_name:
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'one'), (2, 'two')")
        with postgres.publication(table_name) as publication_name:
            table = pw.io.postgres.read(
                postgres_settings=POSTGRES_SETTINGS,
                table_name=table_name,
                mode="streaming",
                publication_name=publication_name,
                autocommit_duration_ms=10,
            )
            output_path = tmp_path / "out.jsonl"
            pw.io.jsonlines.write(table, output_path)
            process = multiprocessing.get_context("fork").Process(target=run)
            process.start()
            try:
                wait_result_with_checker(
                    FileLinesNumberChecker(output_path, 2), 30, target=None
                )
                # An update reaches the reader as the primary key of the row,
                # so it only works if the deduction found the key.
                postgres.execute_sql(
                    f"UPDATE {table_name} SET value = 'uno' WHERE key = 1"
                )
                postgres.execute_sql(f"DELETE FROM {table_name} WHERE key = 2")
                wait_result_with_checker(
                    FileLinesNumberChecker(output_path, 5), 30, target=None
                )
            finally:
                process.terminate()
                process.join(timeout=10)

    state: dict = {}
    for row in read_rows(output_path):
        if row["diff"] == 1:
            state[row["key"]] = row["value"]
        elif state.get(row["key"]) == row["value"]:
            del state[row["key"]]
    assert state == {1: "uno"}


def test_psql_schema_deduction_table_without_primary_key(postgres, tmp_path, caplog):
    with postgres.temporary_table(
        ddl_fmt="CREATE TABLE {t} (value TEXT NOT NULL)"
    ) as table_name:
        postgres.execute_sql(f"INSERT INTO {table_name} VALUES ('a'), ('a'), ('b')")
        table = pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS, table_name=table_name, mode="static"
        )
        assert table.schema.primary_key_columns() is None
        output_path = tmp_path / "out.jsonl"
        pw.io.jsonlines.write(table, output_path)
        run()
        # Rust log records are delivered asynchronously; run() flushes them.
        assert "has no primary key" in caplog.text
    assert sorted(r["value"] for r in read_rows(output_path)) == ["a", "a", "b"]


def test_psql_schema_deduction_custom_schema_name(postgres, tmp_path):
    schema_name = f"deduction_{uuid.uuid4().hex[:8]}"
    postgres.execute_sql(f"CREATE SCHEMA {schema_name}")
    try:
        # The same table name in the default schema has different columns:
        # the deduction must look into the requested schema only.
        with postgres.temporary_table(
            ddl_fmt="CREATE TABLE {t} (other BOOLEAN)"
        ) as table_name:
            postgres.execute_sql(
                f"CREATE TABLE {schema_name}.{table_name} "
                "(key INT PRIMARY KEY, created DATE NOT NULL)"
            )
            postgres.execute_sql(
                f"INSERT INTO {schema_name}.{table_name} VALUES (1, '2026-03-04')"
            )
            table = pw.io.postgres.read(
                postgres_settings=POSTGRES_SETTINGS,
                table_name=table_name,
                schema_name=schema_name,
                mode="static",
            )
            assert dict(table.schema._dtypes()) == {
                "key": dt.INT,
                "created": dt.DATE_TIME_NAIVE,
            }
            output_path = tmp_path / "out.jsonl"
            pw.io.jsonlines.write(table, output_path)
            run()
        [row] = read_rows(output_path)
        assert row["key"] == 1
        assert row["created"] == "2026-03-04T00:00:00.000000000"
    finally:
        postgres.execute_sql(f"DROP SCHEMA IF EXISTS {schema_name} CASCADE")


def test_psql_schema_deduction_rejects_non_existent_table(postgres):
    with pytest.raises(ValueError, match="does not exist"):
        pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS,
            table_name=postgres.random_table_name(),
            mode="static",
        )


def test_psql_schema_deduction_rejects_unreadable_column_type(postgres):
    with postgres.temporary_table(
        ddl_fmt="CREATE TABLE {t} (key INT PRIMARY KEY, price MONEY)"
    ) as table_name:
        with pytest.raises(ValueError, match=r"price.*'money'.*explicit schema"):
            pw.io.postgres.read(
                postgres_settings=POSTGRES_SETTINGS,
                table_name=table_name,
                mode="static",
            )


@pytest.mark.parametrize(
    "column_name",
    ['"_metadata"', '"has space"', '"class"'],
)
def test_psql_schema_deduction_rejects_unusable_column_names(postgres, column_name):
    with postgres.temporary_table(
        ddl_fmt=f"CREATE TABLE {{t}} (key INT PRIMARY KEY, {column_name} TEXT)"
    ) as table_name:
        with pytest.raises(ValueError, match="explicit schema"):
            pw.io.postgres.read(
                postgres_settings=POSTGRES_SETTINGS,
                table_name=table_name,
                mode="static",
            )


def test_psql_schema_deduction_rejects_persistence(postgres, tmp_path):
    with postgres.temporary_table(
        ddl_fmt="CREATE TABLE {t} (key INT PRIMARY KEY)"
    ) as table_name:
        table = pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS,
            table_name=table_name,
            mode="static",
            name="deduced",
        )
        pw.io.jsonlines.write(table, tmp_path / "out.jsonl")
        persistence_config = pw.persistence.Config(
            pw.persistence.Backend.filesystem(tmp_path / "pstorage")
        )
        with pytest.raises(Exception, match="cannot be used with persistence"):
            run(persistence_config=persistence_config)


def test_psql_schema_deduction_reads_datetime_columns(postgres, tmp_path):
    with postgres.temporary_table(
        ddl_fmt="CREATE TABLE {t} (key INT PRIMARY KEY, at TIMESTAMPTZ NOT NULL)"
    ) as table_name:
        postgres.execute_sql(
            f"INSERT INTO {table_name} VALUES (1, '2026-05-06 07:08:09+02')"
        )
        table = pw.io.postgres.read(
            postgres_settings=POSTGRES_SETTINGS, table_name=table_name, mode="static"
        )
        result = table.select(hour=table.at.dt.hour())
        output_path = tmp_path / "out.jsonl"
        pw.io.jsonlines.write(result, output_path)
        run()
    expected = datetime.datetime(2026, 5, 6, 5, 8, 9, tzinfo=datetime.timezone.utc)
    assert [r["hour"] for r in read_rows(output_path)] == [expected.hour]


def test_psql_schema_deduction_uses_the_tls_settings(postgres_with_tls, tmp_path):
    """The deduction connects the way the reader does: this server accepts
    TLS connections only, so the deduction works with sslmode="require" and
    must fail with sslmode="disable"."""
    with postgres_with_tls.temporary_table(
        ddl_fmt="CREATE TABLE {t} (key INT PRIMARY KEY, value TEXT NOT NULL)"
    ) as table_name:
        postgres_with_tls.execute_sql(f"INSERT INTO {table_name} VALUES (1, 'one')")

        settings = copy.deepcopy(POSTGRES_WITH_TLS_SETTINGS)
        settings["sslmode"] = "disable"
        with pytest.raises(ValueError, match="Failed to deduce the schema"):
            pw.io.postgres.read(
                postgres_settings=settings, table_name=table_name, mode="static"
            )

        settings["sslmode"] = "require"
        table = pw.io.postgres.read(
            postgres_settings=settings, table_name=table_name, mode="static"
        )
        assert dict(table.schema._dtypes()) == {"key": dt.INT, "value": dt.STR}
        output_path = tmp_path / "out.jsonl"
        pw.io.jsonlines.write(table, output_path)
        run()
    assert [(r["key"], r["value"]) for r in read_rows(output_path)] == [(1, "one")]
