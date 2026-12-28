# Copyright © 2026 Pathway

"""Schema deduction in ``pw.io.sqlite.read``: with ``schema`` omitted, the
columns, their types, their nullability and the primary key come from the
declared column types of the table."""

import json
import pathlib
import sqlite3
import typing

import pytest

import pathway as pw
from pathway.internals import dtype as dt
from pathway.tests.utils import (
    FileLinesNumberChecker,
    needs_multiprocessing_fork,
    wait_result_with_checker,
)


def _create_database(path: pathlib.Path, *statements: str) -> None:
    connection = sqlite3.connect(path)
    for statement in statements:
        connection.execute(statement)
    connection.commit()
    connection.close()


def test_sqlite_schema_deduction_follows_the_type_affinity(tmp_path):
    database_path = tmp_path / "test.db"
    _create_database(
        database_path,
        """
        CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            count BIGINT NOT NULL,
            flag BOOLEAN,
            label VARCHAR(10) NOT NULL,
            note CLOB,
            raw BLOB,
            ratio DOUBLE PRECISION,
            amount DECIMAL(10, 2),
            created_at DATETIME,
            payload JSON,
            day DATE,
            anything,
            doubled INTEGER GENERATED ALWAYS AS (count * 2) VIRTUAL
        )
        """,
    )
    table = pw.io.sqlite.read(database_path, "items")
    assert dict(table.schema._dtypes()) == {
        "id": dt.INT,
        "count": dt.INT,
        "flag": dt.Optional(dt.BOOL),
        "label": dt.STR,
        "note": dt.Optional(dt.STR),
        "raw": dt.Optional(dt.BYTES),
        "ratio": dt.Optional(dt.FLOAT),
        "amount": dt.Optional(dt.FLOAT),
        "created_at": dt.Optional(dt.DATE_TIME_NAIVE),
        "payload": dt.Optional(dt.JSON),
        "day": dt.ANY,
        "anything": dt.ANY,
        "doubled": dt.Optional(dt.INT),
    }
    assert table.schema.primary_key_columns() == ["id"]


def test_sqlite_schema_deduction_composite_primary_key(tmp_path):
    database_path = tmp_path / "test.db"
    _create_database(
        database_path,
        "CREATE TABLE pets (owner TEXT NOT NULL, pet TEXT NOT NULL, age INTEGER, "
        "PRIMARY KEY (owner, pet)) WITHOUT ROWID",
    )
    table = pw.io.sqlite.read(database_path, "pets")
    assert table.schema.primary_key_columns() == ["owner", "pet"]
    assert dict(table.schema._dtypes()) == {
        "owner": dt.STR,
        "pet": dt.STR,
        "age": dt.Optional(dt.INT),
    }


def test_sqlite_schema_deduction_without_primary_key_uses_the_rowid(tmp_path):
    database_path = tmp_path / "test.db"
    _create_database(database_path, "CREATE TABLE logs (message TEXT)")
    table = pw.io.sqlite.read(database_path, "logs")
    assert table.schema.primary_key_columns() is None


def test_sqlite_schema_deduction_rejects_non_existent_table(tmp_path):
    database_path = tmp_path / "test.db"
    _create_database(database_path, "CREATE TABLE logs (message TEXT)")
    with pytest.raises(ValueError, match="does not exist"):
        pw.io.sqlite.read(database_path, "missing")


def test_sqlite_schema_deduction_rejects_unusable_column_name(tmp_path):
    database_path = tmp_path / "test.db"
    _create_database(database_path, 'CREATE TABLE logs ("my message" TEXT)')
    with pytest.raises(ValueError, match="not usable as a Pathway column name"):
        pw.io.sqlite.read(database_path, "logs")


@needs_multiprocessing_fork
def test_sqlite_schema_deduction_reads_the_rows(tmp_path):
    database_path = tmp_path / "test.db"
    output_path = tmp_path / "output.jsonl"
    _create_database(
        database_path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, "
        "active BOOLEAN, seen_at DATETIME, extra)",
        "INSERT INTO users VALUES (1, 'Alice', 1, '2026-01-02 03:04:05', 'x')",
        "INSERT INTO users VALUES (2, 'Bob', NULL, NULL, 5)",
    )
    table = pw.io.sqlite.read(database_path, "users", autocommit_duration_ms=1)
    pw.io.jsonlines.write(table, output_path)
    wait_result_with_checker(FileLinesNumberChecker(output_path, 2), 30)

    with open(output_path) as f:
        rows = sorted((json.loads(line) for line in f), key=lambda r: r["id"])
    assert [
        (row["id"], row["name"], row["active"], row["seen_at"], row["extra"])
        for row in rows
    ] == [
        (1, "Alice", True, "2026-01-02T03:04:05.000000000", "x"),
        (2, "Bob", None, None, 5),
    ]


def test_sqlite_schema_deduction_matches_explicit_schema_of_the_same_columns(
    tmp_path,
):
    database_path = tmp_path / "test.db"
    _create_database(
        database_path,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, value REAL NOT NULL, extra)",
    )

    class ExpectedSchema(pw.Schema):
        id: int = pw.column_definition(primary_key=True)
        value: float
        extra: typing.Any

    table = pw.io.sqlite.read(database_path, "t")
    assert table.schema.columns_to_json_serializable_dict() == (
        ExpectedSchema.columns_to_json_serializable_dict()
    )
