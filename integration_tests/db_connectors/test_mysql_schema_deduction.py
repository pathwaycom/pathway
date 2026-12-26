"""Schema deduction in ``pw.io.mysql.read``: with ``schema`` omitted, the
columns, their types, their nullability and the primary key come from
``information_schema``."""

import json
import multiprocessing

import pytest
from utils import MYSQL_CONNECTION_STRING, binlog_reader_access

import pathway as pw
from pathway.internals import dtype as dt
from pathway.tests.utils import FileLinesNumberChecker, run, wait_result_with_checker

pytestmark = pytest.mark.xdist_group("mysql")


def read_rows(path) -> list[dict]:
    with open(path) as f:
        return [json.loads(line) for line in f]


def test_mysql_schema_deduction_follows_the_read_type_conversion(mysql, tmp_path):
    table_name = mysql.random_table_name()
    mysql.cursor.execute(
        f"""
        CREATE TABLE {table_name} (
            id BIGINT,
            part INT UNSIGNED,
            flag BOOLEAN NOT NULL,
            amount DECIMAL(10, 2),
            ratio DOUBLE NOT NULL,
            label VARCHAR(10) NOT NULL,
            mood ENUM('happy', 'sad'),
            payload JSON,
            raw VARBINARY(8),
            day DATE,
            created_at DATETIME,
            elapsed TIME,
            born YEAR,
            PRIMARY KEY (id, part)
        )
        """
    )
    mysql.cursor.execute(
        f"""
        INSERT INTO {table_name} VALUES (
            1, 2, TRUE, 12.50, 0.25, 'abc', 'happy', '{{"k": [1, 2]}}', x'0102',
            '2026-01-02', '2026-01-02 03:04:05', '01:02:03', 2001
        )
        """
    )
    table = pw.io.mysql.read(MYSQL_CONNECTION_STRING, table_name, mode="static")
    assert dict(table.schema._dtypes()) == {
        "id": dt.INT,
        "part": dt.INT,
        "flag": dt.BOOL,
        "amount": dt.Optional(dt.FLOAT),
        "ratio": dt.FLOAT,
        "label": dt.STR,
        "mood": dt.Optional(dt.STR),
        "payload": dt.Optional(dt.JSON),
        "raw": dt.Optional(dt.BYTES),
        "day": dt.Optional(dt.DATE_TIME_NAIVE),
        "created_at": dt.Optional(dt.DATE_TIME_NAIVE),
        "elapsed": dt.Optional(dt.DURATION),
        "born": dt.Optional(dt.INT),
    }
    assert table.schema.primary_key_columns() == ["id", "part"]

    output_path = tmp_path / "out.jsonl"
    pw.io.jsonlines.write(table, output_path)
    run()
    [row] = read_rows(output_path)
    assert (row["id"], row["part"], row["flag"]) == (1, 2, True)
    assert row["amount"] == 12.5
    assert row["mood"] == "happy"
    assert row["payload"] == {"k": [1, 2]}
    assert row["day"] == "2026-01-02T00:00:00.000000000"
    assert row["born"] == 2001


def test_mysql_schema_deduction_streaming_reads_changes(mysql, tmp_path):
    if not mysql.binlog_available():
        pytest.skip("row-based binary logging is not enabled on the MySQL server")
    mysql.grant_replication_privileges()
    table_name = mysql.random_table_name()
    mysql.cursor.execute(
        f"CREATE TABLE {table_name} (id INT PRIMARY KEY, value TEXT NOT NULL)"
    )
    mysql.cursor.execute(f"INSERT INTO {table_name} VALUES (1, 'one'), (2, 'two')")

    with binlog_reader_access():
        table = pw.io.mysql.read(
            MYSQL_CONNECTION_STRING,
            table_name,
            mode="streaming",
            autocommit_duration_ms=10,
        )
        output_path = tmp_path / "out.jsonl"
        pw.io.jsonlines.write(table, output_path)
        process = multiprocessing.get_context("fork").Process(target=run)
        process.start()
        try:
            wait_result_with_checker(
                FileLinesNumberChecker(output_path, 2), 60, target=None
            )
            mysql.cursor.execute(f"UPDATE {table_name} SET value = 'uno' WHERE id = 1")
            mysql.cursor.execute(f"DELETE FROM {table_name} WHERE id = 2")
            wait_result_with_checker(
                FileLinesNumberChecker(output_path, 5), 60, target=None
            )
        finally:
            process.terminate()
            process.join(timeout=10)

    state: dict = {}
    for row in read_rows(output_path):
        if row["diff"] == 1:
            state[row["id"]] = row["value"]
        elif state.get(row["id"]) == row["value"]:
            del state[row["id"]]
    assert state == {1: "uno"}


def test_mysql_schema_deduction_rejects_unreadable_column_type(mysql):
    table_name = mysql.random_table_name()
    mysql.cursor.execute(f"CREATE TABLE {table_name} (id INT PRIMARY KEY, b BIT(3))")
    with pytest.raises(ValueError, match=r'"b".*bit\(3\).*explicit schema'):
        pw.io.mysql.read(MYSQL_CONNECTION_STRING, table_name, mode="static")


def test_mysql_schema_deduction_requires_a_primary_key(mysql):
    table_name = mysql.random_table_name()
    mysql.cursor.execute(f"CREATE TABLE {table_name} (value TEXT)")
    with pytest.raises(ValueError, match="requires at least one primary key"):
        pw.io.mysql.read(MYSQL_CONNECTION_STRING, table_name, mode="static")


def test_mysql_schema_deduction_rejects_non_existent_table(mysql):
    with pytest.raises(ValueError, match="was not found"):
        pw.io.mysql.read(
            MYSQL_CONNECTION_STRING, mysql.random_table_name(), mode="static"
        )


def test_mysql_schema_deduction_rejects_persistence(mysql, tmp_path):
    table_name = mysql.random_table_name()
    mysql.cursor.execute(f"CREATE TABLE {table_name} (id INT PRIMARY KEY)")
    table = pw.io.mysql.read(
        MYSQL_CONNECTION_STRING, table_name, mode="static", name="deduced"
    )
    pw.io.jsonlines.write(table, tmp_path / "out.jsonl")
    persistence_config = pw.persistence.Config(
        pw.persistence.Backend.filesystem(tmp_path / "pstorage")
    )
    with pytest.raises(Exception, match="cannot be used with persistence"):
        run(persistence_config=persistence_config)
