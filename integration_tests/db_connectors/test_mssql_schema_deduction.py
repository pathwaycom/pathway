"""Schema deduction in ``pw.io.mssql.read``: with ``schema`` omitted, the
columns, their types, their nullability and the primary key come from the
SQL Server catalog."""

import json
import multiprocessing

import pytest
from utils import MSSQL_CONNECTION_STRING

import pathway as pw
from pathway.internals import dtype as dt
from pathway.internals.parse_graph import G
from pathway.tests.utils import FileLinesNumberChecker, run, wait_result_with_checker

pytestmark = pytest.mark.xdist_group("mssql")


def read_rows(path) -> list[dict]:
    with open(path) as f:
        return [json.loads(line) for line in f]


def test_mssql_schema_deduction_follows_the_read_type_conversion(mssql, tmp_path):
    table_name = mssql.random_table_name()
    mssql.execute_sql(
        f"""
        CREATE TABLE {table_name} (
            id BIGINT NOT NULL,
            part TINYINT NOT NULL,
            flag BIT NOT NULL,
            small SMALLINT,
            amount DECIMAL(10, 2),
            ratio FLOAT NOT NULL,
            single REAL,
            label NVARCHAR(10) NOT NULL,
            code CHAR(3),
            note SYSNAME NOT NULL,
            guid UNIQUEIDENTIFIER,
            doc XML,
            raw VARBINARY(8),
            day DATE,
            created_at DATETIME2,
            legacy DATETIME,
            moment DATETIMEOFFSET,
            elapsed TIME,
            version ROWVERSION,
            PRIMARY KEY (id, part)
        )
        """
    )
    mssql.execute_sql(
        f"""
        INSERT INTO {table_name} (
            id, part, flag, small, amount, ratio, single, label, code, note, guid,
            doc, raw, day, created_at, legacy, moment, elapsed
        ) VALUES (
            1, 2, 1, 3, 12.50, 0.25, 0.5, N'abc', 'xyz', N'n',
            '6F9619FF-8B86-D011-B42D-00C04FC964FF', '<a/>', 0x0102, '2026-01-02',
            '2026-01-02 03:04:05', '2026-01-02 03:04:05', '2026-01-02 03:04:05 +01:00',
            '01:02:03'
        )
        """
    )
    table = pw.io.mssql.read(MSSQL_CONNECTION_STRING, table_name, mode="static")
    assert dict(table.schema._dtypes()) == {
        "id": dt.INT,
        "part": dt.INT,
        "flag": dt.BOOL,
        "small": dt.Optional(dt.INT),
        "amount": dt.Optional(dt.FLOAT),
        "ratio": dt.FLOAT,
        "single": dt.Optional(dt.FLOAT),
        "label": dt.STR,
        "code": dt.Optional(dt.STR),
        "note": dt.STR,
        "guid": dt.Optional(dt.STR),
        "doc": dt.Optional(dt.STR),
        "raw": dt.Optional(dt.BYTES),
        "day": dt.Optional(dt.DATE_TIME_NAIVE),
        "created_at": dt.Optional(dt.DATE_TIME_NAIVE),
        "legacy": dt.Optional(dt.DATE_TIME_NAIVE),
        "moment": dt.Optional(dt.DATE_TIME_UTC),
        "elapsed": dt.Optional(dt.DURATION),
        "version": dt.BYTES,
    }
    assert table.schema.primary_key_columns() == ["id", "part"]

    output_path = tmp_path / "out.jsonl"
    pw.io.jsonlines.write(table, output_path)
    run()
    [row] = read_rows(output_path)
    assert (row["id"], row["part"], row["flag"], row["small"]) == (1, 2, True, 3)
    assert row["amount"] == 12.5
    assert row["label"] == "abc"
    assert row["guid"] == "6f9619ff-8b86-d011-b42d-00c04fc964ff"
    assert row["day"] == "2026-01-02T00:00:00.000000000"
    assert row["moment"] == "2026-01-02T02:04:05.000000000+0000"


def test_mssql_schema_deduction_streaming_reads_changes(mssql, tmp_path):
    table_name = mssql.random_table_name()
    mssql.execute_sql(
        f"CREATE TABLE {table_name} (id INT PRIMARY KEY, value NVARCHAR(20) NOT NULL)"
    )
    mssql.enable_cdc(table_name)
    mssql.insert_row(table_name, {"id": 1, "value": "one"})
    mssql.insert_row(table_name, {"id": 2, "value": "two"})
    output_path = tmp_path / "out.jsonl"

    def worker():
        G.clear()
        table = pw.io.mssql.read(
            MSSQL_CONNECTION_STRING,
            table_name,
            mode="streaming",
            autocommit_duration_ms=100,
        )
        pw.io.jsonlines.write(table, output_path)
        pw.run(monitoring_level=pw.MonitoringLevel.NONE)

    process = multiprocessing.Process(target=worker, daemon=True)
    process.start()
    try:
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 2), 60, target=None
        )
        mssql.execute_sql(f"UPDATE {table_name} SET value = N'uno' WHERE id = 1")
        mssql.execute_sql(f"DELETE FROM {table_name} WHERE id = 2")
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 5), 60, target=None
        )
    finally:
        process.terminate()
        process.join(timeout=10)
        if process.is_alive():
            process.kill()
            process.join()

    state: dict = {}
    for row in read_rows(output_path):
        if row["diff"] == 1:
            state[row["id"]] = row["value"]
        elif state.get(row["id"]) == row["value"]:
            del state[row["id"]]
    assert state == {1: "uno"}


def test_mssql_schema_deduction_reads_a_non_default_schema(mssql, tmp_path):
    schema_name = f"s_{mssql.random_table_name()[-12:]}"
    table_name = mssql.random_table_name()
    mssql.execute_sql(f"CREATE SCHEMA {schema_name}")
    try:
        mssql.execute_sql(
            f"CREATE TABLE {schema_name}.{table_name} "
            "(id INT PRIMARY KEY, value NVARCHAR(20))"
        )
        mssql.execute_sql(f"INSERT INTO {schema_name}.{table_name} VALUES (1, N'one')")
        table = pw.io.mssql.read(
            MSSQL_CONNECTION_STRING,
            table_name,
            schema_name=schema_name,
            mode="static",
        )
        assert dict(table.schema._dtypes()) == {
            "id": dt.INT,
            "value": dt.Optional(dt.STR),
        }
        output_path = tmp_path / "out.jsonl"
        pw.io.jsonlines.write(table, output_path)
        run()
        [row] = read_rows(output_path)
        assert (row["id"], row["value"]) == (1, "one")
    finally:
        mssql.execute_sql(f"DROP TABLE IF EXISTS {schema_name}.{table_name}")
        mssql.execute_sql(f"DROP SCHEMA IF EXISTS {schema_name}")


def test_mssql_schema_deduction_rejects_unreadable_column_type(mssql):
    table_name = mssql.random_table_name()
    mssql.execute_sql(f"CREATE TABLE {table_name} (id INT PRIMARY KEY, price MONEY)")
    with pytest.raises(ValueError, match=r'"price".*money.*explicit schema'):
        pw.io.mssql.read(MSSQL_CONNECTION_STRING, table_name, mode="static")


def test_mssql_schema_deduction_requires_a_primary_key(mssql):
    table_name = mssql.random_table_name()
    mssql.execute_sql(f"CREATE TABLE {table_name} (value NVARCHAR(20))")
    with pytest.raises(ValueError, match="has no primary key"):
        pw.io.mssql.read(MSSQL_CONNECTION_STRING, table_name, mode="static")


def test_mssql_schema_deduction_rejects_non_existent_table(mssql):
    with pytest.raises(ValueError, match="was not found"):
        pw.io.mssql.read(
            MSSQL_CONNECTION_STRING, mssql.random_table_name(), mode="static"
        )


def test_mssql_schema_deduction_rejects_persistence(mssql, tmp_path):
    table_name = mssql.random_table_name()
    mssql.execute_sql(f"CREATE TABLE {table_name} (id INT PRIMARY KEY)")
    table = pw.io.mssql.read(
        MSSQL_CONNECTION_STRING, table_name, mode="static", name="deduced"
    )
    pw.io.jsonlines.write(table, tmp_path / "out.jsonl")
    persistence_config = pw.persistence.Config(
        pw.persistence.Backend.filesystem(tmp_path / "pstorage")
    )
    with pytest.raises(Exception, match="cannot be used with persistence"):
        run(persistence_config=persistence_config)
