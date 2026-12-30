# Copyright © 2026 Pathway

"""Schema deduction in ``pw.io.iceberg.read``: with ``schema`` omitted, a
table written by Pathway is read back with the schema it was written with,
and the columns of any other table are deduced from their Iceberg types."""

import datetime
import json
import uuid

import pyarrow as pa
import pytest
from pyiceberg.schema import Schema as PyIcebergSchema
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampType,
    TimestamptzType,
    TimeType,
    UUIDType,
)
from test_iceberg import (
    LOCAL_BACKEND_NAME,
    _create_table_with_schema,
    _get_catalog,
    _local_catalog,
    _retry_catalog_op,
)

import pathway as pw
from pathway.internals import dtype as dt
from pathway.internals.parse_graph import G
from pathway.tests.utils import run


def _read_deduced(namespace: str, table_name: str) -> pw.Table:
    return pw.io.iceberg.read(
        catalog=_get_catalog(LOCAL_BACKEND_NAME),
        namespace=[namespace],
        table_name=table_name,
        mode="static",
    )


def test_iceberg_schema_deduction_reads_back_the_written_schema(tmp_path):
    namespace = uuid.uuid4().hex
    table_name = uuid.uuid4().hex
    input_path = tmp_path / "input.jsonl"
    input_path.write_text(
        json.dumps({"user_id": 1, "name": "John", "score": 2.5, "tags": ["a"]})
        + "\n"
        + json.dumps({"user_id": 2, "name": "Jane", "score": None, "tags": []})
    )

    class InputSchema(pw.Schema):
        user_id: int = pw.column_definition(primary_key=True)
        name: str = pw.column_definition(description="The name of the user")
        score: float | None
        tags: list[str]
        level: int = pw.column_definition(default_value=7)

    table = pw.io.jsonlines.read(input_path, schema=InputSchema, mode="static")
    pw.io.iceberg.write(
        table,
        catalog=_get_catalog(LOCAL_BACKEND_NAME),
        namespace=[namespace],
        table_name=table_name,
    )
    run()

    G.clear()
    table = _read_deduced(namespace, table_name)
    assert dict(table.schema._dtypes()) == {
        "user_id": dt.INT,
        "name": dt.STR,
        "score": dt.Optional(dt.FLOAT),
        "tags": dt.List(dt.STR),
        "level": dt.INT,
    }
    assert table.schema.primary_key_columns() == ["user_id"]
    columns = table.schema.columns()
    assert columns["name"].description == "The name of the user"
    assert columns["level"].default_value == 7

    output_path = tmp_path / "output.jsonl"
    pw.io.jsonlines.write(table, output_path)
    run()
    rows = sorted(
        (json.loads(line) for line in output_path.read_text().splitlines()),
        key=lambda row: row["user_id"],
    )
    assert [(row["user_id"], row["name"], row["score"]) for row in rows] == [
        (1, "John", 2.5),
        (2, "Jane", None),
    ]
    assert [row["tags"] for row in rows] == [["a"], []]


def test_iceberg_schema_deduction_follows_the_read_type_conversion(tmp_path):
    namespace = uuid.uuid4().hex
    table_name = uuid.uuid4().hex
    _create_table_with_schema(
        namespace,
        table_name,
        PyIcebergSchema(
            NestedField(1, "id", LongType(), required=True, doc="The row id"),
            NestedField(2, "part", IntegerType(), required=True),
            NestedField(3, "flag", BooleanType(), required=False),
            NestedField(4, "single", FloatType(), required=False),
            NestedField(5, "ratio", DoubleType(), required=True),
            NestedField(6, "amount", DecimalType(20, 2), required=False),
            NestedField(7, "label", StringType(), required=False),
            NestedField(8, "guid", UUIDType(), required=False),
            NestedField(9, "raw", BinaryType(), required=False),
            NestedField(10, "code", FixedType(2), required=False),
            NestedField(11, "day", DateType(), required=False),
            NestedField(12, "created_at", TimestampType(), required=False),
            NestedField(13, "moment", TimestamptzType(), required=False),
            NestedField(14, "elapsed", TimeType(), required=False),
            NestedField(
                15,
                "values",
                ListType(16, LongType(), element_required=False),
                required=False,
            ),
            NestedField(
                17,
                "payload",
                StructType(NestedField(18, "price", DoubleType(), required=False)),
                required=False,
            ),
            NestedField(
                19,
                "attributes",
                MapType(20, StringType(), 21, StringType(), value_required=False),
                required=False,
            ),
            identifier_field_ids=[1, 2],
        ),
    )
    catalog = _local_catalog()
    iceberg_table = _retry_catalog_op(
        lambda: catalog.load_table(f"{namespace}.{table_name}")
    )
    iceberg_table.append(
        pa.Table.from_pylist(
            [
                {
                    "id": 1,
                    "part": 2,
                    "flag": True,
                    "single": 0.5,
                    "ratio": 0.25,
                    "amount": None,
                    "label": "abc",
                    "guid": None,
                    "raw": b"\x01\x02",
                    "code": b"ab",
                    "day": datetime.date(2026, 1, 2),
                    "created_at": None,
                    "moment": None,
                    "elapsed": None,
                    "values": [1, None],
                    "payload": {"price": 1.5},
                    "attributes": [("k", "v")],
                }
            ],
            schema=iceberg_table.schema().as_arrow(),
        )
    )

    table = _read_deduced(namespace, table_name)
    assert dict(table.schema._dtypes()) == {
        "id": dt.INT,
        "part": dt.INT,
        "flag": dt.Optional(dt.BOOL),
        "single": dt.Optional(dt.FLOAT),
        "ratio": dt.FLOAT,
        "amount": dt.Optional(dt.FLOAT),
        "label": dt.Optional(dt.STR),
        "guid": dt.Optional(dt.STR),
        "raw": dt.Optional(dt.BYTES),
        "code": dt.Optional(dt.BYTES),
        "day": dt.Optional(dt.DATE_TIME_NAIVE),
        "created_at": dt.Optional(dt.DATE_TIME_NAIVE),
        "moment": dt.Optional(dt.DATE_TIME_UTC),
        "elapsed": dt.Optional(dt.DURATION),
        "values": dt.Optional(dt.List(dt.Optional(dt.INT))),
        "payload": dt.Optional(dt.JSON),
        "attributes": dt.Optional(dt.JSON),
    }
    assert table.schema.primary_key_columns() == ["id", "part"]
    assert table.schema.columns()["id"].description == "The row id"

    output_path = tmp_path / "output.jsonl"
    pw.io.jsonlines.write(table, output_path)
    run()
    [row] = [json.loads(line) for line in output_path.read_text().splitlines()]
    assert (row["id"], row["part"], row["flag"], row["label"]) == (1, 2, True, "abc")
    assert row["day"] == "2026-01-02T00:00:00.000000000"
    assert row["values"] == [1, None]
    assert row["payload"] == {"price": 1.5}
    assert row["attributes"] == {"k": "v"}


def test_iceberg_schema_deduction_requires_identifier_fields():
    namespace = uuid.uuid4().hex
    table_name = uuid.uuid4().hex
    _create_table_with_schema(
        namespace,
        table_name,
        PyIcebergSchema(NestedField(1, "id", LongType(), required=True)),
    )
    with pytest.raises(ValueError, match="has no identifier fields"):
        _read_deduced(namespace, table_name)


def test_iceberg_schema_deduction_rejects_map_with_non_string_keys():
    namespace = uuid.uuid4().hex
    table_name = uuid.uuid4().hex
    _create_table_with_schema(
        namespace,
        table_name,
        PyIcebergSchema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(
                2,
                "counts",
                MapType(3, LongType(), 4, LongType()),
                required=False,
            ),
            identifier_field_ids=[1],
        ),
    )
    with pytest.raises(ValueError, match="'counts'.*explicit schema"):
        _read_deduced(namespace, table_name)


def test_iceberg_schema_deduction_rejects_non_existent_table():
    namespace = uuid.uuid4().hex
    _retry_catalog_op(lambda: _local_catalog().create_namespace(namespace))
    with pytest.raises(ValueError, match="Failed to deduce the schema"):
        _read_deduced(namespace, uuid.uuid4().hex)
