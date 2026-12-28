"""Schema deduction in ``pw.io.elasticsearch.read``: with ``schema`` omitted,
the columns and their types come from the index mapping."""

import datetime
from typing import Any

import pytest
from utils import ELASTICSEARCH_URL, elasticsearch_now_ms as _now_ms

import pathway as pw
from pathway.internals import dtype as dt
from pathway.tests.utils import read_jsonlines, run


def _read_deduced(index_name: str) -> pw.Table:
    return pw.io.elasticsearch.read(
        host=ELASTICSEARCH_URL,
        auth=pw.io.elasticsearch.ElasticSearchAuth.basic("admin", "admin"),
        index_name=index_name,
        timestamp_column="ts",
        id_column="doc_id",
        max_transaction_duration=datetime.timedelta(milliseconds=1000),
        mode="static",
    )


def test_elasticsearch_schema_deduction_follows_the_mapping(tmp_path, elasticsearch):
    index_name = elasticsearch.generate_index_name()
    properties: dict[str, Any] = {
        "ts": {"type": "long"},
        "doc_id": {"type": "keyword"},
        "message": {"type": "text"},
        "count": {"type": "integer"},
        "score": {"type": "double"},
        "active": {"type": "boolean"},
        "raw": {"type": "binary"},
        "created_at": {"type": "date"},
        "address": {"type": "ip"},
        "embedding": {"type": "dense_vector", "dims": 2},
        "user": {"properties": {"name": {"type": "keyword"}}},
        "alias_of_count": {"type": "alias", "path": "count"},
    }
    elasticsearch.create_index(index_name, properties)
    ts = _now_ms()
    elasticsearch.index_documents(
        index_name,
        [
            {
                "doc_id": "a",
                "ts": ts,
                "message": "hello",
                "count": 3,
                "score": 1.5,
                "active": True,
                "raw": "AQI=",
                "created_at": "2026-01-02T03:04:05Z",
                "address": "10.0.0.1",
                "embedding": [0.5, 1.0],
                "user": {"name": "alice"},
            },
            # A document may omit any field but the two polling ones.
            {"doc_id": "b", "ts": ts + 1},
        ],
        id_field="doc_id",
    )

    table = _read_deduced(index_name)
    assert dict(table.schema._dtypes()) == {
        "active": dt.Optional(dt.BOOL),
        "address": dt.Optional(dt.STR),
        "count": dt.Optional(dt.INT),
        "created_at": dt.ANY,
        "doc_id": dt.STR,
        "embedding": dt.Optional(dt.List(dt.FLOAT)),
        "message": dt.Optional(dt.STR),
        "raw": dt.Optional(dt.BYTES),
        "score": dt.Optional(dt.FLOAT),
        "ts": dt.INT,
        "user": dt.Optional(dt.JSON),
    }
    assert table.schema.primary_key_columns() is None

    output_path = tmp_path / "output.jsonl"
    pw.io.jsonlines.write(table, output_path)
    run()
    rows = {row["doc_id"]: row for row in read_jsonlines(output_path)}
    assert rows["a"]["message"] == "hello"
    assert rows["a"]["count"] == 3
    assert rows["a"]["created_at"] == "2026-01-02T03:04:05Z"
    assert rows["a"]["embedding"] == [0.5, 1.0]
    assert rows["a"]["user"] == {"name": "alice"}
    assert rows["b"]["message"] is None
    assert rows["b"]["user"] is None


def test_elasticsearch_schema_deduction_merges_the_matched_indices(elasticsearch):
    prefix = elasticsearch.generate_index_name()
    elasticsearch.create_index(
        f"{prefix}_1",
        {"ts": {"type": "long"}, "doc_id": {"type": "keyword"}, "a": {"type": "long"}},
    )
    elasticsearch.create_index(
        f"{prefix}_2",
        {"ts": {"type": "long"}, "doc_id": {"type": "keyword"}, "b": {"type": "text"}},
    )
    table = _read_deduced(f"{prefix}_*")
    assert dict(table.schema._dtypes()) == {
        "a": dt.Optional(dt.INT),
        "b": dt.Optional(dt.STR),
        "doc_id": dt.STR,
        "ts": dt.INT,
    }


def test_elasticsearch_schema_deduction_rejects_conflicting_mappings(elasticsearch):
    prefix = elasticsearch.generate_index_name()
    elasticsearch.create_index(
        f"{prefix}_1",
        {"ts": {"type": "long"}, "doc_id": {"type": "keyword"}, "a": {"type": "long"}},
    )
    elasticsearch.create_index(
        f"{prefix}_2",
        {"ts": {"type": "long"}, "doc_id": {"type": "keyword"}, "a": {"type": "text"}},
    )
    with pytest.raises(ValueError, match='"a".*explicit schema'):
        _read_deduced(f"{prefix}_*")


def test_elasticsearch_schema_deduction_requires_the_polling_columns(elasticsearch):
    index_name = elasticsearch.generate_index_name()
    elasticsearch.create_index(
        index_name, {"ts": {"type": "long"}, "message": {"type": "text"}}
    )
    with pytest.raises(ValueError, match="id_column 'doc_id' is not present"):
        _read_deduced(index_name)


def test_elasticsearch_schema_deduction_rejects_non_existent_index(elasticsearch):
    with pytest.raises(ValueError, match="Failed to deduce the schema"):
        _read_deduced(elasticsearch.generate_index_name())
