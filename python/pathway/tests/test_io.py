# Copyright © 2026 Pathway

import asyncio
import base64
import copy
import datetime
import json
import logging
import os
import pathlib
import pickle
import random
import re
import socket
import subprocess
import sys
import threading
import time
from typing import Any, Optional
from unittest import mock

import numpy as np
import pandas as pd
import pytest
import yaml
from fs import open_fs
from fs.zipfs import ZipFS

import pathway as pw
from pathway.engine import DebeziumDBType
from pathway.internals import api
from pathway.internals.api import SessionType
from pathway.internals.parse_graph import G
from pathway.io._utils import as_duration_seconds
from pathway.io.airbyte.logic import _PathwayAirbyteDestination, _PathwayAirbyteSubject
from pathway.io.http._server import RestServerSubject
from pathway.tests.utils import (
    AIRBYTE_FAKER_CONNECTION_REL_PATH,
    CountDifferentTimestampsCallback,
    CsvLinesNumberChecker,
    ExceptionAwareThread,
    FileLinesNumberChecker,
    T,
    assert_sets_equality_from_path,
    assert_table_equality,
    assert_table_equality_wo_index,
    mp_fork,
    needs_multiprocessing_fork,
    only_with_license_key,
    run,
    run_all,
    wait_result_with_checker,
    write_csv,
    write_lines,
    xfail_on_python_3_10,
)
from pathway.third_party.airbyte_serverless.sources import (
    DockerAirbyteSource,
    VenvAirbyteSource,
    find_connector_python,
)

MESSAGE_QUEUE_WRITE_KWARGS = {
    "kafka": {
        "topic_name": "test",
        "rdkafka_settings": {"bootstrap.servers": "kafka:9092"},
    },
    "nats": {
        "uri": "nats://nats:4222",
        "topic": "test",
    },
    "mqtt": {
        "uri": "mqtt://mqtt:1883",
        "topic": "test",
    },
}
MESSAGE_QUEUE_WRITE_METHOD = {
    "kafka": pw.io.kafka.write,
    "nats": pw.io.nats.write,
    "mqtt": pw.io.mqtt.write,
}


def start_streaming_inputs(inputs_path, n_files, stream_interval, data_format):
    os.mkdir(inputs_path)

    def stream_inputs():
        for i in range(n_files):
            file_path = inputs_path / f"{i}.csv"
            if data_format == "json":
                payload = {"k": str(i), "v": i}
                with open(file_path, "w") as streamed_file:
                    json.dump(payload, streamed_file)
            elif data_format == "csv":
                data = """
                    k | v
                    {} | {}
                """.format(
                    i, i
                )
                write_csv(file_path, data)
            elif data_format == "plaintext":
                with open(file_path, "w") as f:
                    f.write(f"{i}")
            else:
                raise ValueError(f"Unknown format: {data_format}")

            time.sleep(stream_interval)

    inputs_thread = threading.Thread(target=stream_inputs, daemon=True)
    inputs_thread.start()


def test_python_connector():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next_json({"key": 1, "genus": "upupa", "epithet": "epops"})
            self.next_str(
                json.dumps({"key": 2, "genus": "acherontia", "epithet": "atropos"})
            )
            self.next_bytes(
                json.dumps(
                    {"key": 3, "genus": "bubo", "epithet": "scandiacus"}
                ).encode()
            )

    class InputSchema(pw.Schema):
        key: int = pw.column_definition(primary_key=True)
        genus: str
        epithet: str

    table = pw.io.python.read(
        TestSubject(),
        schema=InputSchema,
    )

    assert_table_equality(
        table,
        T(
            """
                key | genus      | epithet
                1   | upupa      | epops
                2   | acherontia | atropos
                3   | bubo       | scandiacus
            """,
            id_from=["key"],
        ),
    )


def test_python_connector_on_stop():
    class TestSubject(pw.io.python.ConnectorSubject):
        stopped: bool = False

        def run(self):
            pass

        def on_stop(self):
            self.stopped = True

    subject = TestSubject()

    class InputSchema(pw.Schema):
        pass

    pw.io.python.read(subject, schema=InputSchema)
    run_all()

    assert subject.stopped


def test_python_connector_encoding():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next_json({"key": 1, "foo": "🙃"})

    class InputSchema(pw.Schema):
        key: int = pw.column_definition(primary_key=True)
        foo: str

    table = pw.io.python.read(
        TestSubject(),
        schema=InputSchema,
    )

    assert_table_equality(
        table,
        T(
            """
                key | foo
                1   | 🙃
            """,
            id_from=["key"],
        ),
    )


def test_python_connector_no_primary_key():
    class InputSchema(pw.Schema):
        x: int
        y: int

    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next_json({"x": 1, "y": 1})
            self.next_json({"x": 2, "y": 2})

    table = pw.io.python.read(TestSubject(), schema=InputSchema, format="json")

    assert_table_equality_wo_index(
        table,
        T(
            """
            x | y
            1 | 1
            2 | 2
            """
        ),
    )


def test_python_connector_raw():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next_str("lorem")
            self.next_str("ipsum")

    table = pw.io.python.read(TestSubject(), format="raw")

    assert_table_equality_wo_index(
        table,
        T(
            """
                | data
            1   | lorem
            2   | ipsum
            """
        ),
    )


def test_python_connector_commits(tmp_path: pathlib.Path):
    data = [{"k": 1, "v": "foo"}, {"k": 2, "v": "bar"}, {"k": 3, "v": "baz"}]
    output_path = tmp_path / "output.csv"

    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            for row in data:
                self.next_json(row)

    class InputSchema(pw.Schema):
        k: int = pw.column_definition(primary_key=True)
        v: str

    table = pw.io.python.read(TestSubject(), schema=InputSchema)

    pw.io.csv.write(table, str(output_path))

    run_all()

    result = pd.read_csv(output_path, usecols=["k", "v"], index_col=["k"]).sort_index()
    expected = pd.DataFrame(data).set_index("k")
    assert result.equals(expected)


def test_python_connector_remove():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self._add(
                api.ref_scalar(1),
                json.dumps({"key": 1, "genus": "upupa", "epithet": "epops"}).encode(),
            )
            self._remove(
                api.ref_scalar(1),
                json.dumps({"key": 1, "genus": "upupa", "epithet": "epops"}).encode(),
            )
            self._add(
                api.ref_scalar(3),
                json.dumps(
                    {"key": 3, "genus": "bubo", "epithet": "scandiacus"}
                ).encode(),
            )

    class InputSchema(pw.Schema):
        key: int
        genus: str
        epithet: str

    table = pw.io.python.read(
        TestSubject(),
        schema=InputSchema,
    )

    assert_table_equality_wo_index(
        table,
        T(
            """
                key | genus      | epithet
                3   | bubo       | scandiacus
            """,
        ),
    )


def test_python_connector_deletions_disabled():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self._add(
                api.ref_scalar(1),
                json.dumps({"key": 1, "genus": "upupa", "epithet": "epops"}).encode(),
            )
            self._add(
                api.ref_scalar(3),
                json.dumps(
                    {"key": 3, "genus": "bubo", "epithet": "scandiacus"}
                ).encode(),
            )

        @property
        def _deletions_enabled(self) -> bool:
            return False

    class InputSchema(pw.Schema):
        key: int
        genus: str
        epithet: str

    table = pw.io.python.read(
        TestSubject(),
        schema=InputSchema,
    )

    assert_table_equality_wo_index(
        table,
        T(
            """
                key | genus      | epithet
                1   | upupa      | epops
                3   | bubo       | scandiacus
            """,
        ),
    )


def test_python_connector_deletions_disabled_logs_error_on_delete():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self._add(
                api.ref_scalar(1),
                json.dumps({"key": 1, "genus": "upupa", "epithet": "epops"}).encode(),
            )
            self._remove(
                api.ref_scalar(1),
                json.dumps({"key": 1, "genus": "upupa", "epithet": "epops"}).encode(),
            )
            self._add(
                api.ref_scalar(3),
                json.dumps(
                    {"key": 3, "genus": "bubo", "epithet": "scandiacus"}
                ).encode(),
            )

        @property
        def _deletions_enabled(self) -> bool:
            return False

    class InputSchema(pw.Schema):
        key: int
        genus: str
        epithet: str

    pw.io.python.read(
        TestSubject(),
        schema=InputSchema,
    )

    with pytest.raises(
        ValueError,
        match="Trying to delete a row in .* but deletions_enabled is set to False",
    ):
        run_all()


def test_python_connector_deletions_disabled_logs_error_on_upsert():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self._add(
                api.ref_scalar(1),
                json.dumps({"key": 1, "genus": "upupa", "epithet": "epops"}).encode(),
            )

        @property
        def _deletions_enabled(self) -> bool:
            return False

        @property
        def _session_type(self) -> SessionType:
            return SessionType.UPSERT

    class InputSchema(pw.Schema):
        key: int
        genus: str
        epithet: str

    pw.io.python.read(
        TestSubject(),
        schema=InputSchema,
    )

    with pytest.raises(
        ValueError,
        match=r"Trying to modify a row in .* but deletions_enabled is set to False",
    ):
        run_all()


def test_csv_static_read_write(tmp_path: pathlib.Path):
    data = """
        k | v
        1 | foo
        2 | bar
        3 | baz
    """
    input_path = tmp_path / "input.csv"
    output_path = tmp_path / "output.csv"

    write_csv(input_path, data)

    class InputSchema(pw.Schema):
        k: int = pw.column_definition(primary_key=True)
        v: str

    table = pw.io.csv.read(str(input_path), schema=InputSchema, mode="static")

    pw.io.csv.write(table, str(output_path))

    run_all()

    result = pd.read_csv(output_path, usecols=["k", "v"], index_col=["k"]).sort_index()
    expected = pd.read_csv(input_path, usecols=["k", "v"], index_col=["k"]).sort_index()
    assert result.equals(expected)


def test_csv_static_exotic_column_name(tmp_path: pathlib.Path):
    data = """
        #key    | @value
        1       | foo
        2       | bar
        3       | baz
    """
    input_path = tmp_path / "input.csv"
    write_csv(input_path, data)

    class InputSchema(pw.Schema):
        key: int = pw.column_definition(primary_key=True, name="#key")
        value: str = pw.column_definition(primary_key=True, name="@value")

    input = pw.io.csv.read(
        str(input_path),
        schema=InputSchema,
        mode="static",
    )
    result = input.select(pw.this["#key"], pw.this["@value"])
    expected = T(data)

    assert_table_equality_wo_index(input, expected)
    assert_table_equality_wo_index(result, expected)


def test_csv_default_values(tmp_path: pathlib.Path):
    data = """
        k | v
        a | 42
        b | 43
        c |
    """
    input_path = tmp_path / "input.csv"
    write_csv(input_path, data)

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        v: int = pw.column_definition(default_value=0)

    table = pw.io.csv.read(
        str(input_path),
        schema=InputSchema,
        mode="static",
    )

    assert_table_equality(
        table,
        T(
            """
                k | v
                a | 42
                b | 43
                c | 0
            """
        ).with_id_from(pw.this.k),
    )


def test_csv_skip_column(tmp_path: pathlib.Path):
    data = """
        k | a   | b
        1 | foo | a
        2 | bar | b
        3 | baz | c
    """
    input_path = tmp_path / "input.csv"
    write_csv(input_path, data)
    table = pw.io.csv.read(
        input_path,
        schema=pw.schema_builder(
            columns={
                "k": pw.column_definition(primary_key=True, dtype=int),
                "b": pw.column_definition(dtype=str),
            }
        ),
        mode="static",
    )
    assert_table_equality(
        table,
        T(
            """
            k   | b
            1   | a
            2   | b
            3   | c
            """,
            id_from=["k"],
        ),
    )


def test_id_hashing_across_connectors(tmp_path: pathlib.Path):
    csv_data = """
        key | value
        1   | foo
        2   | bar
        3   | baz
    """
    write_csv(tmp_path / "input.csv", csv_data)

    json_data = """
        {"key": 1, "value": "foo"}
        {"key": 2, "value": "bar"}
        {"key": 3, "value": "baz"}
    """
    write_lines(tmp_path / "input.json", json_data)

    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next_json({"key": 1, "value": "foo"})
            self.next_json({"key": 2, "value": "bar"})
            self.next_json({"key": 3, "value": "baz"})

    class TestSchema(pw.Schema):
        key: int = pw.column_definition(primary_key=True)
        value: str

    table_csv = pw.io.csv.read(
        tmp_path / "input.csv",
        schema=TestSchema,
        mode="static",
    )
    table_json = pw.io.jsonlines.read(
        tmp_path / "input.json",
        schema=TestSchema,
        mode="static",
    )
    table_py = pw.io.python.read(
        subject=TestSubject(),
        schema=TestSchema,
    )
    table_static = T(csv_data, id_from=["key"])

    assert_table_equality(table_static, table_json)
    assert_table_equality(table_static, table_py)
    assert_table_equality(table_static, table_csv)


def test_json_default_values(tmp_path: pathlib.Path):
    data = """
        {"k": "a", "b": 1, "c": "foo" }
        {"k": "b", "b": 2, "c": null }
        {"k": "c" }
    """
    input_path = tmp_path / "input.csv"
    write_lines(input_path, data)

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        b: int = pw.column_definition(default_value=0)
        c: str | None = pw.column_definition(default_value="default")

    table = pw.io.jsonlines.read(
        str(input_path),
        schema=InputSchema,
        mode="static",
    )

    assert_table_equality(
        table,
        T(
            """
                k   | b   | c
                a   | 1   | foo
                b   | 2   |
                c   | 0   | default
            """
        ).with_id_from(pw.this.k),
    )


def test_subscribe():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next(data="foo")

    table = pw.io.python.read(TestSubject(), format="raw")

    root = mock.Mock()

    pw.io.subscribe(
        table,
        on_change=root.on_change,
        on_time_end=root.on_time_end,
        on_end=root.on_end,
    )

    run()

    root.assert_has_calls(
        [
            mock.call.on_change(
                key=mock.ANY, row={"data": "foo"}, time=mock.ANY, is_addition=True
            ),
            mock.call.on_time_end(mock.ANY),
            mock.call.on_end(),
        ]
    )


def test_python_connector_upsert_replaces_rows():
    class InputSchema(pw.Schema):
        key: int = pw.column_definition(primary_key=True)
        value: str

    class TestSubject(pw.io.python.ConnectorSubject):
        def __init__(self):
            super().__init__(session_type="upsert")

        def run(self):
            # the polling pattern: the same primary keys are re-sent
            self.next(key=1, value="one")
            self.next(key=2, value="two")
            self.commit()
            self.next(key=1, value="uno")
            self.next(key=2, value="two")

    table = pw.io.python.read(TestSubject(), schema=InputSchema)

    assert_table_equality_wo_index(
        table,
        T(
            """
            key | value
            1   | uno
            2   | two
            """
        ),
    )


def test_python_connector_upsert_delete():
    class InputSchema(pw.Schema):
        key: int = pw.column_definition(primary_key=True)
        value: str

    class TestSubject(pw.io.python.ConnectorSubject):
        def __init__(self):
            super().__init__(session_type="upsert")

        def run(self):
            self.next(key=1, value="one")
            self.next(key=2, value="two")
            self.commit()
            self.delete(key=1, value="one")

    table = pw.io.python.read(TestSubject(), schema=InputSchema)

    assert_table_equality_wo_index(
        table,
        T(
            """
            key | value
            2   | two
            """
        ),
    )


def test_python_connector_upsert_requires_primary_key():
    class InputSchema(pw.Schema):
        key: int
        value: str

    class TestSubject(pw.io.python.ConnectorSubject):
        def __init__(self):
            super().__init__(session_type="upsert")

        def run(self):
            pass

    with pytest.raises(
        ValueError,
        match="session_type='upsert' requires a schema with at least one primary_key",
    ):
        pw.io.python.read(TestSubject(), schema=InputSchema)


def test_python_connector_invalid_session_type():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            pass

    with pytest.raises(ValueError, match="invalid session_type"):
        TestSubject(session_type="odd")


def test_python_write():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next(data="foo")

    root = mock.Mock()

    class Observer(pw.io.python.ConnectorObserver):
        def on_change(self, key, row, time, is_addition):
            root.on_change(key=key, row=row, time=time, is_addition=is_addition)

        def on_time_end(self, time):
            root.on_time_end(time=time)

        def on_end(self):
            root.on_end()

    table = pw.io.python.read(TestSubject(), format="raw")
    pw.io.python.write(table, Observer())
    run()

    root.assert_has_calls(
        [
            mock.call.on_change(
                key=mock.ANY, row={"data": "foo"}, time=mock.ANY, is_addition=True
            ),
            mock.call.on_time_end(time=mock.ANY),
            mock.call.on_end(),
        ]
    )


def test_python_write_on_change_only():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next(data="foo")

    on_change = mock.Mock()

    class Observer(pw.io.python.ConnectorObserver):
        def on_change(self, key, row, time, is_addition):
            on_change(key=key, row=row, time=time, is_addition=is_addition)

    table = pw.io.python.read(TestSubject(), format="raw")
    observer = Observer()
    pw.io.python.write(table, observer)
    run_all()

    on_change.assert_called_once_with(
        key=mock.ANY, row={"data": "foo"}, time=mock.ANY, is_addition=True
    )


@pytest.mark.skipif(sys.version_info < (3, 11), reason="test requires asyncio.Barrier")
def test_python_write_async():
    batches = [set([1, 2, 3]), set([4, 5, 6])]
    barrier = asyncio.Barrier(3)  # type: ignore[attr-defined]

    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            for batch in batches:
                for value in batch:
                    self.next(value=value)
                self.commit()

    class Observer(pw.io.python.AsyncConnectorObserver):
        data: set[int] = set()
        batch_index = 0

        async def on_change(self, key, row, time, is_addition):
            async with asyncio.timeout(10):  # type: ignore[attr-defined]
                await barrier.wait()
            self.data.add(row["value"])

        def on_time_end(self, time):
            assert self.data == batches[self.batch_index]
            self.data.clear()
            self.batch_index += 1
            barrier.reset()

        def on_end(self):
            assert len(self.data) == 0, f"Expected 0 items, got {len(self.data)}"

    class Schema(pw.Schema):
        value: int

    observer = Observer()
    input = pw.io.python.read(
        TestSubject(), schema=Schema, autocommit_duration_ms=10000
    )

    pw.io.python.write(input, observer)

    run_all()

    assert observer.batch_index == len(batches), "Expected all batches to be processed"


def test_python_write_async_sort_by_error():
    input = pw.Table.empty(index=int)

    class Observer(pw.io.python.AsyncConnectorObserver):
        async def on_change(self, key, row, time, is_addition):
            pass

    pw.io.python.write(input, Observer(), sort_by=[input.index])

    with pytest.raises(
        ValueError,
        match="Using sort_by with async observer is not supported",
    ):
        run_all()


def test_fs_plaintext(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    write_lines(input_path, "foo\nbar\nbaz")

    table = pw.io.fs.read(
        str(input_path), format="plaintext", mode="static"
    ).update_types(data=str)

    assert_table_equality_wo_index(
        table,
        T(
            """
            data
            foo
            bar
            baz
        """,
        ),
    )
    pw.debug.compute_and_print(table)


@needs_multiprocessing_fork
def test_csv_directory(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs/"
    os.mkdir(inputs_path)

    data = """
        k | v
        a | 42
    """
    write_csv(inputs_path / "1.csv", data)

    data = """
        k | v
        b | 43
    """
    write_csv(inputs_path / "2.csv", data)

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        v: int

    table = pw.io.csv.read(
        inputs_path,
        schema=InputSchema,
        mode="streaming",
        autocommit_duration_ms=10,
    )

    output_path = tmp_path / "output.csv"
    pw.io.csv.write(table, output_path)

    wait_result_with_checker(CsvLinesNumberChecker(output_path, 2), 30)


@needs_multiprocessing_fork
def test_csv_streaming(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs/"
    start_streaming_inputs(inputs_path, 5, 1.0, "csv")

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        v: int

    table = pw.io.csv.read(
        str(inputs_path),
        schema=InputSchema,
        mode="streaming",
        autocommit_duration_ms=10,
    )

    output_path = tmp_path / "output.csv"
    pw.io.csv.write(table, str(output_path))

    wait_result_with_checker(CsvLinesNumberChecker(output_path, 5), 30)


@needs_multiprocessing_fork
def test_json_streaming(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs/"
    start_streaming_inputs(inputs_path, 5, 1.0, "json")

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        v: int

    table = pw.io.jsonlines.read(
        str(inputs_path),
        schema=InputSchema,
        mode="streaming",
        autocommit_duration_ms=10,
    )

    output_path = tmp_path / "output.csv"
    pw.io.csv.write(table, str(output_path))

    wait_result_with_checker(CsvLinesNumberChecker(output_path, 5), 30)


@needs_multiprocessing_fork
def test_plaintext_streaming(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs/"
    start_streaming_inputs(inputs_path, 5, 1.0, "plaintext")

    table = pw.io.plaintext.read(
        str(inputs_path),
        mode="streaming",
        autocommit_duration_ms=10,
    )

    output_path = tmp_path / "output.csv"
    pw.io.csv.write(table, str(output_path))

    wait_result_with_checker(CsvLinesNumberChecker(output_path, 5), 30)


@needs_multiprocessing_fork
def test_csv_streaming_fs_alias(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs/"
    start_streaming_inputs(inputs_path, 5, 1.0, "csv")

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        v: int

    table = pw.io.fs.read(
        str(inputs_path),
        schema=InputSchema,
        mode="streaming",
        autocommit_duration_ms=10,
        format="csv",
    )

    output_path = tmp_path / "output.csv"
    pw.io.csv.write(table, str(output_path))

    wait_result_with_checker(CsvLinesNumberChecker(output_path, 5), 30)


@needs_multiprocessing_fork
def test_json_streaming_fs_alias(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs/"
    start_streaming_inputs(inputs_path, 5, 1.0, "json")

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        v: int

    table = pw.io.fs.read(
        str(inputs_path),
        schema=InputSchema,
        mode="streaming",
        autocommit_duration_ms=10,
        format="json",
    )

    output_path = tmp_path / "output.csv"
    pw.io.csv.write(table, str(output_path))

    wait_result_with_checker(CsvLinesNumberChecker(output_path, 5), 30)


@needs_multiprocessing_fork
def test_plaintext_streaming_fs_alias(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs/"
    start_streaming_inputs(inputs_path, 5, 1.0, "plaintext")

    table = pw.io.fs.read(
        str(inputs_path),
        mode="streaming",
        autocommit_duration_ms=10,
        format="plaintext",
    )

    output_path = tmp_path / "output.csv"
    pw.io.csv.write(table, str(output_path))

    wait_result_with_checker(CsvLinesNumberChecker(output_path, 5), 30)


def test_pathway_type_mapping():
    import inspect

    from pathway.internals.api import PathwayType
    from pathway.io._utils import _PATHWAY_TYPE_MAPPING

    assert all(
        t == _PATHWAY_TYPE_MAPPING[t].to_engine()
        for _, t in inspect.getmembers(PathwayType)
        if isinstance(t, PathwayType)
    )


def test_json_optional_values(tmp_path: pathlib.Path):
    data = """
{"k": "a", "v": 1}
{"k": "b", "v": 2, "w": 512}
    """
    input_path = tmp_path / "input.csv"
    write_lines(input_path, data)

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        v: int = pw.column_definition(default_value=0)
        w: int = pw.column_definition(default_value=1024)

    table = pw.io.jsonlines.read(
        str(input_path),
        schema=InputSchema,
        mode="static",
    )

    assert_table_equality(
        table,
        T(
            """
                k | v | w
                a | 1 | 1024
                b | 2 | 512
            """
        ).with_id_from(pw.this.k),
    )


def test_json_optional_values_with_paths(tmp_path: pathlib.Path):
    data = """
{"k": "a", "v": 1}
{"k": "b", "v": 2, "w": 512}
    """
    input_path = tmp_path / "input.csv"
    write_lines(input_path, data)

    class InputSchema(pw.Schema):
        k: str = pw.column_definition(primary_key=True)
        v: int = pw.column_definition(default_value=0)
        w: int = pw.column_definition(default_value=1024)

    table = pw.io.jsonlines.read(
        str(input_path),
        schema=InputSchema,
        mode="static",
        json_field_paths={"w": "/q/w/e/r/t/y/u"},
    )

    assert_table_equality(
        table,
        T(
            """
                k | v | w
                a | 1 | 1024
                b | 2 | 1024
            """
        ).with_id_from(pw.this.k),
    )


def test_table_from_pandas_schema():
    class DfSchema(pw.Schema):
        a: float

    table = pw.debug.table_from_markdown(
        """
        a
        0.0
        """,
        schema=DfSchema,
    )
    expected = pw.debug.table_from_markdown(
        """
        a
        0.0
        """
    ).update_types(a=float)

    assert_table_equality(table, expected)


def test_table_from_pandas_wrong_schema():
    with pytest.raises(ValueError):
        pw.debug.table_from_markdown(
            """
                | foo | bar
            1   | 32  | 32
            """,
            schema=pw.schema_builder({"foo": pw.column_definition()}),
        )


def test_table_from_pandas_wrong_params():
    with pytest.raises(ValueError):
        pw.debug.table_from_markdown(
            """
                | foo | bar
            1   | 32  | 32
            """,
            id_from=["foo"],
            schema=pw.schema_builder(
                {"foo": pw.column_definition(), "bar": pw.column_definition()}
            ),
        )


def test_table_from_pandas_modify_dataframe():
    df = pd.DataFrame({"a": [1, 2, 3]})
    table = pw.debug.table_from_pandas(df)
    df["a"] = [3, 4, 5]

    assert_table_equality(
        table,
        T(
            """
            a
            1
            2
            3
            """
        ),
    )


def test_python_connector_persistence(tmp_path: pathlib.Path):
    persistent_storage_path = tmp_path / "PStorage"
    input_path = tmp_path / "input.txt"
    output_path = tmp_path / "output.txt"

    class TestSubject(pw.io.python.ConnectorSubject):
        def __init__(self, items):
            super().__init__()
            self.items = items

        def run(self):
            for item in self.items:
                self.next_str(item)

    def run_computation(py_connector_input, fs_connector_input):
        G.clear()
        write_lines(input_path, "\n".join(fs_connector_input))
        table_py = pw.io.python.read(
            TestSubject(py_connector_input), format="raw", name="1"
        )
        table_csv = pw.io.plaintext.read(input_path, name="2", mode="static")
        table_joined = table_py.join(table_csv, table_py.data == table_csv.data).select(
            table_py.data
        )
        pw.io.csv.write(table_joined, output_path)
        run(
            persistence_config=pw.persistence.Config(
                pw.persistence.Backend.filesystem(persistent_storage_path),
            )
        )

    # We have "one" in Python connector and "one" in plaintext connector
    # They will form this one pair.
    run_computation(["one", "two"], ["one", "three"])
    result = pd.read_csv(output_path)
    assert set(result["data"]) == {"one"}

    # In case of non-persistent run we have an empty table on the left and four-element
    # table on the right. They join can't form any pairs in this case.
    #
    # But we are running in persistent mode and the table ["one", "two"] from the
    # previous run is persisted. We also have the first two elements of the plaintext
    # table persisted, so in this run we will do the join of ["one", "two"] (persisted
    # Python) with ["two", "four"] (new plaintext). It will produce one line: "two".
    run_computation([], ["one", "three", "two", "four"])
    result = pd.read_csv(output_path)
    assert set(result["data"]) == {"two"}

    # Now we add two additional elements to the Python-connector table. Now the table in
    # connector is ["one", "two", "three", "four"], where ["one", "two"] are old
    # persisted elements, while ["three", "four"] are new.
    #
    # We don't have any new elements in the second, plaintext table, but since it's
    # persisted, and join has the new results, it will produce ["three", "four"] on the
    # output.
    run_computation(["three", "four"], ["one", "three", "two", "four"])
    result = pd.read_csv(output_path)
    assert set(result["data"]) == {"three", "four"}


def test_no_pstorage(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    output_path = tmp_path / "input.txt"
    path = tmp_path / "NotPStorage"
    write_lines(path, "hello")
    write_lines(input_path, "hello")

    table = pw.io.plaintext.read(input_path)
    pw.io.csv.write(table, output_path)
    with pytest.raises(
        api.EngineError,
        # the backend error carries the offending path between the prefix
        # and the reason
        match="persistence backend failed: .*target object should be a directory",
    ):
        run(
            persistence_config=pw.persistence.Config(
                pw.persistence.Backend.filesystem(path),
            )
        )


def test_name_not_assigned_autogenerate(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    write_lines(input_path, "test_data")
    pstorage_path = tmp_path / "PStorage"

    write_lines(input_path, "test_data")

    table = pw.io.plaintext.read(input_path, mode="static")
    pw.io.csv.write(table, tmp_path / "output.txt")
    run(
        persistence_config=pw.persistence.Config(
            pw.persistence.Backend.filesystem(pstorage_path)
        )
    )


def test_no_persistent_storage_has_name(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    write_lines(input_path, "test_data")

    table = pw.io.plaintext.read(input_path, name="1", mode="static")
    pw.io.csv.write(table, tmp_path / "output.txt")
    run()


def test_duplicated_name(tmp_path: pathlib.Path):
    pstorage_path = tmp_path / "PStorage"
    input_path = tmp_path / "input_first.txt"
    input_path_2 = tmp_path / "input_second.txt"
    output_path = tmp_path / "output.txt"

    write_lines(input_path, "hello")
    write_lines(input_path_2, "world")

    table_1 = pw.io.plaintext.read(input_path, name="one")
    table_2 = pw.io.plaintext.read(input_path_2, name="one")
    pw.universes.promise_are_pairwise_disjoint(table_1, table_2)
    table_concat = table_1.concat(table_2)
    pw.io.csv.write(table_concat, output_path)

    with pytest.raises(
        ValueError,
        match="Unique name 'one' used more than once",
    ):
        run(
            persistence_config=pw.persistence.Config(
                pw.persistence.Backend.filesystem(pstorage_path)
            )
        )


def test_duplicated_name_for_python_connector(tmp_path: pathlib.Path):
    class MySchema(pw.Schema):
        a: int
        b: str

    class MySubject(pw.io.python.ConnectorSubject):
        def run(self) -> None:
            for i in range(4):
                self.next(a=i, b=f"x{i}")

        @property
        def _deletions_enabled(self) -> bool:
            return False

    t1 = pw.io.python.read(MySubject(), schema=MySchema)
    t2 = pw.io.python.read(MySubject(), schema=MySchema)
    pw.io.null.write(t1)
    pw.io.null.write(t2)
    persistence_backend = pw.persistence.Backend.filesystem(tmp_path / "PStorage")
    persistence_config = pw.persistence.Config(persistence_backend)
    run_all(persistence_config=persistence_config)


def test_duplicated_name_between_input_and_output(tmp_path: pathlib.Path):
    pstorage_path = tmp_path / "PStorage"
    input_path = tmp_path / "input_first.txt"
    input_path_2 = tmp_path / "input_second.txt"
    output_path = tmp_path / "output.txt"

    write_lines(input_path, "hello")
    write_lines(input_path_2, "world")

    table = pw.io.plaintext.read(input_path, name="one")
    pw.io.jsonlines.write(table, output_path, name="one")

    with pytest.raises(
        ValueError,
        match="Unique name 'one' used more than once",
    ):
        run(
            persistence_config=pw.persistence.Config(
                pw.persistence.Backend.filesystem(pstorage_path)
            )
        )


def test_duplicated_name_between_input_and_subscribe(tmp_path: pathlib.Path):
    pstorage_path = tmp_path / "PStorage"
    input_path = tmp_path / "input_first.txt"
    input_path_2 = tmp_path / "input_second.txt"

    write_lines(input_path, "hello")
    write_lines(input_path_2, "world")

    table = pw.io.plaintext.read(input_path, name="one")
    pw.io.subscribe(table, lambda **kwargs: print(kwargs), name="one")

    with pytest.raises(
        ValueError,
        match="Unique name 'one' used more than once",
    ):
        run(
            persistence_config=pw.persistence.Config(
                pw.persistence.Backend.filesystem(pstorage_path)
            )
        )


@pytest.mark.skipif(sys.platform != "linux", reason="/dev/full is Linux-only")
def test_immediate_connector_errors():
    class TestSubject(pw.io.python.ConnectorSubject):
        should_finish: threading.Event
        timed_out: bool

        def __init__(self):
            super().__init__()
            self.finish = threading.Event()
            self.timed_out = False

        def run(self):
            self.next_str("manul")
            if not self.finish.wait(timeout=10):
                self.timed_out = True

    subject = TestSubject()
    table = pw.io.python.read(subject, format="raw", autocommit_duration_ms=10)
    pw.io.csv.write(table, "/dev/full")
    with pytest.raises(api.EngineError, match="No space left on device"):
        run_all()
    subject.finish.set()

    assert not subject.timed_out


def run_replacement_test(
    streaming_target,
    input_format,
    expected_output_lines,
    tmp_path,
    monkeypatch,
    inputs_path_override=None,
    has_only_file_replacements=False,
):
    monkeypatch.setenv("PATHWAY_PERSISTENT_STORAGE", str(tmp_path / "PStorage"))
    inputs_path = inputs_path_override or (tmp_path / "inputs")
    os.mkdir(tmp_path / "inputs")

    class InputSchema(pw.Schema):
        key: int = pw.column_definition(primary_key=True)
        value: str

    table = pw.io.fs.read(
        inputs_path,
        format=input_format,
        schema=InputSchema,
        mode="streaming",
        autocommit_duration_ms=1,
        with_metadata=True,
    )

    output_path = tmp_path / "output.jsonl"
    pw.io.jsonlines.write(table, str(output_path))

    inputs_thread = threading.Thread(target=streaming_target, daemon=True)
    inputs_thread.start()

    wait_result_with_checker(
        FileLinesNumberChecker(output_path, expected_output_lines), 30
    )

    parsed_rows = []
    with open(output_path) as f:
        for row in f:
            parsed_row = json.loads(row)
            parsed_rows.append(parsed_row)
    parsed_rows.sort(key=lambda row: (row["time"], row["diff"]))

    key_metadata = {}
    time_removed = {}
    for parsed_row in parsed_rows:
        key = parsed_row["key"]
        metadata = parsed_row["_metadata"]
        file_name = metadata["path"]
        is_insertion = parsed_row["diff"] == 1
        timestamp = parsed_row["time"]

        if is_insertion:
            if has_only_file_replacements and file_name in time_removed:
                # If there are only replacement and the file has been removed
                # already, then we need to check that the insertion and its'
                # removal were consolidated, i.e. happened in the same timestamp
                assert time_removed[file_name] == timestamp
            key_metadata[key] = metadata
        else:
            # Check that the metadata for the deleted object corresponds to the
            # initially reported metadata
            assert key_metadata[key] == metadata
            time_removed[file_name] = timestamp


@needs_multiprocessing_fork
def test_simple_replacement_with_removal(tmp_path: pathlib.Path, monkeypatch):
    output_path = tmp_path / "output.jsonl"

    def stream_inputs():
        first_line = {"key": 1, "value": "one"}
        second_line = {"key": 20, "value": "twenty"}
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 15, target=None
        )
        write_lines(tmp_path / "inputs/input2.jsonlines", json.dumps(second_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 2), 15, target=None
        )
        os.remove(tmp_path / "inputs/input1.jsonlines")

    run_replacement_test(
        streaming_target=stream_inputs,
        input_format="json",
        expected_output_lines=3,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
    )


@needs_multiprocessing_fork
def test_simple_insert_consolidation(tmp_path: pathlib.Path, monkeypatch):
    output_path = tmp_path / "output.jsonl"

    def stream_inputs():
        first_line = {"key": 1, "value": "one"}
        second_line = {"key": 20, "value": "twenty"}
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 15, target=None
        )
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(second_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 3), 15, target=None
        )
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(first_line))

    run_replacement_test(
        streaming_target=stream_inputs,
        input_format="json",
        expected_output_lines=5,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        has_only_file_replacements=True,
    )


@needs_multiprocessing_fork
def test_simple_replacement_on_file(tmp_path: pathlib.Path, monkeypatch):
    output_path = tmp_path / "output.jsonl"

    def stream_inputs():
        first_line = {"key": 1, "value": "one"}
        second_line = {"key": 20, "value": "twenty"}
        third_line = {"key": 3, "value": "three"}
        write_lines(tmp_path / "inputs/input.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 15, target=None
        )
        write_lines(tmp_path / "inputs/input.jsonlines", json.dumps(second_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 3), 15, target=None
        )
        os.remove(tmp_path / "inputs/input.jsonlines")
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 4), 15, target=None
        )
        write_lines(tmp_path / "inputs/input.jsonlines", json.dumps(third_line))

    run_replacement_test(
        streaming_target=stream_inputs,
        input_format="json",
        expected_output_lines=5,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        inputs_path_override=tmp_path / "inputs/input.jsonlines",
    )


@needs_multiprocessing_fork
def test_simple_replacement(tmp_path: pathlib.Path, monkeypatch):
    output_path = tmp_path / "output.jsonl"

    def stream_inputs():
        first_line = {"key": 1, "value": "one"}
        second_line = {"key": 20, "value": "twenty"}
        third_line = {"key": 3, "value": "three"}
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 15, target=None
        )
        write_lines(tmp_path / "inputs/input2.jsonlines", json.dumps(second_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 2), 15, target=None
        )
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(third_line))

    run_replacement_test(
        streaming_target=stream_inputs,
        input_format="json",
        expected_output_lines=4,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        has_only_file_replacements=True,
    )


@needs_multiprocessing_fork
def test_last_file_replacement_json(tmp_path: pathlib.Path, monkeypatch):
    output_path = tmp_path / "output.jsonl"

    def stream_inputs():
        first_line = {"key": 1, "value": "one"}
        second_line = {"key": 20, "value": "twenty"}
        third_line = {"key": 3, "value": "three"}
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 15, target=None
        )
        write_lines(tmp_path / "inputs/input2.jsonlines", json.dumps(second_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 2), 15, target=None
        )
        write_lines(tmp_path / "inputs/input2.jsonlines", json.dumps(third_line))

    run_replacement_test(
        streaming_target=stream_inputs,
        input_format="json",
        expected_output_lines=4,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        has_only_file_replacements=True,
    )


@needs_multiprocessing_fork
def test_last_file_replacement_csv(tmp_path: pathlib.Path, monkeypatch):
    output_path = tmp_path / "output.jsonl"

    def stream_inputs():
        first_file = """
            key | value
            1   | one
        """
        second_file = """
            key | value
            20  | twenty
        """
        third_file = """
            key | value
            3   | three
        """
        write_csv(tmp_path / "inputs/input1.jsonlines", first_file)
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 15, target=None
        )
        write_csv(tmp_path / "inputs/input2.jsonlines", second_file)
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 2), 15, target=None
        )
        write_csv(tmp_path / "inputs/input2.jsonlines", third_file)

    run_replacement_test(
        streaming_target=stream_inputs,
        input_format="csv",
        expected_output_lines=4,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        has_only_file_replacements=True,
    )


@needs_multiprocessing_fork
def test_file_removal_autogenerated_key(tmp_path: pathlib.Path, monkeypatch):
    output_path = tmp_path / "output.jsonl"

    def stream_inputs():
        first_line = {"key": 1, "value": "one"}
        second_line = {"key": 20, "value": "twenty"}
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 15, target=None
        )
        write_lines(tmp_path / "inputs/input2.jsonlines", json.dumps(second_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 2), 15, target=None
        )
        os.remove(tmp_path / "inputs/input1.jsonlines")

    run_replacement_test(
        streaming_target=stream_inputs,
        input_format="json",
        expected_output_lines=3,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
    )


@needs_multiprocessing_fork
def test_simple_replacement_autogenerated_key(tmp_path: pathlib.Path, monkeypatch):
    output_path = tmp_path / "output.jsonl"

    def stream_inputs():
        first_line = {"key": 1, "value": "one"}
        second_line = {"key": 20, "value": "twenty"}
        third_line = {"key": 3, "value": "three"}
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 15, target=None
        )
        write_lines(tmp_path / "inputs/input2.jsonlines", json.dumps(second_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 2), 15, target=None
        )
        write_lines(tmp_path / "inputs/input1.jsonlines", json.dumps(third_line))

    run_replacement_test(
        streaming_target=stream_inputs,
        input_format="json",
        expected_output_lines=4,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        has_only_file_replacements=True,
    )


def test_bytes_read(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    input_full_contents = "abc\n\ndef\nghi"
    output_path = tmp_path / "output.json"
    write_lines(input_path, input_full_contents)

    table = pw.io.fs.read(
        input_path,
        format="binary",
        mode="static",
        autocommit_duration_ms=1000,
    )
    pw.io.jsonlines.write(table, output_path)
    run()

    with open(output_path) as f:
        result = json.load(f)
        assert result["data"] == base64.b64encode(
            (input_full_contents + "\n").encode("utf-8")
        ).decode("utf-8")


def test_binary_data_in_subscribe(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    input_full_contents = "abc\n\ndef\nghi"
    write_lines(input_path, input_full_contents)

    table = pw.io.fs.read(
        input_path,
        format="binary",
        mode="static",
        autocommit_duration_ms=1000,
    )

    rows = []

    def on_change(key, row, time, is_addition):
        rows.append(row)

    def on_end(*args, **kwargs):
        pass

    pw.io.subscribe(table, on_change=on_change, on_end=on_end)
    run()

    assert rows == [
        {
            "data": (input_full_contents + "\n").encode("utf-8"),
        }
    ]


def test_bool_values_parsing_in_csv(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.csv"
    output_path = tmp_path / "output.csv"

    various_formats_input = """key,value
1,true
2,TRUE
3,T
4,1
5,t
6,FALSE
7,false
8,f
9,F
10,0"""
    write_lines(input_path, various_formats_input)

    class InputSchema(pw.Schema):
        key: int
        value: bool

    table = pw.io.fs.read(
        input_path,
        format="csv",
        mode="static",
        schema=InputSchema,
    )
    pw.io.csv.write(table, output_path)
    run()
    result = pd.read_csv(
        output_path, usecols=["key", "value"], index_col=["key"]
    ).sort_index()
    assert list(result["value"]) == [True] * 5 + [False] * 5


def test_text_file_read_in_full(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    input_full_contents = "abc\n\ndef\nghi"
    output_path = tmp_path / "output.json"
    write_lines(input_path, input_full_contents)

    table = pw.io.fs.read(
        input_path,
        format="plaintext_by_file",
        mode="static",
        autocommit_duration_ms=1000,
    )
    pw.io.jsonlines.write(table, output_path)
    run()

    with open(output_path) as f:
        result = json.load(f)
        assert result["data"] == input_full_contents


def test_text_files_directory_read_in_full(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs"
    os.mkdir(inputs_path)

    input_contents_1 = "abc\n\ndef\nghi"
    input_contents_2 = "ttt\nppp\nqqq"
    input_contents_3 = "zzz\nyyy\n\nxxx"
    write_lines(inputs_path / "input1.txt", input_contents_1)
    write_lines(inputs_path / "input2.txt", input_contents_2)
    write_lines(inputs_path / "input3.txt", input_contents_3)

    output_path = tmp_path / "output.json"
    table = pw.io.fs.read(
        inputs_path,
        format="plaintext_by_file",
        mode="static",
        autocommit_duration_ms=1000,
    )
    pw.io.jsonlines.write(table, output_path)
    run()

    output_lines = []
    with open(output_path) as f:
        for line in f.readlines():
            output_lines.append(json.loads(line)["data"])

    assert len(output_lines) == 3
    output_lines.sort()
    assert output_lines[0] == input_contents_1
    assert output_lines[1] == input_contents_2
    assert output_lines[2] == input_contents_3


@pytest.mark.parametrize(
    "snapshot_access", [api.SnapshotAccess.FULL, api.SnapshotAccess.OFFSETS_ONLY]
)
def test_persistent_subscribe(snapshot_access, tmp_path):
    pstorage_dir = tmp_path / "PStorage"
    input_path = tmp_path / "input.csv"

    class TestSchema(pw.Schema):
        k: int = pw.column_definition(primary_key=True)
        v: str

    data = """
        k | v
        1 | foo
    """

    write_csv(input_path, data)
    table = pw.io.csv.read(
        str(input_path),
        schema=TestSchema,
        name="1",
        mode="static",
    )

    root = mock.Mock()
    pw.io.subscribe(table, on_change=root.on_change, on_end=root.on_end)
    pw.run(
        persistence_config=pw.persistence.Config(
            pw.persistence.Backend.filesystem(pstorage_dir),
            snapshot_access=snapshot_access,
        ),
    )

    root.assert_has_calls(
        [
            mock.call.on_change(
                key=mock.ANY,
                row={"k": 1, "v": "foo"},
                time=mock.ANY,
                is_addition=True,
            ),
            mock.call.on_end(),
        ]
    )
    assert root.on_change.call_count == 1
    assert root.on_end.call_count == 1

    G.clear()

    data = """
        k | v
        1 | foo
        2 | bar
    """

    write_csv(input_path, data)
    table = pw.io.csv.read(
        str(input_path),
        schema=TestSchema,
        name="1",
        mode="static",
    )

    root = mock.Mock()
    pw.io.subscribe(table, on_change=root.on_change, on_end=root.on_end)
    run(
        persistence_config=pw.persistence.Config(
            pw.persistence.Backend.filesystem(pstorage_dir),
            snapshot_access=snapshot_access,
        ),
    )
    root.assert_has_calls(
        [
            mock.call.on_change(
                key=mock.ANY,
                row={"k": 2, "v": "bar"},
                time=mock.ANY,
                is_addition=True,
            ),
            mock.call.on_end(),
        ]
    )
    assert root.on_change.call_count == 1
    assert root.on_end.call_count == 1


def test_objects_pattern(tmp_path: pathlib.Path):
    inputs_dir = tmp_path / "inputs"
    os.mkdir(inputs_dir)

    input_contents_1 = "a\nb\nc"
    input_contents_2 = "d\ne\nf\ng"
    write_lines(inputs_dir / "input.txt", input_contents_1)
    write_lines(inputs_dir / "input.dat", input_contents_2)

    output_path = tmp_path / "output.csv"
    table = pw.io.fs.read(
        inputs_dir,
        format="plaintext",
        mode="static",
        object_pattern="*.txt",
    )
    pw.io.csv.write(table, output_path)
    run()
    result = pd.read_csv(output_path).sort_index()
    assert set(result["data"]) == {"a", "b", "c"}

    G.clear()
    table = pw.io.fs.read(
        inputs_dir,
        format="plaintext",
        mode="static",
        object_pattern="*.dat",
    )
    pw.io.csv.write(table, output_path)
    run()
    result = pd.read_csv(output_path).sort_index()
    assert set(result["data"]) == {"d", "e", "f", "g"}


class CollectValuesCallback(pw.io.OnChangeCallback):
    values: list[int]

    def __init__(self, expected, column_name):
        self.values = []
        self.expected = expected
        self.column_name = column_name

    def __call__(self, key, row, time: int, is_addition):
        self.values.append(row[self.column_name])

    def on_end(self):
        assert sorted(self.values) == sorted(self.expected)


def test_replay(tmp_path: pathlib.Path):
    replay_dir = tmp_path / "test_replay"

    class TimeColumnInputSchema(pw.Schema):
        number: int

    def run_graph(
        persistence_mode,
        expected: list[int],
        value_function_offset=0,
        generate_rows=0,
        continue_after_replay=True,
        snapshot_access=api.SnapshotAccess.FULL,
    ):
        G.clear()

        value_functions = {
            "number": lambda x: 2 * (x + value_function_offset) + 1,
        }

        t = pw.demo.generate_custom_stream(
            value_functions,
            schema=TimeColumnInputSchema,
            nb_rows=generate_rows,
            input_rate=15,
            autocommit_duration_ms=50,
            name="1",
        )

        callback = CollectValuesCallback(expected, "number")

        pw.io.subscribe(t, callback, callback.on_end)

        run(
            persistence_config=pw.persistence.Config(
                pw.persistence.Backend.filesystem(replay_dir),
                persistence_mode=persistence_mode,
                continue_after_replay=continue_after_replay,
                snapshot_access=snapshot_access,
            )
        )

    # First run to persist data in local storage
    expected = [2 * x + 1 for x in range(15)]
    run_graph(api.PersistenceMode.PERSISTING, expected, generate_rows=15)

    # In Persistency there should not be any data in output connector
    run_graph(api.PersistenceMode.PERSISTING, [])

    run_graph(api.PersistenceMode.BATCH, expected)

    run_graph(api.PersistenceMode.SPEEDRUN_REPLAY, expected)

    # With continue_after_replay=False, we should not generate new rows
    run_graph(
        api.PersistenceMode.SPEEDRUN_REPLAY,
        expected,
        generate_rows=15,
        continue_after_replay=False,
    )

    # Generate rows, but don't record them
    expected = [2 * x + 1 for x in range(30)]
    run_graph(
        api.PersistenceMode.SPEEDRUN_REPLAY,
        expected,
        generate_rows=15,
        value_function_offset=15,
        snapshot_access=api.SnapshotAccess.REPLAY,
    )

    # Check that the rows weren't recorded
    expected = [2 * x + 1 for x in range(15)]
    run_graph(api.PersistenceMode.SPEEDRUN_REPLAY, expected)

    # Without replay (and with empty input connector), there are no rows
    run_graph(
        api.PersistenceMode.SPEEDRUN_REPLAY,
        [],
        snapshot_access=api.SnapshotAccess.RECORD,
    )

    # Generate rows and record them (but don't replay saved data)
    expected = [2 * x + 1 for x in range(15, 25)]
    run_graph(
        api.PersistenceMode.SPEEDRUN_REPLAY,
        expected,
        generate_rows=10,
        value_function_offset=15,
        snapshot_access=api.SnapshotAccess.RECORD,
    )

    # Check that the rows were recorded
    expected = [2 * x + 1 for x in range(25)]
    run_graph(api.PersistenceMode.SPEEDRUN_REPLAY, expected)


def test_replay_timestamps(tmp_path: pathlib.Path):
    replay_dir = tmp_path / "test_replay_timestamps"

    class TimeColumnInputSchema(pw.Schema):
        number: int
        parity: int

    value_functions = {
        "number": lambda x: x + 1,
        "parity": lambda x: (x + 1) % 2,
    }

    def run_graph(
        persistence_mode,
        expected_count: int | None = None,
        generate_rows=0,
        continue_after_replay=True,
        snapshot_access=api.SnapshotAccess.FULL,
    ) -> int:
        G.clear()

        t = pw.demo.generate_custom_stream(
            value_functions,
            schema=TimeColumnInputSchema,
            nb_rows=generate_rows,
            input_rate=15,
            autocommit_duration_ms=50,
            name="1",
        )

        callback = CountDifferentTimestampsCallback(expected_count)

        pw.io.subscribe(t, callback, callback.on_end)

        run(
            persistence_config=pw.persistence.Config(
                pw.persistence.Backend.filesystem(replay_dir),
                persistence_mode=persistence_mode,
                continue_after_replay=continue_after_replay,
                snapshot_access=snapshot_access,
            )
        )

        return len(callback.timestamps)

    # Workaround for demo.generate_custom_stream sometimes putting two rows in the same batch:
    # when generating rows we count number of different timestamp, and then during replay in Speedrun mode
    # we expect the number of different timestamps to be the same as when generating data.

    # First run to persist data in local storage
    n_timestamps = run_graph(api.PersistenceMode.PERSISTING, generate_rows=15)

    # In Persistency there should not be any data in output connector
    run_graph(api.PersistenceMode.PERSISTING, 0)

    # In Batch every row should have the same timestamp
    run_graph(api.PersistenceMode.BATCH, 1)

    # In Speedrun we should have the same number of timestamps as when generating data
    run_graph(api.PersistenceMode.SPEEDRUN_REPLAY, n_timestamps)


def test_metadata_column_identity(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs"
    os.mkdir(inputs_path)

    input_contents_1 = "abc\n\ndef\nghi"
    input_contents_2 = "ttt\nppp\nqqq"
    input_contents_3 = "zzz\nyyy\n\nxxx"
    write_lines(inputs_path / "input1.txt", input_contents_1)
    write_lines(inputs_path / "input2.txt", input_contents_2)
    write_lines(inputs_path / "input3.txt", input_contents_3)

    output_path = tmp_path / "output.json"
    table = pw.io.fs.read(
        inputs_path,
        with_metadata=True,
        format="plaintext_by_file",
        mode="static",
        autocommit_duration_ms=1000,
    )
    pw.io.jsonlines.write(table, output_path)
    run()

    metadata_file_names = []
    with open(output_path) as f:
        for line in f.readlines():
            metadata_file_names.append(json.loads(line)["_metadata"]["path"])

    assert len(metadata_file_names) == 3, metadata_file_names
    metadata_file_names.sort()
    assert metadata_file_names[0].endswith("input1.txt")
    assert metadata_file_names[1].endswith("input2.txt")
    assert metadata_file_names[2].endswith("input3.txt")


def test_metadata_column_regular_parser(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs"
    os.mkdir(inputs_path)

    input_contents_1 = json.dumps({"a": 1, "b": 10})
    input_contents_2 = json.dumps({"a": 2, "b": 20})
    write_lines(inputs_path / "input1.txt", input_contents_1)
    write_lines(inputs_path / "input2.txt", input_contents_2)

    class InputSchema(pw.Schema):
        a: int
        b: int

    output_path = tmp_path / "output.json"
    table = pw.io.fs.read(
        inputs_path,
        with_metadata=True,
        schema=InputSchema,
        format="json",
        mode="static",
        autocommit_duration_ms=1000,
    )
    pw.io.jsonlines.write(table, output_path)
    run()

    metadata_file_names = []
    with open(output_path) as f:
        for line in f.readlines():
            metadata_file_names.append(json.loads(line)["_metadata"]["path"])

    assert len(metadata_file_names) == 2, metadata_file_names
    metadata_file_names.sort()
    assert metadata_file_names[0].endswith("input1.txt")
    assert metadata_file_names[1].endswith("input2.txt")


def test_mock_snapshot_reader():
    class InputSchema(pw.Schema):
        number: int

    events = {
        ("1", 0): [
            api.SnapshotEvent.advance_time(2),
            api.SnapshotEvent.insert(api.ref_scalar(0), [1]),
            api.SnapshotEvent.insert(api.ref_scalar(1), [1]),
            api.SnapshotEvent.advance_time(4),
            api.SnapshotEvent.insert(api.ref_scalar(2), [4]),
            api.SnapshotEvent.delete(api.ref_scalar(0), [1]),
            api.SnapshotEvent.FINISHED,
        ]
    }

    t = pw.demo.generate_custom_stream(
        {},
        schema=InputSchema,
        nb_rows=0,
        input_rate=15,
        autocommit_duration_ms=50,
        name="1",
    )

    on_change = mock.Mock()
    pw.io.subscribe(t, on_change=on_change)

    run(
        persistence_config=pw.persistence.Config(
            pw.persistence.Backend.mock(events),
            persistence_mode=api.PersistenceMode.SPEEDRUN_REPLAY,
            snapshot_access=api.SnapshotAccess.REPLAY,
        )
    )

    on_change.assert_has_calls(
        [
            mock.call.on_change(
                key=api.ref_scalar(0),
                row={"number": 1},
                time=2,
                is_addition=True,
            ),
            mock.call.on_change(
                key=api.ref_scalar(1),
                row={"number": 1},
                time=2,
                is_addition=True,
            ),
            mock.call.on_change(
                key=api.ref_scalar(2),
                row={"number": 4},
                time=4,
                is_addition=True,
            ),
            mock.call.on_change(
                key=api.ref_scalar(0),
                row={"number": 1},
                time=4,
                is_addition=False,
            ),
        ],
        any_order=True,
    )
    assert on_change.call_count == 4


def test_stream_generator_from_list():
    class InputSchema(pw.Schema):
        number: int

    stream_generator = pw.debug.StreamGenerator()

    events = [
        [{"number": 1}, {"number": 2}, {"number": 5}],
        [{"number": 4}, {"number": 4}],
    ]

    t = stream_generator.table_from_list_of_batches(events, InputSchema)
    on_change = mock.Mock()
    pw.io.subscribe(t, on_change=on_change)

    run(persistence_config=stream_generator.persistence_config())

    timestamps = {call.kwargs["time"] for call in on_change.mock_calls}
    assert len(timestamps) == 2

    on_change.assert_has_calls(
        [
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 1},
                time=min(timestamps),
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 2},
                time=min(timestamps),
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 5},
                time=min(timestamps),
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 4},
                time=max(timestamps),
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 4},
                time=max(timestamps),
                is_addition=True,
            ),
        ],
        any_order=True,
    )
    assert on_change.call_count == 5


def test_stream_generator_from_list_multiple_workers(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("PATHWAY_THREADS", "2")
    stream_generator = pw.debug.StreamGenerator()

    class InputSchema(pw.Schema):
        number: int

    events = [
        {0: [{"number": 1}, {"number": 2}], 1: [{"number": 5}]},
        {0: [{"number": 4}], 1: [{"number": 4}]},
    ]

    t = stream_generator.table_from_list_of_batches_by_workers(events, InputSchema)
    on_change = mock.Mock()
    pw.io.subscribe(t, on_change=on_change)

    run(persistence_config=stream_generator.persistence_config())

    timestamps = {call.kwargs["time"] for call in on_change.mock_calls}
    assert len(timestamps) == 2

    on_change.assert_has_calls(
        [
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 1},
                time=min(timestamps),
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 2},
                time=min(timestamps),
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 5},
                time=min(timestamps),
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 4},
                time=max(timestamps),
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"number": 4},
                time=max(timestamps),
                is_addition=True,
            ),
        ],
        any_order=True,
    )
    assert on_change.call_count == 5


@pytest.mark.filterwarnings("ignore:timestamps are required to be even")
def test_stream_generator_from_markdown():
    stream_generator = pw.debug.StreamGenerator()
    t = stream_generator.table_from_markdown(
        """
       | colA | colB | _time
    1  | 1    | 2    | 1
    5  | 2    | 3    | 1
    10 | 5    | 1    | 2
    """
    )
    on_change = mock.Mock()
    pw.io.subscribe(t, on_change=on_change)

    run(persistence_config=stream_generator.persistence_config())

    on_change.assert_has_calls(
        [
            mock.call.on_change(
                key=api.ref_scalar(1),
                row={"colA": 1, "colB": 2},
                time=2,
                is_addition=True,
            ),
            mock.call.on_change(
                key=api.ref_scalar(5),
                row={"colA": 2, "colB": 3},
                time=2,
                is_addition=True,
            ),
            mock.call.on_change(
                key=api.ref_scalar(10),
                row={"colA": 5, "colB": 1},
                time=4,
                is_addition=True,
            ),
        ],
        any_order=True,
    )
    assert on_change.call_count == 3


def test_stream_generator_from_markdown_with_diffs():
    stream_generator = pw.debug.StreamGenerator()
    t = stream_generator.table_from_markdown(
        """
       | colA | colB | _time | _diff
    1  | 1    | 2    | 2     | 1
    5  | 2    | 3    | 2     | 1
    1  | 1    | 2    | 4     | -1
    10 | 5    | 1    | 4     | 1
    3  | 1    | 1    | 4     | 1
    10 | 5    | 1    | 8     | -1
    """
    )

    expected = pw.debug.table_from_markdown(
        """
       | colA | colB
    5  | 2    | 3
    3  | 1    | 1
    """
    )

    assert_table_equality(
        t, expected, persistence_config=stream_generator.persistence_config()
    )


def test_stream_generator_two_tables_multiple_workers(monkeypatch: pytest.MonkeyPatch):
    stream_generator = pw.debug.StreamGenerator()
    monkeypatch.setenv("PATHWAY_THREADS", "4")

    class InputSchema(pw.Schema):
        colA: int
        colB: int

    t1 = stream_generator.table_from_markdown(
        """
    colA | colB | _time | _worker
    1    | 2    | 2     | 0
    2    | 3    | 2     | 1
    5    | 1    | 4     | 2
    3    | 5    | 6     | 3
    7    | 4    | 8     | 0
    """
    )

    t2 = stream_generator._table_from_dict(
        {
            2: {0: [(1, api.ref_scalar(0), [1, 4])]},
            4: {2: [(1, api.ref_scalar(1), [3, 7])]},
            8: {0: [(1, api.ref_scalar(2), [2, 2])]},
        },
        InputSchema,
    )

    t3 = (
        t1.join(t2, t1.colA == t2.colA)
        .select(colA=pw.left.colA, left=pw.left.colB, right=pw.right.colB)
        .with_columns(sum=pw.this.left + pw.this.right)
    )

    on_change = mock.Mock()
    pw.io.subscribe(t3, on_change=on_change)

    run(persistence_config=stream_generator.persistence_config())

    on_change.assert_has_calls(
        [
            mock.call.on_change(
                key=mock.ANY,
                row={"colA": 1, "left": 2, "right": 4, "sum": 6},
                time=2,
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"colA": 3, "left": 5, "right": 7, "sum": 12},
                time=6,
                is_addition=True,
            ),
            mock.call.on_change(
                key=mock.ANY,
                row={"colA": 2, "left": 3, "right": 2, "sum": 5},
                time=8,
                is_addition=True,
            ),
        ],
        any_order=True,
    )
    assert on_change.call_count == 3


def test_python_connector_upsert_raw(tmp_path: pathlib.Path):
    output_path = tmp_path / "output.csv"

    class TestSubject(pw.io.python.ConnectorSubject):
        @property
        def _session_type(self) -> SessionType:
            return SessionType.UPSERT

        def run(self):
            self._add(api.ref_scalar(0), b"one")
            time.sleep(5e-2)
            self._remove(api.ref_scalar(0), b"")
            time.sleep(5e-2)
            self._add(api.ref_scalar(0), b"two")
            time.sleep(5e-2)
            self._add(api.ref_scalar(0), b"three")
            self.close()

    table = pw.io.python.read(TestSubject(), format="raw", autocommit_duration_ms=10)
    pw.io.csv.write(table, output_path)
    run()

    result = pd.read_csv(output_path)
    assert len(result) == 5
    assert_sets_equality_from_path(output_path, {"three,1"})


def test_python_connector_upsert_remove_raw(tmp_path: pathlib.Path):
    output_path = tmp_path / "output.csv"

    class TestSubject(pw.io.python.ConnectorSubject):
        @property
        def _session_type(self) -> SessionType:
            return SessionType.UPSERT

        def run(self):
            self._add(api.ref_scalar(0), b"one")
            time.sleep(5e-2)
            self._remove(api.ref_scalar(0), b"")

    table = pw.io.python.read(TestSubject(), format="raw", autocommit_duration_ms=10)
    pw.io.csv.write(table, output_path)
    run()

    result = pd.read_csv(output_path)
    assert len(result) == 2
    assert_sets_equality_from_path(output_path, set())


def test_python_connector_removal_by_key(tmp_path: pathlib.Path):
    output_path = tmp_path / "output.csv"

    class TestSubject(pw.io.python.ConnectorSubject):
        @property
        def _session_type(self) -> SessionType:
            return SessionType.UPSERT

        def run(self):
            self._add(api.ref_scalar(0), b"one")
            time.sleep(5e-2)
            self._remove(api.ref_scalar(0), b"")  # Note: we don't pass an actual value
            self.close()

    table = pw.io.python.read(TestSubject(), format="raw", autocommit_duration_ms=10)
    pw.io.csv.write(table, output_path)
    run()

    result = pd.read_csv(output_path)
    assert len(result) == 2
    assert_sets_equality_from_path(output_path, set())


def test_python_connector_upsert_json(tmp_path: pathlib.Path):
    output_path = tmp_path / "output.csv"

    class TestSubject(pw.io.python.ConnectorSubject):
        @property
        def _session_type(self) -> SessionType:
            return SessionType.UPSERT

        def run(self):
            self._add(
                api.ref_scalar(0),
                json.dumps({"word": "one", "digit": 1}).encode("utf-8"),
            )
            time.sleep(5e-2)
            self._add(
                api.ref_scalar(0),
                json.dumps({"word": "two", "digit": 2}).encode("utf-8"),
            )
            time.sleep(5e-2)
            self._add(
                api.ref_scalar(0),
                json.dumps({"word": "three", "digit": 3}).encode("utf-8"),
            )
            self.close()

    class InputSchema(pw.Schema):
        word: str
        digit: int

    table = pw.io.python.read(
        TestSubject(), format="json", schema=InputSchema, autocommit_duration_ms=10
    )
    pw.io.csv.write(table, output_path)
    run()

    result = pd.read_csv(output_path)
    assert len(result) == 5
    assert_sets_equality_from_path(output_path, {"three,3,1"})


def test_python_connector_upsert_remove_json(tmp_path: pathlib.Path):
    output_path = tmp_path / "output.csv"

    class TestSubject(pw.io.python.ConnectorSubject):
        @property
        def _session_type(self) -> SessionType:
            return SessionType.UPSERT

        def run(self):
            self._add(
                api.ref_scalar(0),
                json.dumps({"word": "one", "digit": 1}).encode("utf-8"),
            )
            time.sleep(5e-2)
            self._remove_inner(
                api.ref_scalar(0),
                {},
            )

    class InputSchema(pw.Schema):
        word: str
        digit: int

    table = pw.io.python.read(
        TestSubject(), format="json", schema=InputSchema, autocommit_duration_ms=10
    )
    pw.io.csv.write(table, output_path)
    run()

    result = pd.read_csv(output_path)
    assert len(result) == 2
    assert_sets_equality_from_path(output_path, set())


def test_python_connector_immediate_upsert(tmp_path: pathlib.Path):
    output_path = tmp_path / "output.csv"

    class InputSchema(pw.Schema):
        a: int

    class TestSubject(pw.io.python.ConnectorSubject):
        @property
        def _session_type(self) -> SessionType:
            return SessionType.UPSERT

        def run(self):
            self._disable_commits()
            self._add_inner(api.ref_scalar(0), dict(a=3))
            self._add_inner(api.ref_scalar(0), dict(a=1))
            self._add_inner(api.ref_scalar(0), dict(a=4))
            self._add_inner(api.ref_scalar(0), dict(a=6))
            self._add_inner(api.ref_scalar(0), dict(a=2))
            self._enable_commits()

    table = pw.io.python.read(TestSubject(), schema=InputSchema)
    pw.io.csv.write(table, output_path)
    run()

    result = pd.read_csv(output_path)
    assert len(result) == 1
    assert_sets_equality_from_path(output_path, {"2,1"})


def test_python_connector_metadata():
    class TestSubject(pw.io.python.ConnectorSubject):
        @property
        def _with_metadata(self) -> bool:
            return True

        def run(self):
            def encode(obj):
                return json.dumps(obj).encode()

            self._add(api.ref_scalar(1), b"foo", encode({"createdAt": 1701273920}))
            self._add(api.ref_scalar(2), b"bar", encode({"createdAt": 1701273912}))
            self._add(api.ref_scalar(3), b"baz", encode({"createdAt": 1701283942}))

    class OutputSchema(pw.Schema):
        _metadata: pw.Json
        data: Any

    table: pw.Table = pw.io.python.read(TestSubject(), format="raw")
    result = table.select(
        pw.this.data, createdAt=pw.this._metadata["createdAt"].as_int()
    )

    table.schema.assert_matches_schema(OutputSchema)
    assert_table_equality(
        T(
            """
                | data | createdAt
            1   | foo  | 1701273920
            2   | bar  | 1701273912
            3   | baz  | 1701283942
            """,
        ).update_types(
            data=str,
            createdAt=Optional[int],
        ),
        result,
    )


def test_python_connector_values():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next(a=pd.Timestamp("2021-03-21T18:34:12"), b="abc".encode())
            self.next(a=pd.Timestamp("2022-04-01T11:12:12"), b="def".encode())
            self.next(a=pd.Timestamp("2023-01-01T00:00:00"), b="x".encode())

    class InputSchema(pw.Schema):
        a: pw.DateTimeNaive
        b: bytes

    result = pw.io.python.read(TestSubject(), schema=InputSchema)

    @pw.udf
    def encode(data: str) -> bytes:
        return data.encode()

    expected = T(
        """
        a                   | b
        2021-03-21T18:34:12 | abc
        2022-04-01T11:12:12 | def
        2023-01-01T00:00:00 | x
    """
    ).select(a=pw.this.a.dt.strptime("%Y-%m-%dT%H:%M:%S"), b=encode(pw.this.b))
    assert_table_equality_wo_index(result, expected)


def test_python_connector_defaults():
    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next(a=1, b="one")
            self.next(a=2)
            self.next(b="three")

    class InputSchema(pw.Schema):
        a: int = pw.column_definition(default_value=0)
        b: str = pw.column_definition(default_value="default")

    result = pw.io.python.read(TestSubject(), schema=InputSchema)

    expected = T(
        """
        a | b
        1 | one
        2 | default
        0 | three
    """
    )
    assert_table_equality_wo_index(result, expected)


def test_apply_bytes_full_cycle(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    input_full_contents = "abc\n\ndef\nghi"
    output_path = tmp_path / "output.json"
    write_lines(input_path, input_full_contents)

    def duplicate(b):
        return b + b

    table = pw.io.fs.read(
        input_path,
        format="binary",
        mode="static",
        autocommit_duration_ms=1000,
    )
    table = table.select(data=pw.apply(duplicate, pw.this.data))
    pw.io.jsonlines.write(table, output_path)
    run()

    with open(output_path) as f:
        result = json.load(f)
        assert result["data"] == base64.b64encode(
            ((input_full_contents + "\n") * 2).encode("utf-8")
        ).decode("utf-8")


def test_server_fail_on_port_wrong_range():
    class InputSchema(pw.Schema):
        k: int
        v: int

    queries, response_writer = pw.io.http.rest_connector(
        host="127.0.0.1",
        port=-1,
        schema=InputSchema,
        delete_completed_queries=False,
    )
    response_writer(queries.select(query_id=queries.id, result=pw.this.v))

    with pytest.raises(OverflowError, match="port must be 0-65535."):
        pw.run(monitoring_level=pw.MonitoringLevel.NONE)


def test_server_fail_on_incorrect_port_type():
    class InputSchema(pw.Schema):
        k: int
        v: int

    with pytest.raises(TypeError):
        pw.io.http.rest_connector(
            host="127.0.0.1",
            port=("8080",),
            schema=InputSchema,
            delete_completed_queries=False,
        )


def test_server_fail_on_unparsable_port():
    class InputSchema(pw.Schema):
        k: int
        v: int

    with pytest.raises(ValueError):
        pw.io.http.rest_connector(
            host="127.0.0.1",
            port="abc",
            schema=InputSchema,
            delete_completed_queries=False,
        )


def test_server_fail_on_incorrect_host():
    class InputSchema(pw.Schema):
        k: int
        v: int

    queries, response_writer = pw.io.http.rest_connector(
        host="127.0.0.1xx",
        port=23213,
        schema=InputSchema,
        delete_completed_queries=False,
    )
    response_writer(queries.select(query_id=queries.id, result=pw.this.v))

    with pytest.raises(socket.gaierror):
        pw.run(monitoring_level=pw.MonitoringLevel.NONE)


def test_kafka_read_without_group_id_raises_clear_error():
    # Pathway's Kafka reader uses 'subscribe', which librdkafka refuses to perform
    # without a configured 'group.id'. The connector surfaces this as a clear
    # ValueError at construction time, instead of an opaque
    # "Subscription error: Local: Unknown group" OSError at run time.
    with pytest.raises(
        ValueError,
        match="group.id",
    ):
        pw.io.kafka.read(
            rdkafka_settings={"bootstrap.servers": "kafka:9092"},
            topic="test_0",
            format="raw",
            autocommit_duration_ms=100,
        )


def test_kafka_incorrect_rdkafka_param(tmp_path: pathlib.Path):
    table = pw.io.kafka.read(
        rdkafka_settings={
            "bootstrap.servers": "kafka:9092",
            "group.id": "test_group",
            "bootstrap_servers": "kafka:9092",  # "_" instead of "." — invalid property
        },
        topic="test_0",
        format="raw",
        autocommit_duration_ms=100,
    )
    pw.io.csv.write(table, str(tmp_path / "output.csv"))

    with pytest.raises(
        ValueError,
        match="No such configuration property",
    ):
        pw.run()


def test_server_fail_on_duplicate_route():
    port = int(os.environ.get("PATHWAY_MONITORING_HTTP_PORT", "20000")) + 10005

    class InputSchema(pw.Schema):
        k: int
        v: int

    webserver = pw.io.http.PathwayWebserver(host="127.0.0.1", port=port)

    queries, response_writer = pw.io.http.rest_connector(
        webserver=webserver,
        route="/uppercase",
        schema=InputSchema,
        delete_completed_queries=False,
    )
    response_writer(queries.select(query_id=queries.id, result=pw.this.v))

    with pytest.raises(RuntimeError, match="Added route will never be executed"):
        _ = pw.io.http.rest_connector(
            webserver=webserver,
            route="/uppercase",
            schema=InputSchema,
            delete_completed_queries=False,
        )


def test_rest_connector_default_schema_skips_any_cast(caplog):
    default_schema = pw.schema_builder({"query": pw.column_definition()})
    subject = RestServerSubject.__new__(RestServerSubject)
    subject._schema = default_schema

    payload = {"query": "hello"}
    with caplog.at_level(logging.ERROR):
        subject._cast_types_to_schema(payload)

    assert payload == {"query": "hello"}
    assert not any(
        "Failed to cast column" in record.getMessage() for record in caplog.records
    )

    class TypedSchema(pw.Schema):
        n: int

    subject._schema = TypedSchema
    typed_payload = {"n": "42"}
    subject._cast_types_to_schema(typed_payload)
    assert typed_payload == {"n": 42}


@pytest.fixture
def pyfilesystem_zip_path(tmp_path: pathlib.Path) -> pathlib.Path:
    # Jenkins workspaces can contain @; this must remain a literal path, not URL auth.
    zip_path = tmp_path / "workspace@2" / "pyfs-testdata.zip"
    zip_path.parent.mkdir()
    fixture = pathlib.Path(__file__).parent / "data" / "pyfs-testdata.zip"
    zip_path.write_bytes(fixture.read_bytes())
    return zip_path


def test_pyfilesystem_simple(
    tmp_path: pathlib.Path, pyfilesystem_zip_path: pathlib.Path
):
    output_path = tmp_path / "output.txt"

    with ZipFS(os.fspath(pyfilesystem_zip_path)) as source:
        table = pw.io.pyfilesystem.read(
            source,
            mode="static",
            with_metadata=True,
        )
        pw.io.jsonlines.write(table, output_path)
        pw.run(monitoring_level=pw.MonitoringLevel.NONE)

    paths = set()
    names = set()
    with open(output_path, "r") as f:
        for line in f:
            data = json.loads(line)
            assert "_metadata" in data
            assert "data" in data
            assert "diff" in data
            assert "time" in data
            metadata = data["_metadata"]
            paths.add(metadata["path"])
            names.add(metadata["name"])
            assert metadata["size"] == len(base64.b64decode(data["data"]))

    assert names == set(["a.txt", "b.txt"])
    assert paths == set(["projects/a.txt", "projects/b.txt"])


def test_pyfilesystem_only_metadata(
    tmp_path: pathlib.Path, pyfilesystem_zip_path: pathlib.Path
):
    output_path = tmp_path / "output.txt"

    with ZipFS(os.fspath(pyfilesystem_zip_path)) as source:
        table = pw.io.pyfilesystem.read(
            source,
            mode="static",
            format="only_metadata",
        )
        pw.io.jsonlines.write(table, output_path)
        pw.run(monitoring_level=pw.MonitoringLevel.NONE)

    paths = set()
    names = set()
    with open(output_path, "r") as f:
        for line in f:
            data = json.loads(line)
            # Only the metadata is reported; the file contents are never read.
            assert data.keys() == {"_metadata", "time", "diff"}
            metadata = data["_metadata"]
            paths.add(metadata["path"])
            names.add(metadata["name"])

    assert names == set(["a.txt", "b.txt"])
    assert paths == set(["projects/a.txt", "projects/b.txt"])


@needs_multiprocessing_fork
def test_pyfilesystem_streaming(tmp_path: pathlib.Path):
    inputs_path = tmp_path / "inputs"
    os.mkdir(inputs_path)
    output_path = tmp_path / "output.txt"

    def stream_inputs():
        first_line = {"key": 1, "value": "one"}
        second_line = {"key": 20, "value": "twenty"}
        write_lines(inputs_path / "input1.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 1), 30, target=None
        )
        write_lines(inputs_path / "input1.jsonlines", json.dumps(second_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 3), 30, target=None
        )
        write_lines(inputs_path / "input1.jsonlines", json.dumps(first_line))
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 5), 30, target=None
        )
        os.remove(inputs_path / "input1.jsonlines")
        wait_result_with_checker(
            FileLinesNumberChecker(output_path, 6), 30, target=None
        )
        write_lines(inputs_path / "input2.jsonlines", json.dumps(first_line))

    t = threading.Thread(target=stream_inputs, daemon=True)
    t.start()

    with open_fs(os.fspath(inputs_path)) as source:
        table = pw.io.pyfilesystem.read(
            source,
            with_metadata=True,
            refresh_interval=0.1,
        )
        pw.io.jsonlines.write(table, output_path)
        wait_result_with_checker(FileLinesNumberChecker(output_path, 7), 30)

    t.join()


def _make_pyfilesystem_subject(source):
    from pathway.io.pyfilesystem import _PyFilesystemSubject

    return _PyFilesystemSubject(
        source,
        path="",
        mode="streaming",
        refresh_interval=0.1,
        with_metadata=False,
    )


def test_pyfilesystem_scan_survives_deletion_between_listing_and_stat(
    tmp_path: pathlib.Path,
):
    from fs.errors import ResourceNotFound

    inputs_path = tmp_path / "inputs"
    os.mkdir(inputs_path)
    write_lines(inputs_path / "input1.jsonlines", json.dumps({"key": 1}))
    write_lines(inputs_path / "input2.jsonlines", json.dumps({"key": 2}))

    with open_fs(os.fspath(inputs_path)) as source:
        subject = _make_pyfilesystem_subject(source)
        update = subject._get_snapshot_update()
        assert len(update.changed_paths) == 2
        assert update.deleted_paths == []

        # Simulate a file deleted between the directory listing and the stat
        # call: it is still returned by the walker, but stat fails. The scan
        # must survive and report the file as deleted.
        original_getmodified = source.getmodified

        def racy_getmodified(path):
            if path.endswith("input1.jsonlines"):
                raise ResourceNotFound(path)
            return original_getmodified(path)

        source.getmodified = racy_getmodified
        update = subject._get_snapshot_update()
        assert update.changed_paths == []
        assert len(update.deleted_paths) == 1
        assert update.deleted_paths[0].endswith("input1.jsonlines")


def test_pyfilesystem_scan_interrupted_by_dir_deletion_reports_no_false_deletions(
    tmp_path: pathlib.Path,
):
    from fs.errors import ResourceNotFound

    inputs_path = tmp_path / "inputs"
    os.mkdir(inputs_path)
    os.mkdir(inputs_path / "sub")
    write_lines(inputs_path / "input1.jsonlines", json.dumps({"key": 1}))
    write_lines(inputs_path / "sub" / "input2.jsonlines", json.dumps({"key": 2}))

    with open_fs(os.fspath(inputs_path)) as source:
        subject = _make_pyfilesystem_subject(source)
        update = subject._get_snapshot_update()
        assert len(update.changed_paths) == 2
        assert update.deleted_paths == []

        # Simulate a directory deleted in the middle of the traversal: the
        # walk is interrupted, so the files that were not reached must not be
        # falsely reported as deleted.
        original_scandir = source.scandir

        def racy_scandir(path, *args, **kwargs):
            if path.rstrip("/").endswith("sub"):
                raise ResourceNotFound(path)
            return original_scandir(path, *args, **kwargs)

        source.scandir = racy_scandir
        update = subject._get_snapshot_update()
        assert update.changed_paths == []
        assert update.deleted_paths == []


def test_airbyte_stream_state():
    # Actual github state used for commits
    # not_commits is a mock to check that one stream won't overwrite another
    destination = _PathwayAirbyteDestination(print, print)
    assert destination._state == {}
    destination._write(
        "_airbyte_states",
        [
            {
                "_airbyte_raw_id": "4450e616-fb46-458e-aa78-16c1f631dbfb",
                "_airbyte_job_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_slice_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_extracted_at": None,
                "_airbyte_loaded_at": "2024-03-15T16:01:13.809156",
                "_airbyte_data": '{"type": "STREAM", "stream": {"stream_descriptor": {"name": "commits", "namespace": null}, "stream_state": {"pathwaycom/pathway": {"main": {"created_at": "2024-03-15T11:13:53Z"}}}}}',  # noqa
            }
        ],
    )
    assert destination._state == {
        "commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-03-15T11:13:53Z"}}
        },
    }
    destination._write(
        "_airbyte_states",
        [
            {
                "_airbyte_raw_id": "4450e616-fb46-458e-aa78-16c1f631dbfb",
                "_airbyte_job_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_slice_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_extracted_at": None,
                "_airbyte_loaded_at": "2024-03-15T16:01:13.809156",
                "_airbyte_data": '{"type": "STREAM", "stream": {"stream_descriptor": {"name": "not_commits", "namespace": null}, "stream_state": {"pathwaycom/pathway": {"main": {"created_at": "2024-03-15T11:13:54Z"}}}}}',  # noqa
            }
        ],
    )
    assert destination._state == {
        "commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-03-15T11:13:53Z"}}
        },
        "not_commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-03-15T11:13:54Z"}}
        },
    }
    # Check that the state for a stream is updated
    destination._write(
        "_airbyte_states",
        [
            {
                "_airbyte_raw_id": "4450e616-fb46-458e-aa78-16c1f631dbfb",
                "_airbyte_job_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_slice_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_extracted_at": None,
                "_airbyte_loaded_at": "2024-03-15T16:01:13.809156",
                "_airbyte_data": '{"type": "STREAM", "stream": {"stream_descriptor": {"name": "commits", "namespace": null}, "stream_state": {"pathwaycom/pathway": {"main": {"created_at": "2024-03-15T11:13:55Z"}}}}}',  # noqa
            }
        ],
    )
    assert destination._state == {
        "commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-03-15T11:13:55Z"}}
        },
        "not_commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-03-15T11:13:54Z"}}
        },
    }


def test_airbyte_global_state():
    destination = _PathwayAirbyteDestination(print, print)
    assert destination._state == {}
    assert destination._shared_state is None
    destination._write(
        "_airbyte_states",
        [
            {
                "_airbyte_raw_id": "4450e616-fb46-458e-aa78-16c1f631dbfb",
                "_airbyte_job_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_slice_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_extracted_at": None,
                "_airbyte_loaded_at": "2024-03-15T16:01:13.809156",
                "_airbyte_data": '{"type": "GLOBAL", "global": {"stream_states": [{"stream_descriptor": {"name": "commits"}, "stream_state": {"pathwaycom/pathway": {"main": {"created_at": "2024-08-29T22:00:10Z"}}}}]}}',  # noqa
            }
        ],
    )
    assert destination._state == {
        "commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-08-29T22:00:10Z"}}
        },
    }
    assert destination._shared_state is None
    destination._write(
        "_airbyte_states",
        [
            {
                "_airbyte_raw_id": "4450e616-fb46-458e-aa78-16c1f631dbfb",
                "_airbyte_job_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_slice_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_extracted_at": None,
                "_airbyte_loaded_at": "2024-03-15T16:01:13.809156",
                "_airbyte_data": '{"type": "GLOBAL", "global": {"shared_state": "shared_test", "stream_states": [{"stream_descriptor": {"name": "commits"}, "stream_state": {"pathwaycom/pathway": {"main": {"created_at": "2024-08-29T22:00:10Z"}}}}]}}',  # noqa
            }
        ],
    )
    assert destination._state == {
        "commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-08-29T22:00:10Z"}}
        },
    }
    assert destination._shared_state == "shared_test"
    destination._write(
        "_airbyte_states",
        [
            {
                "_airbyte_raw_id": "4450e616-fb46-458e-aa78-16c1f631dbfb",
                "_airbyte_job_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_slice_started_at": "2024-03-15T16:01:07.374909",
                "_airbyte_extracted_at": None,
                "_airbyte_loaded_at": "2024-03-15T16:01:13.809156",
                "_airbyte_data": '{"type": "GLOBAL", "global": {"stream_states": [{"stream_descriptor": {"name": "commits"}, "stream_state": {"pathwaycom/pathway": {"main": {"created_at": "2024-08-29T22:00:10Z"}}}}]}}',  # noqa
            }
        ],
    )
    assert destination._state == {
        "commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-08-29T22:00:10Z"}}
        },
    }
    assert destination._shared_state is None


def test_airbyte_legacy_state():
    destination = _PathwayAirbyteDestination(lambda x: print(x), lambda x: print(x))
    assert destination._state == {}
    destination._write(
        "_airbyte_states",
        [
            {
                "_airbyte_raw_id": "b677b191-e0f5-4852-965c-c76e47127c99",
                "_airbyte_job_started_at": "2024-03-17T19:19:45.269451",
                "_airbyte_slice_started_at": "2024-03-17T19:19:45.269451",
                "_airbyte_extracted_at": None,
                "_airbyte_loaded_at": "2024-03-17T19:19:50.820893",
                "_airbyte_data": '{"data": {"commits": {"pathwaycom/pathway": {"main": {"created_at": "2024-03-15T18:24:20Z"}}}}}',  # noqa
            }
        ],
    )
    assert destination._state == {
        "commits": {
            "pathwaycom/pathway": {"main": {"created_at": "2024-03-15T18:24:20Z"}}
        },
    }


def test_subdirectories(tmp_path: pathlib.Path):
    nested_inputs_path = (
        tmp_path / "nested_level_1" / "nested_level_2" / "nested_level_3"
    )
    os.makedirs(nested_inputs_path)
    output_path = tmp_path / "output.json"
    write_lines(nested_inputs_path / "a.txt", "a\nb\nc")

    table = pw.io.plaintext.read(tmp_path / "nested_level_1", mode="static")
    pw.io.jsonlines.write(table, output_path)
    pw.run()

    assert FileLinesNumberChecker(output_path, 3)()


def test_glob_pattern(tmp_path: pathlib.Path):
    nested_inputs_path = (
        tmp_path / "nested_level_1" / "nested_level_2" / "nested_level_3"
    )
    os.makedirs(nested_inputs_path)
    output_path = tmp_path / "output.json"
    write_lines(nested_inputs_path / "a.txt", "a\nb\nc")
    write_lines(nested_inputs_path / "b.txt", "d\ne\nf\ng")

    table = pw.io.plaintext.read(tmp_path / "nested_level_1/**/b.txt", mode="static")
    pw.io.jsonlines.write(table, output_path)
    pw.run()

    assert FileLinesNumberChecker(output_path, 4)()


def test_glob_pattern_recurse_subdirs(tmp_path: pathlib.Path):
    os.makedirs(tmp_path / "input" / "foo" / "level2")
    write_lines(tmp_path / "input" / "foo" / "level2" / "a.txt", "a\nb\nc")
    write_lines(tmp_path / "input" / "f1.txt", "d\ne\nf\ng")
    write_lines(tmp_path / "input" / "bar.txt", "h\ni\nj\nk\nl")
    output_path = tmp_path / "output.json"

    table = pw.io.plaintext.read(tmp_path / "input/f*", mode="static")
    pw.io.jsonlines.write(table, output_path)
    pw.run()

    assert FileLinesNumberChecker(output_path, 7)()


def test_glob_pattern_nothing_matched(tmp_path: pathlib.Path):
    os.makedirs(tmp_path / "input" / "foo" / ".level2")
    write_lines(tmp_path / "input" / "foo" / ".level2" / ".a.txt", "a\nb\nc")
    write_lines(tmp_path / "input" / "f1.txt", "d\ne\nf\ng")
    write_lines(tmp_path / "input" / "bar.txt", "h\ni\nj\nk\nl")
    output_path = tmp_path / "output.json"

    table = pw.io.plaintext.read(tmp_path / "input/f", mode="static")
    pw.io.jsonlines.write(table, output_path)
    pw.run()

    assert FileLinesNumberChecker(output_path, 0)()


def test_raw_kafka_raises_no_value_specified_for_key():
    table = pw.Table.empty(data=bytes, _metadata=dict)
    with pytest.raises(
        ValueError,
        match="'value' must be specified if 'key' is not None",
    ):
        pw.io.kafka.write(
            table,
            topic_name="test",
            rdkafka_settings={"bootstrap.servers": "kafka:9092"},
            format="raw",
            key=table.data,
        )


@pytest.mark.parametrize("message_queue", ["kafka", "nats", "mqtt"])
def test_raw_mq_write_raises_no_column_selected(message_queue):
    table = pw.Table.empty(data=bytes, _metadata=dict)
    write = MESSAGE_QUEUE_WRITE_METHOD[message_queue]
    write_kwargs = MESSAGE_QUEUE_WRITE_KWARGS[message_queue]
    with pytest.raises(
        ValueError,
        match="'raw' format without explicit 'value' specification can only be used with single-column tables",
    ):
        write(
            table,
            format="raw",
            **write_kwargs,
        )


@pytest.mark.parametrize("message_queue", ["kafka", "nats", "mqtt"])
def test_raw_mq_raises_wrong_type(message_queue):
    table = pw.Table.empty(data=bytes, _metadata=dict)
    write = MESSAGE_QUEUE_WRITE_METHOD[message_queue]
    write_kwargs = MESSAGE_QUEUE_WRITE_KWARGS[message_queue]
    if message_queue == "kafka":
        # No key in MQTT and NATS
        with pytest.raises(
            ValueError,
            match=re.escape(
                "The key column must have one of the following types: (BYTES, STR, ANY)"
            ),
        ):
            write(
                table,
                format="raw",
                key=table._metadata,
                value=table.data,
                **write_kwargs,
            )

    with pytest.raises(
        ValueError,
        match=re.escape(
            "The value column must have one of the following types: (BYTES, STR, ANY)"
        ),
    ):
        write(
            table,
            format="raw",
            value=table._metadata,
            **write_kwargs,
        )


def test_non_ascii_characters(tmp_path: pathlib.Path):
    output_path = tmp_path / "output.csv"

    @pw.udf
    def replace_some_chars(a: str) -> str:
        return a.replace("b", "\n")

    t = pw.debug.table_from_markdown(
        """
        data
        aba
        ąęćśż
        قطة
    """
    ).select(data=replace_some_chars(pw.this.data))
    pw.io.csv.write(t, output_path)

    run_all()

    result = pd.read_csv(output_path)
    answers = set(result["data"])
    expected = ["a\na", "ąęćśż", "قطة"]
    for word in expected:
        assert word in answers


@needs_multiprocessing_fork
@pytest.mark.parametrize("env_vars", [None, {"''": "\"''''\"\""}, {"KEY": "VALUE"}])
@pytest.mark.xfail(reason="fails randomly")
def test_airbyte_local_run(env_vars, tmp_path_with_airbyte_config):
    table = pw.io.airbyte.read(
        tmp_path_with_airbyte_config / AIRBYTE_FAKER_CONNECTION_REL_PATH,
        ["users"],
        mode="static",
        execution_type="local",
        env_vars=env_vars,
    )

    with open(
        tmp_path_with_airbyte_config / AIRBYTE_FAKER_CONNECTION_REL_PATH, "r"
    ) as f:
        config = yaml.safe_load(f)["source"]
    airbyte_source = pw.io.airbyte._construct_local_source(
        config,
        streams=["users"],
        env_vars=env_vars,
    )
    assert isinstance(airbyte_source, VenvAirbyteSource)

    output_path = tmp_path_with_airbyte_config / "table.jsonl"
    pw.io.jsonlines.write(table, output_path)
    run_all()
    total_lines = 0
    with open(output_path, "r") as f:
        for _ in f:
            total_lines += 1
    assert total_lines == 500


@needs_multiprocessing_fork
@pytest.mark.parametrize("env_vars", [None, {"''": "\"''''\"\""}, {"KEY": "VALUE"}])
@pytest.mark.xfail(reason="fails randomly")
def test_airbyte_local_docker_run(env_vars, tmp_path_with_airbyte_config):
    table = pw.io.airbyte.read(
        tmp_path_with_airbyte_config / AIRBYTE_FAKER_CONNECTION_REL_PATH,
        ["users"],
        mode="static",
        execution_type="local",
        env_vars=env_vars,
        enforce_method="docker",
    )

    with open(
        tmp_path_with_airbyte_config / AIRBYTE_FAKER_CONNECTION_REL_PATH, "r"
    ) as f:
        config = yaml.safe_load(f)["source"]
    airbyte_source = pw.io.airbyte._construct_local_source(
        config,
        streams=["users"],
        env_vars=env_vars,
        enforce_method="docker",
    )
    assert isinstance(airbyte_source, DockerAirbyteSource)

    output_path = tmp_path_with_airbyte_config / "table.jsonl"
    pw.io.jsonlines.write(table, output_path)
    run_all()
    total_lines = 0
    with open(output_path, "r") as f:
        for _ in f:
            total_lines += 1
    assert total_lines == 500


def test_airbyte_venv_connector_install_is_bounded_in_time(monkeypatch):
    """A stalled ``pip install`` of the connector package must not hang the
    pipeline: every attempt runs with a timeout, is retried, and after the last
    attempt a clear error is raised."""
    from pathway.third_party.airbyte_serverless import sources

    # The interpreter probe also goes through subprocess.run, which this
    # test replaces — pin the choice to the running interpreter upfront.
    monkeypatch.setattr(sources, "find_connector_python", lambda: sys.executable)
    monkeypatch.setattr(sources.venv, "create", lambda *args, **kwargs: None)
    monkeypatch.setattr(sources, "PIP_INSTALL_RETRY_DELAY", 0.0)
    attempts = []

    def stalled_pip_run(cmd, *args, **kwargs):
        assert kwargs.get("timeout") is not None
        attempts.append(cmd)
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=kwargs["timeout"])

    monkeypatch.setattr(sources.subprocess, "run", stalled_pip_run)
    with pytest.raises(RuntimeError, match="Failed to install package"):
        VenvAirbyteSource("source-faker", config={}, streams=["users"])
    assert len(attempts) == sources.MAX_PIP_INSTALL_ATTEMPTS


def test_airbyte_venv_connector_install_runs_pip_once_on_success(monkeypatch):
    from pathway.third_party.airbyte_serverless import sources

    # The interpreter probe also goes through subprocess.run, which this
    # test replaces — pin the choice to the running interpreter upfront.
    monkeypatch.setattr(sources, "find_connector_python", lambda: sys.executable)
    monkeypatch.setattr(sources.venv, "create", lambda *args, **kwargs: None)
    successful_runs = []

    def successful_pip_run(cmd, *args, **kwargs):
        successful_runs.append(cmd)
        return subprocess.CompletedProcess(cmd, returncode=0, stdout=b"", stderr=b"")

    monkeypatch.setattr(sources.subprocess, "run", successful_pip_run)
    VenvAirbyteSource("source-faker", config={}, streams=["users"])
    assert len(successful_runs) == 1


@needs_multiprocessing_fork
@pytest.mark.parametrize("enforce_method", ["venv", "docker"])
@pytest.mark.xfail(reason="fails randomly")
def test_airbyte_persistence(enforce_method, tmp_path_with_airbyte_config):
    output_path = tmp_path_with_airbyte_config / "table.jsonl"
    pstorage_path = tmp_path_with_airbyte_config / "PStorage"

    def run_pathway_program(n_expected_records):
        table = pw.io.airbyte.read(
            tmp_path_with_airbyte_config / AIRBYTE_FAKER_CONNECTION_REL_PATH,
            ["users"],
            mode="static",
            execution_type="local",
            enforce_method=enforce_method,
        )
        pw.io.jsonlines.write(table, output_path)
        run_all(
            persistence_config=pw.persistence.Config(
                backend=pw.persistence.Backend.filesystem(pstorage_path),
                snapshot_access=api.SnapshotAccess.OFFSETS_ONLY,
            )
        )

        total_lines = 0
        with open(output_path, "r") as f:
            for _ in f:
                total_lines += 1
        assert total_lines == n_expected_records
        G.clear()

    run_pathway_program(500)
    run_pathway_program(0)


@needs_multiprocessing_fork
@xfail_on_python_3_10
@pytest.mark.skipif(
    find_connector_python() is None,
    reason="no CPython supported by the Airbyte connector packages is available",
)
def test_airbyte_persistence_error_message(tmp_path_with_airbyte_config):
    output_path = tmp_path_with_airbyte_config / "table.jsonl"
    pstorage_path = tmp_path_with_airbyte_config / "PStorage"
    table = pw.io.airbyte.read(
        tmp_path_with_airbyte_config / AIRBYTE_FAKER_CONNECTION_REL_PATH,
        streams=["users", "purchases"],
        mode="static",
    )
    pw.io.jsonlines.write(table, output_path)
    with pytest.raises(
        RuntimeError,
        match="Persistence in airbyte connector is supported only for the case of a single stream. "
        "Please use several airbyte connectors with one stream per connector to persist the state.",
    ):
        run_all(
            persistence_config=pw.persistence.Config(
                backend=pw.persistence.Backend.filesystem(pstorage_path),
                snapshot_access=api.SnapshotAccess.OFFSETS_ONLY,
            )
        )


@needs_multiprocessing_fork
def test_persistence_one_worker_has_no_committed_timestamp(tmp_path):
    # This test only makes sense when there are at least two Pathway workers
    input_path = tmp_path / "input.csv"
    output_path = tmp_path / "output.csv"
    persistent_storage_path = tmp_path / "PStorage"
    data = """
        k | v
        1 | foo
        2 | bar
        3 | baz
    """
    write_csv(input_path, data)

    def run_identity_transformation():
        G.clear()

        class InputSchema(pw.Schema):
            k: int = pw.column_definition(primary_key=True)
            v: str

        table = pw.io.csv.read(input_path, schema=InputSchema, mode="static")
        pw.io.csv.write(table, output_path)
        persistence_config = pw.persistence.Config(
            pw.persistence.Backend.filesystem(persistent_storage_path),
        )
        run_all(persistence_config=persistence_config)

    run_identity_transformation()
    result = pd.read_csv(output_path, usecols=["k", "v"], index_col=["k"]).sort_index()
    expected = pd.read_csv(input_path, usecols=["k", "v"], index_col=["k"]).sort_index()
    assert result.equals(expected)

    # Remove metadata saved by the worker `0`
    for file in persistent_storage_path.iterdir():
        if file.is_file() and file.match("*-0-[01]"):
            file.unlink()

    # Even though there are other workers that still have the advanced time,
    # we must run the whole process again
    run_identity_transformation()
    result = pd.read_csv(output_path, usecols=["k", "v"], index_col=["k"]).sort_index()
    expected = pd.read_csv(input_path, usecols=["k", "v"], index_col=["k"]).sort_index()
    assert result.equals(expected)


@pytest.mark.parametrize(
    "connector_name,reader_factory,error_match",
    [
        pytest.param(
            "iceberg",
            lambda schema: pw.io.iceberg.read(
                catalog=pw.io.iceberg.RestCatalog(uri="http://localhost:8181"),
                namespace=["app"],
                table_name="test",
                schema=schema,
            ),
            "Iceberg reader requires explicit primary key fields specification",
            id="iceberg",
        ),
        pytest.param(
            "mssql",
            lambda schema: pw.io.mssql.read(
                connection_string=(
                    "Server=tcp:ignored,1433;Database=x;User Id=u;Password=p"
                ),
                table_name="whatever",
                schema=schema,
                mode="static",
            ),
            "pw.io.mssql.read requires at least one primary key",
            id="mssql",
        ),
    ],
)
@only_with_license_key("connector_name", ["iceberg", "mssql"])
def test_reader_requires_primary_key(connector_name, reader_factory, error_match):
    """Connectors that need a primary key to identify rows must reject a
    schema that doesn't declare one, at `read()` time, before any I/O —
    surfacing a clear ValueError rather than a cryptic runtime failure
    later on."""

    class InputSchema(pw.Schema):
        k: int
        v: str

    with pytest.raises(ValueError, match=error_match):
        reader_factory(InputSchema)


@pytest.mark.parametrize("data_format", ["delta", "json", "csv"])
@only_with_license_key("data_format", ["delta"])
def test_py_object_wrapper_serialization(tmp_path: pathlib.Path, data_format):
    input_path = tmp_path / "input.jsonl"
    auxiliary_path = tmp_path / "auxiliary-storage"
    output_path = tmp_path / "output.jsonl"
    input_path.write_text("test")

    table = pw.io.plaintext.read(input_path, mode="static")
    table = table.select(data=pw.this.data, fun=pw.wrap_py_object(len, serializer=pickle))  # type: ignore
    if data_format == "delta":
        pw.io.deltalake.write(table, auxiliary_path)
    elif data_format == "json":
        pw.io.jsonlines.write(table, auxiliary_path)
    elif data_format == "csv":
        pw.io.csv.write(table, auxiliary_path)
    else:
        raise ValueError(f"Unknown data format: {data_format}")
    run_all()
    G.clear()

    class InputSchema(pw.Schema):
        data: str = pw.column_definition(primary_key=True)
        fun: pw.PyObjectWrapper

    @pw.udf
    def use_python_object(a: pw.PyObjectWrapper, x: str) -> int:
        return a.value(x)

    if data_format == "delta":
        table = pw.io.deltalake.read(auxiliary_path, schema=InputSchema, mode="static")
    elif data_format == "json":
        table = pw.io.jsonlines.read(auxiliary_path, schema=InputSchema, mode="static")
    elif data_format == "csv":
        table = pw.io.csv.read(auxiliary_path, schema=InputSchema, mode="static")
    else:
        raise ValueError(f"Unknown data format: {data_format}")
    table = table.select(len=use_python_object(pw.this.fun, pw.this.data))
    pw.io.jsonlines.write(table, output_path)
    run_all()

    with open(output_path, "r") as f:
        data = json.load(f)
        assert data["len"] == 4


@pytest.mark.parametrize("data_format", ["delta", "delta_stored_schema", "json", "csv"])
@pytest.mark.parametrize("with_optionals", [False, True])
@only_with_license_key("data_format", ["delta", "delta_stored_schema"])
def test_different_types_serialization(
    tmp_path: pathlib.Path, data_format, with_optionals, serialization_tester
):
    auxiliary_path = tmp_path / "auxiliary-storage"

    table, known_rows = serialization_tester.create_variety_table(with_optionals)
    if data_format == "delta" or data_format == "delta_stored_schema":
        pw.io.deltalake.write(table, auxiliary_path)
    elif data_format == "json":
        pw.io.jsonlines.write(table, auxiliary_path)
    elif data_format == "csv":
        pw.io.csv.write(table, auxiliary_path)
    else:
        raise ValueError(f"Unknown data format: {data_format}")
    run_all()
    G.clear()

    class Checker:
        def __init__(self):
            self.n_processed_rows = 0

        def __call__(self, key, row, time, is_addition):
            self.n_processed_rows += 1
            column_values = known_rows[row["pkey"]]
            for field, expected_value in column_values.items():
                if isinstance(expected_value, np.ndarray):
                    assert row[field].shape == expected_value.shape
                    assert (row[field] == expected_value).all()
                else:
                    expected_values = [expected_value]
                    if data_format == "csv" and expected_value is None:
                        # Impossible to parse unambiguosly, hence allowing string "None"
                        # or base64-decoded option
                        if field == "string":
                            expected_values.append("None")
                        elif field == "binary_data":
                            expected_values.append(base64.b64decode("None"))

                    assert row[field] in expected_values

    InputSchema = table.schema
    if data_format == "delta":
        table = pw.io.deltalake.read(auxiliary_path, schema=InputSchema, mode="static")
    elif data_format == "delta_stored_schema":
        table = pw.io.deltalake.read(auxiliary_path, mode="static")
    elif data_format == "json":
        table = pw.io.jsonlines.read(auxiliary_path, schema=InputSchema, mode="static")
    elif data_format == "csv":
        table = pw.io.csv.read(auxiliary_path, schema=InputSchema, mode="static")
    else:
        raise ValueError(f"Unknown data format: {data_format}")
    checker = Checker()
    pw.io.subscribe(table, on_change=checker)
    run_all()
    assert checker.n_processed_rows == len(known_rows)


@pytest.mark.parametrize("message_queue", ["kafka", "nats", "mqtt"])
def test_message_queue_topic_name_error(message_queue, tmp_path: pathlib.Path):
    input_path = tmp_path / "input.jsonl"
    write = MESSAGE_QUEUE_WRITE_METHOD[message_queue]
    write_kwargs = copy.deepcopy(MESSAGE_QUEUE_WRITE_KWARGS[message_queue])

    class InputSchema(pw.Schema):
        k: int = pw.column_definition(primary_key=True)
        v: str

    table = pw.io.jsonlines.read(input_path, schema=InputSchema)
    if "topic" in write_kwargs:
        write_kwargs["topic"] = table.k
    if "topic_name" in write_kwargs:
        write_kwargs["topic_name"] = table.k
    with pytest.raises(
        ValueError,
        match="The topic name column must have a string type, however <class 'int'> is used",
    ):
        write(table, format="json", **write_kwargs)


def test_output_column_sorting_by_references(tmp_path: pathlib.Path):
    data = """
        k | v   | vv
        1 | foo | bar
        2 | bar | bar
        3 | baz | baz
    """
    input_path = tmp_path / "input.csv"
    output_path = tmp_path / "output.jsonl"
    write_csv(input_path, data)

    class InputSchema(pw.Schema):
        k: int = pw.column_definition(primary_key=True)
        v: str
        vv: str

    class TestCallback:
        def __init__(self):
            self.target_column_values = []

        def __call__(self, key, row, time, is_addition):
            self.target_column_values.append(row["k"])

    def check_indices_in_output(callback: TestCallback, expected_indices: list[int]):
        run_all()
        indices_in_output = []
        with open(output_path, "r") as f:
            for line in f:
                data = json.loads(line)
                indices_in_output.append(data["k"])
        assert indices_in_output == expected_indices
        assert callback.target_column_values == expected_indices
        G.clear()

    on_change_callback = TestCallback()
    table = pw.io.csv.read(input_path, schema=InputSchema, mode="static")
    pw.io.fs.write(table, output_path, format="json", sort_by=[table.v])
    pw.io.subscribe(table, on_change_callback, sort_by=[table.v])
    check_indices_in_output(on_change_callback, [2, 3, 1])

    on_change_callback = TestCallback()
    table = pw.io.csv.read(input_path, schema=InputSchema, mode="static")
    pw.io.fs.write(table, output_path, format="json", sort_by=[table.vv, table.v])
    pw.io.subscribe(table, on_change_callback, sort_by=[table.vv, table.v])
    check_indices_in_output(on_change_callback, [2, 1, 3])

    on_change_callback = TestCallback()
    table = pw.io.csv.read(input_path, schema=InputSchema, mode="static")
    pw.io.fs.write(table, output_path, format="json", sort_by=[table.k])
    pw.io.subscribe(table, on_change_callback, sort_by=[table.k])
    check_indices_in_output(on_change_callback, [1, 2, 3])


def test_output_column_sorting_foreign_columns_error_fs(tmp_path: pathlib.Path):
    input_path_1 = tmp_path / "input_1.csv"
    input_path_2 = tmp_path / "input_2.csv"
    output_path = tmp_path / "output.jsonl"

    class InputSchema(pw.Schema):
        k: int = pw.column_definition(primary_key=True)
        v: str
        vv: str

    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema, mode="static")
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema, mode="static")

    with pytest.raises(
        ValueError,
        match="The column <table1>.v doesn't belong to the target table *",
    ):
        pw.io.fs.write(table_1, output_path, format="json", sort_by=[table_2.v])


def test_output_column_sorting_foreign_columns_error_subscribe(tmp_path: pathlib.Path):
    input_path_1 = tmp_path / "input_1.csv"
    input_path_2 = tmp_path / "input_2.csv"

    class InputSchema(pw.Schema):
        k: int = pw.column_definition(primary_key=True)
        v: str
        vv: str

    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema, mode="static")
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema, mode="static")
    with pytest.raises(
        ValueError,
        match="The column <table1>.v doesn't belong to the target table *",
    ):
        pw.io.subscribe(table_1, lambda **kwargs: print(kwargs), sort_by=[table_2.v])


def test_csv_escaping(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.txt"
    output_path = tmp_path / "output.csv"
    test_text = 'ab,,":,,cdefgh\\ \'\' " hello ",, \\ \' "" s"d,sd ,"'
    input_path.write_text(test_text)
    table = pw.io.plaintext.read(input_path, mode="static")
    pw.io.csv.write(table, output_path)
    run_all()
    result = pd.read_csv(output_path, usecols=["data"])
    assert set(result["data"]) == {test_text}


def test_csv_preserves_utc_timestamps_with_z_suffix(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.csv"
    output_path = tmp_path / "output.csv"
    input_path.write_text(
        "invoice_id,issued\n"
        "00041,2025-01-01T00:00:00Z\n"
        "00042,2025-01-01T00:00:00.000000016Z\n"
        "00043,2025-01-01T00:00:00.000000016z\n"
        "00044,2025-01-01T00:00:00.000000016+00:00\n"
        "00045,2025-01-01T05:30:00+0530\n",
        encoding="utf-8",
    )

    class InputSchema(pw.Schema):
        invoice_id: str = pw.column_definition(primary_key=True)
        issued: pw.DateTimeUtc

    table = pw.io.csv.read(input_path, schema=InputSchema, mode="static")
    pw.io.csv.write(table, output_path)
    run_all()

    result = pd.read_csv(output_path, dtype={"invoice_id": str})
    assert len(result) == 5
    assert dict(zip(result["invoice_id"], result["issued"], strict=True)) == {
        "00041": "2025-01-01T00:00:00.000000000+0000",
        "00042": "2025-01-01T00:00:00.000000016+0000",
        "00043": "2025-01-01T00:00:00.000000016+0000",
        "00044": "2025-01-01T00:00:00.000000016+0000",
        "00045": "2025-01-01T00:00:00.000000000+0000",
    }


def test_json_csv_serialization(tmp_path: pathlib.Path):
    input_path = tmp_path / "input.jsonl"
    output_path = tmp_path / "output.csv"
    output_path_2 = tmp_path / "output_2.csv"
    test_json_object = {
        "int": 1,
        "float": 1.1,
        "string": "hello",
        "bool_true": True,
        "bool_false": False,
        "list": ["one", "two", "three", "four", "five"],
        "map": {
            "one": "two",
            "three": ["four", "five"],
            "six": True,
            "seven": False,
            "nine": 9,
            "ten": 10.01,
            "eleven": {"twelve": "thirteen"},
        },
    }
    data = {
        "data": test_json_object,
    }
    input_path.write_text(json.dumps(data))

    class InputSchema(pw.Schema):
        data: pw.Json

    table = pw.io.jsonlines.read(input_path, schema=InputSchema, mode="static")
    pw.io.csv.write(table, output_path)
    run_all()
    result = pd.read_csv(output_path, usecols=["data"])
    parsed_back_data = json.loads(result["data"][0])
    assert parsed_back_data == test_json_object

    G.clear()
    table = pw.io.csv.read(output_path, schema=InputSchema, mode="static")
    pw.io.csv.write(table, output_path_2)
    run_all()
    result = pd.read_csv(output_path_2, usecols=["data"])
    parsed_back_data = json.loads(result["data"][0])
    assert parsed_back_data == test_json_object


def test_synchronization_group_errors(tmp_path):
    input_path_1 = tmp_path / "1.csv"
    input_path_2 = tmp_path / "2.csv"

    class InputSchema(pw.Schema):
        k: int = pw.column_definition(primary_key=True)
        m: int
        v: str
        dt_naive: pw.DateTimeNaive
        dt_utc: pw.DateTimeUtc

    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema)
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema)
    table_3 = table_2.select(k=pw.this.k + 1)

    with pytest.raises(
        ValueError,
        match="Only unchanged columns of an input tables can be used in input synchronization groups",
    ):
        pw.io.register_input_synchronization_group(
            table_1.k, table_3.k, max_difference=10
        )

    G.clear()
    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema)
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema)
    with pytest.raises(
        ValueError,
        match="Only one column from a table can be used in a synchronization group",
    ):
        pw.io.register_input_synchronization_group(
            table_1.k, table_2.k, table_1.m, max_difference=10
        )

    G.clear()
    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema)
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema)
    with pytest.raises(
        ValueError,
        match="At least two columns must participate in a connector group",
    ):
        pw.io.register_input_synchronization_group(table_1.k, max_difference=10)

    G.clear()
    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema)
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema)
    with pytest.raises(
        ValueError,
        match="Fields of type <class 'str'> are not supported in connector groups",
    ):
        pw.io.register_input_synchronization_group(
            table_1.v, table_2.v, max_difference=10
        )

    G.clear()
    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema)
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema)
    with pytest.raises(
        ValueError,
        match="If max_difference is a Duration, the values of a column must either "
        "have a type of DateTimeUtc, DateTimeNaive or Duration. "
        "However, the column '<table1>.k' has type '<class 'int'>'",
    ):
        pw.io.register_input_synchronization_group(
            table_1.k, table_2.k, max_difference=datetime.timedelta(minutes=10)
        )

    G.clear()
    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema)
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema)
    with pytest.raises(
        ValueError,
        match="All synchronization group column types must coincide. "
        "However several types have been detected: 'DATE_TIME_NAIVE', 'DATE_TIME_UTC'",
    ):
        pw.io.register_input_synchronization_group(
            table_1.dt_naive,
            table_2.dt_utc,
            max_difference=datetime.timedelta(minutes=10),
        )

    G.clear()
    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema)
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema)
    with pytest.raises(
        ValueError,
        match="The 'max_difference' must either be an integer or a datetime.timedelta",
    ):
        pw.io.register_input_synchronization_group(
            table_1.dt_naive,
            table_2.dt_naive,
            max_difference="ten minutes",
        )
    with pytest.raises(
        ValueError,
        match="The 'max_difference' can't be negative",
    ):
        pw.io.register_input_synchronization_group(
            table_1.k, table_2.k, max_difference=datetime.timedelta(microseconds=-5)
        )

    G.clear()
    table_1 = pw.io.csv.read(input_path_1, schema=InputSchema)
    table_2 = pw.io.csv.read(input_path_2, schema=InputSchema)
    with pytest.raises(
        ValueError,
        match="The 'max_difference' can't be negative",
    ):
        pw.io.register_input_synchronization_group(
            table_1.k, table_2.k, max_difference=-10
        )


@needs_multiprocessing_fork
@pytest.mark.parametrize(
    "plan",
    [
        {
            "source_1": [
                {"k": 1, "v": "one"},
                {"k": 2, "v": "two"},
                {"k": 3, "v": "three"},
                {"k": 10, "v": "ten"},
            ],
            "source_2": [
                {"k": 1, "v": "ONE"},
                {"k": 2, "v": "TWO"},
                {"k": 5, "v": "FIVE"},
                {"k": 30, "v": "THIRTY"},
            ],
            "expected_entries": 7,
        },
        {
            "source_1": [
                {"k": 1, "v": "one"},
            ],
            "source_2": [
                {"k": 1, "v": "ONE"},
                {"k": 2, "v": "TWO"},
                {"k": 3, "v": "FIVE"},
                {"k": 11, "v": "ELEVEN"},
                {"k": 12, "v": "TWELVE"},
            ],
            "expected_entries": 5,
        },
        {
            "source_1": [
                {"k": 1, "v": "one"},
                {"k": 12, "v": "twelve"},
            ],
            "source_2": [
                {"k": 1, "v": "ONE"},
                {"k": 12, "v": "TWELVE"},
            ],
            "expected_entries": 4,
        },
        {
            "source_1": [
                {"k": 1, "v": "one"},
                {"k": 2, "v": "two"},
                {"k": 3, "v": "three"},
                {"k": 4, "v": "four"},
                {"k": 5, "v": "five"},
            ],
            "source_2": [{"k": 1, "v": "ONE"}, {"k": 15, "v": "FIFTEEN"}],
            "expected_entries": 7,
        },
        {
            "source_1": [
                {"k": 50, "v": "fifty"},
                {"k": 10, "v": "ten"},
                {"k": 100, "v": "hundred"},
            ],
            "source_2": [
                {"k": 10, "v": "TEN"},
                {"k": 1000, "v": "THOUSAND"},
            ],
            "expected_entries": 4,
        },
        {
            "source_1": [
                {"k": 1, "v": "one"},
                {"k": 2, "v": "two"},  # Has bigger priority, bigger entries won't pass
            ],
            "source_2": [
                {"k": 1, "v": "ONE"},
                {"k": 2, "v": "TWO"},
                {"k": 3, "v": "THREE"},
                {"k": 4, "v": "FOUR"},
                {"k": 5, "v": "FIVE"},
                {"k": 6, "v": "SIX"},
                {"k": 7, "v": "SEVEN"},
            ],
            "expected_entries": 4,
            "sync_params_1": {"priority": 1},
        },
        {
            "source_1": [
                {"k": 1, "v": "one"},
                {"k": 2, "v": "two"},  # Becomes idle, then everything passes
            ],
            "source_2": [
                {"k": 1, "v": "ONE"},
                {"k": 2, "v": "TWO"},
                {"k": 3, "v": "THREE"},
                {"k": 4, "v": "FOUR"},
                {"k": 5, "v": "FIVE"},
                {"k": 6, "v": "SIX"},
                {"k": 7, "v": "SEVEN"},
            ],
            "expected_entries": 9,
            "sync_params_1": {
                "priority": 1,
                "idle_duration": datetime.timedelta(seconds=2),
            },
        },
        {
            "source_1": [
                {"k": 0, "v": "zero"},
                {"k": 100, "v": "hundreed"},
            ],
            "source_2": [
                {"k": 0, "v": "ZERO"},
                {"k": 1, "v": "ONE"},  # Has no priority to push global max, 100 passes
            ],
            "expected_entries": 4,
            "sync_params_1": {"priority": 1},
        },
        {
            "source_1": [
                {"k": 0, "v": "zero"},
                {"k": 100, "v": "hundreed"},
            ],
            "source_2": [
                {"k": 0, "v": "ZERO"},
                {"k": 1, "v": "ONE"},  # Has max priority hence pushes the global max
            ],
            "expected_entries": 3,
        },
        {
            "source_1": [
                {"k": 0, "v": "zero"},
            ],
            "source_2": [
                {"k": 0, "v": "ZERO"},
                {"k": 20, "v": "TWENTY"},  # Will be stuck without `idle_duration`
            ],
            "sync_params_1": {"idle_duration": datetime.timedelta(seconds=3)},
            "expected_entries": 3,
        },
    ],
)
@pytest.mark.parametrize("type_", ["Int", "Duration", "DateTimeUtc", "DateTimeNaive"])
def test_synchronization_group(tmp_path, plan, type_):
    input_path_1 = tmp_path / "input_1"
    input_path_2 = tmp_path / "input_2"
    os.mkdir(input_path_1)
    os.mkdir(input_path_2)

    if type_ == "Int":
        max_difference = 10
    elif type_ in ("DateTimeUtc", "DateTimeNaive", "Duration"):
        max_difference = datetime.timedelta(seconds=10)
    else:
        raise ValueError(f"Unexpected type: {type_}")

    def stream_inputs(input_path: pathlib.Path, plan: list[dict]):
        time.sleep(1)
        for index, entry in enumerate(plan):
            raw_value = entry["k"]
            prepared_entry = {"v": entry["v"]}
            if type_ == "Int":
                prepared_entry["k"] = raw_value
            elif type_ == "Duration":
                prepared_entry["k"] = raw_value * 1_000_000_000
            elif type_ == "DateTimeUtc":
                prepared_entry["k"] = datetime.datetime.fromtimestamp(
                    raw_value, tz=datetime.timezone.utc
                ).isoformat()
            elif type_ == "DateTimeNaive":
                prepared_entry["k"] = datetime.datetime.fromtimestamp(
                    raw_value
                ).isoformat()
            else:
                raise ValueError(f"Unexpected type: {type_}")
            with open(input_path / f"{index}.jsonl", "w") as f:
                json.dump(prepared_entry, f)
            time.sleep(0.5)

    output_path = tmp_path / "output.csv"

    if type_ == "Int":
        TrackedFieldType = int
    elif type_ == "Duration":
        TrackedFieldType = pw.Duration
    elif type_ == "DateTimeUtc":
        TrackedFieldType = pw.DateTimeUtc
    elif type_ == "DateTimeNaive":
        TrackedFieldType = pw.DateTimeNaive
    else:
        raise ValueError(f"Unexpected type: {type_}")

    class InputSchema(pw.Schema):
        k: TrackedFieldType
        v: str

    table_1 = pw.io.jsonlines.read(
        input_path_1, schema=InputSchema, autocommit_duration_ms=20
    )
    table_2 = pw.io.jsonlines.read(
        input_path_2, schema=InputSchema, autocommit_duration_ms=20
    )
    table_1.promise_universes_are_disjoint(table_2)
    table_merged = table_1.concat(table_2)
    pw.io.register_input_synchronization_group(
        pw.io.SynchronizedColumn(table_1.k, **plan.get("sync_params_1", {})),
        pw.io.SynchronizedColumn(table_2.k, **plan.get("sync_params_2", {})),
        max_difference=max_difference,
    )
    pw.io.csv.write(table_merged, output_path)

    inputs_thread_1 = threading.Thread(
        target=stream_inputs, args=(input_path_1, plan["source_1"]), daemon=True
    )
    inputs_thread_1.start()
    inputs_thread_2 = threading.Thread(
        target=stream_inputs, args=(input_path_2, plan["source_2"]), daemon=True
    )
    inputs_thread_2.start()

    wait_result_with_checker(
        CsvLinesNumberChecker(output_path, plan["expected_entries"]),
        99,
        double_check_interval=3.0,
    )
    inputs_thread_1.join()
    inputs_thread_2.join()

    checker = CsvLinesNumberChecker(output_path, plan["expected_entries"])
    assert checker()


@needs_multiprocessing_fork
@pytest.mark.parametrize(
    "plan",
    [
        {
            "source_1": [[{"k": 1, "v": "one"}, {"k": 20, "v": "twenty"}]],
            "source_2": [
                [{"k": 1, "v": "ONE"}],
            ],
            # The first file couldn't pass in full, file reads are atomic, hence only record at the output
            "expected_entries": 1,
        },
        {
            "source_1": [[{"k": 1, "v": "one"}, {"k": 20, "v": "twenty"}]],
            "source_2": [
                [{"k": 1, "v": "ONE"}],
                [{"k": 15, "v": "FIFTEEN"}],
            ],
            "expected_entries": 4,
        },
    ],
)
def test_synchronization_groups_respect_atomicity(tmp_path, plan):
    input_path_1 = tmp_path / "input_1"
    input_path_2 = tmp_path / "input_2"
    output_path = tmp_path / "output.csv"
    os.mkdir(input_path_1)
    os.mkdir(input_path_2)

    class InputSchema(pw.Schema):
        k: int
        v: str

    def stream_inputs(input_path: pathlib.Path, plan: list[dict]):
        time.sleep(1)
        for index, jsonlines in enumerate(plan):
            with open(input_path / f"{index}.jsonl", "w") as f:
                for jsonline in jsonlines:
                    f.write(json.dumps(jsonline))
                    f.write("\n")
            time.sleep(0.5)

    table_1 = pw.io.jsonlines.read(
        input_path_1, schema=InputSchema, autocommit_duration_ms=20
    )
    table_2 = pw.io.jsonlines.read(
        input_path_2, schema=InputSchema, autocommit_duration_ms=20
    )
    table_1.promise_universes_are_disjoint(table_2)
    table_merged = table_1.concat(table_2)
    pw.io.register_input_synchronization_group(table_1.k, table_2.k, max_difference=10)
    pw.io.csv.write(table_merged, output_path)

    inputs_thread_1 = threading.Thread(
        target=stream_inputs, args=(input_path_1, plan["source_1"]), daemon=True
    )
    inputs_thread_1.start()
    inputs_thread_2 = threading.Thread(
        target=stream_inputs, args=(input_path_2, plan["source_2"]), daemon=True
    )
    inputs_thread_2.start()

    wait_result_with_checker(
        CsvLinesNumberChecker(output_path, plan["expected_entries"]), 99
    )


def test_kafka_append_only():
    table = pw.io.kafka.read(
        rdkafka_settings={"bootstrap.servers": "kafka:9092", "group.id": "test_group"},
        topic="topic",
    )
    assert table.is_append_only

    table = pw.io.kafka.simple_read("server", "topic")
    assert table.is_append_only

    class InputSchema(pw.Schema):
        data: str

    # Also uses Kafka, yet a different connector
    table = pw.io.debezium.read(
        rdkafka_settings={},
        topic_name="topic",
        db_type=DebeziumDBType.MONGO_DB,
        schema=InputSchema,
    )
    assert not table.is_append_only

    table = pw.io.debezium.read(
        rdkafka_settings={}, topic_name="topic", schema=InputSchema
    )
    assert not table.is_append_only


def test_psql_output_connector_casts():
    class DfSchema(pw.Schema):
        a: float

    table = pw.debug.table_from_markdown(
        """
        a
        0.0
        """,
        schema=DfSchema,
    )

    # We check that it won't raise
    pw.io.postgres.write(
        table,
        postgres_settings={
            "host": "localhost",
            "port": 5423,
        },
        table_name="output_table",
    )


@needs_multiprocessing_fork
@pytest.mark.parametrize(
    "scenario",
    [
        [("write", "1"), ("write", "2"), ("remove", "1"), ("remove", "2")],
        [("write", "1"), ("write", "1"), ("remove", "1"), ("write", "1")],
        [("write", "1"), ("write", "2"), ("write", "3"), ("remove", "1")],
        [("write", "1"), ("write", "1"), ("write", "2"), ("remove", "1")],
        [("write", "1"), ("remove", "1"), ("write", "2"), ("remove", "2")],
    ],
)
def test_fs_metadata_only(tmp_path, scenario):
    inputs_path = tmp_path / "inputs"
    output_path = tmp_path / "output.jsonl"
    os.mkdir(inputs_path)

    known_input_paths = set()
    for _, file_name in scenario:
        file_path = inputs_path / file_name
        known_input_paths.add(str(file_path))

    def stream_inputs():
        existing_files = set()
        n_expected_actions = 0
        for action, file_name in scenario:
            file_path = inputs_path / file_name
            if action == "write":
                file_contents = n_expected_actions * "a"
                write_lines(file_path, file_contents)
                if file_name in existing_files:
                    # First remove the existing version
                    n_expected_actions += 1
                else:
                    existing_files.add(file_name)
                n_expected_actions += 1
            elif action == "remove":
                existing_files.remove(file_name)
                os.remove(file_path)
                n_expected_actions += 1
            else:
                raise ValueError(f"unknown scenario action: {action}")
            wait_result_with_checker(
                FileLinesNumberChecker(output_path, n_expected_actions), 10, target=None
            )

    table = pw.io.fs.read(inputs_path, format="only_metadata", with_metadata=True)
    pw.io.jsonlines.write(table, output_path)

    stream_thread = ExceptionAwareThread(target=stream_inputs, daemon=True)
    pathway_process = mp_fork.Process(target=run)
    try:
        # Fork the Pathway process before starting the writer thread so the
        # child is not forked mid-write (see test_streaming_from_deltalake).
        pathway_process.start()
        stream_thread.start()

        # Wait for the scenario to complete
        stream_thread.join()
    finally:
        # Finish Pathway process in any case
        pathway_process.terminate()
        pathway_process.join()

    with open(output_path, "r") as f:
        for row in f:
            data = json.loads(row)
            assert data.keys() == {"_metadata", "time", "diff"}
            assert data["_metadata"]["path"] in known_input_paths


def test_backpressure_management_respects_atomicity(tmp_path):
    inputs_path = tmp_path / "inputs"
    os.mkdir(inputs_path)
    input_path_1 = inputs_path / "input_1.txt"
    input_path_2 = inputs_path / "input_2.txt"
    output_path = tmp_path / "output.jsonl"
    persistent_storage_path = tmp_path / "pstorage"

    write_lines(input_path_1, ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"])
    write_lines(input_path_2, ["k", "l", "m", "n", "o", "p", "q", "r", "s", "t"])
    table = pw.io.fs.read(
        inputs_path,
        format="plaintext",
        mode="static",
        max_backlog_size=7,
        autocommit_duration_ms=10,
    )
    pw.io.jsonlines.write(table, output_path)
    persistence_config = pw.persistence.Config(
        pw.persistence.Backend.filesystem(persistent_storage_path),
    )
    run(persistence_config=persistence_config)

    # Each input file is an atomic unit: back-pressure (max_backlog_size=7) may
    # interrupt the read between files, but must never split a single file across
    # minibatches. Check that directly — all lines of a given file share one
    # timestamp — rather than counting distinct timestamps, which also depends on
    # how the parallel readers distribute the files across workers (files read by
    # different workers are delivered together in the single start-up minibatch).
    time_by_value = {}
    n_entries = 0
    with open(output_path, "r") as f:
        for row in f:
            data = json.loads(row)
            time_by_value[data["data"]] = data["time"]
            n_entries += 1
    assert n_entries == 20
    assert len({time_by_value[value] for value in "abcdefghij"}) == 1
    assert len({time_by_value[value] for value in "klmnopqrst"}) == 1


def test_backpressure_management_list_of_objects(tmp_path):
    inputs_path = tmp_path / "inputs"
    output_path = tmp_path / "output.txt"
    persistent_storage_path = tmp_path / "pstorage"
    os.mkdir(inputs_path)
    for index in range(100):
        input_path = inputs_path / f"{index}.txt"
        with open(input_path, "w") as f:
            f.write("a" * index)
    table = pw.io.fs.read(
        inputs_path,
        format="only_metadata",
        mode="static",
        autocommit_duration_ms=10,
        max_backlog_size=2,
    )
    pw.io.jsonlines.write(table, output_path)
    persistence_config = pw.persistence.Config(
        pw.persistence.Backend.filesystem(persistent_storage_path),
    )
    run(persistence_config=persistence_config)
    times = set()
    n_entries = 0
    with open(output_path, "r") as f:
        for row in f:
            data = json.loads(row)
            times.add(data["time"])
            n_entries += 1
    assert n_entries == 100
    # The filesystem reader splits the files across workers, so with W parallel
    # readers the same back-pressure (max_backlog_size=2) lands the 100 files in
    # ~W times fewer distinct commit times — still many more than one, which is
    # what back-pressure guarantees.
    n_workers = int(os.environ.get("PATHWAY_THREADS", "1"))
    assert len(times) >= 50 // n_workers


def test_backpressure_management_with_rewind(tmp_path):
    inputs_path = tmp_path / "inputs"
    os.mkdir(inputs_path)
    output_path = tmp_path / "output.jsonl"
    persistent_storage_path = tmp_path / "pstorage"

    def run_test(n_expected_entries: int, n_different_times: int):
        G.clear()
        table = pw.io.fs.read(
            inputs_path,
            format="plaintext",
            mode="static",
            max_backlog_size=7,
            autocommit_duration_ms=10,
        )
        pw.io.jsonlines.write(table, output_path)
        persistence_config = pw.persistence.Config(
            pw.persistence.Backend.filesystem(persistent_storage_path),
        )
        run(persistence_config=persistence_config)

        times = set()
        n_entries = 0
        with open(output_path, "r") as f:
            for row in f:
                data = json.loads(row)
                times.add(data["time"])
                n_entries += 1
        assert n_entries == n_expected_entries
        assert len(times) == n_different_times

    for n_iteration in range(1, 11):
        input_path = inputs_path / f"{n_iteration}.txt"
        input_contents = [
            "a" * n_iteration,
            "b" * n_iteration,
            "c" * n_iteration,
            "d" * n_iteration,
            "e" * n_iteration,
            "f" * n_iteration,
            "g" * n_iteration,
            "h" * n_iteration,
            "i" * n_iteration,
            "j" * n_iteration,
        ]
        write_lines(input_path, input_contents)
        run_test(10, 1)


@pytest.mark.parametrize("table_name", [None, "abc"])
def test_persistence_udf_caching_option(table_name, tmp_path):
    input_path = tmp_path / "input.csv"
    pstorage_path = tmp_path / "pstorage"

    input_contents = "a,b\n1,3\n2,4\n3,5"
    write_lines(input_path, input_contents)

    class InputSchema(pw.Schema):
        a: int
        b: int

    def run_once(expected_empty: bool):
        G.clear()
        persistence_backend = pw.persistence.Backend.filesystem(pstorage_path)
        persistence_config = pw.persistence.Config.simple_config(
            persistence_backend,
            persistence_mode=pw.PersistenceMode.UDF_CACHING,
        )
        table = pw.io.csv.read(
            input_path, schema=InputSchema, mode="static", name=table_name
        )

        expected_table_markdown = """
            a | b
        """
        if not expected_empty:
            expected_table_markdown += """
                1 | 3
                2 | 4
                3 | 5
            """
        assert_table_equality_wo_index(
            table,
            T(expected_table_markdown).update_types(a=int, b=int),
            persistence_config=persistence_config,
        )

    run_once(expected_empty=False)
    if table_name is None:
        # UDF Caching doesn't persist tables by default
        run_once(expected_empty=False)
    else:
        run_once(expected_empty=True)


def test_nats_incorrect_params():
    with pytest.raises(
        ValueError,
        match=re.escape(
            "Durable consumer name can only be used if JetStream is enabled"
        ),
    ):
        pw.io.nats.read(
            uri="nats://nats:4222",
            topic="NatsTopic.Hello",
            format="plaintext",
            durable_consumer_name="consumer",
        )


def test_forbidden_component():
    class InputSchema(pw.Schema):
        key: int = pw.column_definition(source_component="key")

    with pytest.raises(
        ValueError,
        match=re.escape(
            "The field 'key' in the schema of the source 'fs' has unsupported source component: 'key'"
        ),
    ):
        pw.io.jsonlines.read(
            "./a.txt",
            schema=InputSchema,
        )


def test_server_fail_on_duplicate_port(port: int) -> None:
    class InputSchema(pw.Schema):
        k: int
        v: int

    webserver = pw.io.http.PathwayWebserver(host="127.0.0.1", port=port)
    queries, response_writer = pw.io.http.rest_connector(
        webserver=webserver, schema=InputSchema, delete_completed_queries=False
    )
    response_writer(queries.select(query_id=queries.id, result=pw.this.v))

    with pytest.raises(RuntimeError, match="Added route will never be executed"):
        _, _ = pw.io.http.rest_connector(
            webserver=webserver, schema=InputSchema, delete_completed_queries=False
        )


def test_python_subject_deletions_enabled_defaults():
    class SimpleSubject(pw.io.python.ConnectorSubject):

        def run(self):
            self.next_json({"a": 10})
            self.next_json({"b": 50})

    assert not SimpleSubject()._deletions_enabled

    class SimpleSubjectExplicitRemovals(pw.io.python.ConnectorSubject):

        def run(self):
            self.next_json({"a": 10})
            self.next_json({"b": 50})
            self._remove(None, json.dumps({"a": 10}))

    assert SimpleSubjectExplicitRemovals()._deletions_enabled

    class SimpleSubjectImplicitRemovals(pw.io.python.ConnectorSubject):

        def run(self):
            self.a()

        def a(self):
            self._buffer.put((pw.io.python.PythonConnectorEventType.DELETE, None, None))

    assert SimpleSubjectImplicitRemovals()._deletions_enabled

    class SimpleSubjectLowLevelNoRemovals(pw.io.python.ConnectorSubject):

        def run(self):
            self._buffer.put((pw.io.python.PythonConnectorEventType.INSERT, None, None))
            self._buffer.put(
                (pw.io.python.PythonConnectorEventType.EXTERNAL_OFFSET, None, None)
            )

    assert not SimpleSubjectLowLevelNoRemovals()._deletions_enabled

    class SimpleSubjectWithCondition(pw.io.python.ConnectorSubject):

        def run(self):
            if random.choice([True, False]):
                self._insert(None, json.dumps({"a": 10}))
            else:
                self._remove(None, json.dumps({"a": 10}))

    assert SimpleSubjectWithCondition()._deletions_enabled

    class SimpleSubjectDeletionUnreachable(pw.io.python.ConnectorSubject):

        def run(self):
            self.next_json({"a": 10})

        def delete_something(self):
            self._remove(None, json.dumps({"a": 10}))

    assert not SimpleSubjectDeletionUnreachable()._deletions_enabled

    class SimpleSubjectWontParse(pw.io.python.ConnectorSubject):

        def run(self):
            self.__str__()

    assert not SimpleSubjectWontParse()._deletions_enabled

    assert not pw.io.python._are_deletions_reachable(str)


def test_python_subject_inspection_leaves_properties_unevaluated():
    # Building the computation graph inspects the subject's attributes to find out
    # whether the connector can produce deletions. A property may do arbitrary work -
    # the SharePoint connector opens an authenticated session in one of them - so the
    # inspection has to resolve attributes without evaluating them. Otherwise the
    # graph construction performs the property's side effects, outside of any error
    # handling the connector itself has.
    evaluations = 0

    class SubjectWithExpensiveProperty(pw.io.python.ConnectorSubject):
        @property
        def _session(self):
            nonlocal evaluations
            evaluations += 1
            raise RuntimeError("this property has side effects")

        def run(self):
            self.next_bytes(b"data")

    subject = SubjectWithExpensiveProperty()
    assert not subject._deletions_enabled
    assert evaluations == 0

    pw.io.python.read(subject, format="binary")
    assert evaluations == 0


def test_python_subject_with_properties_still_reports_deletions():
    # Resolving attributes statically must not blind the inspection to deletions
    # performed by the subject's regular methods.
    class SubjectWithPropertyAndRemovals(pw.io.python.ConnectorSubject):
        @property
        def _session(self):
            raise RuntimeError("this property has side effects")

        def run(self):
            self.next_bytes(b"data")
            self.drop_entry()

        def drop_entry(self):
            self._remove(None, b"data")

    assert SubjectWithPropertyAndRemovals()._deletions_enabled


def test_worker_count_scaling_error(tmp_path):
    table = pw.io.plaintext.read(tmp_path)
    pw.io.null.write(table)
    with pytest.raises(
        ValueError,
        match="Programs with worker scaling must only be executed via `pathway spawn`",
    ):
        pw.run(
            persistence_config=pw.persistence.Config(
                backend=pw.persistence.Backend.filesystem(tmp_path),
                worker_scaling_enabled=True,
            )
        )


def test_worker_count_scaling_factors():
    from pathway.cli import DOWNSCALING_FACTOR, UPSCALING_FACTOR

    assert UPSCALING_FACTOR > 1.0
    assert DOWNSCALING_FACTOR < 1.0


def test_postgres_ssl_cert_not_found(tmp_path):
    nonexistent_path = tmp_path / "ca.crt"
    table = pw.io.plaintext.read(tmp_path / "input.txt", mode="static")
    with pytest.raises(ValueError, match="sslrootcert points to a non-existent path"):
        pw.io.postgres.write(table, {"sslrootcert": str(nonexistent_path)}, "table")


def test_postgres_ssl_cert_not_a_file(tmp_path):
    directory_path = tmp_path / "ca.crt"
    os.mkdir(directory_path)
    table = pw.io.plaintext.read(tmp_path / "input.txt", mode="static")
    with pytest.raises(ValueError, match="sslrootcert doesn't point to a file"):
        pw.io.postgres.write(table, {"sslrootcert": str(directory_path)}, "table")


def test_subscribe_async_on_change():
    """Test that pw.io.subscribe works with an async OnChangeCallbackAsync."""

    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next(data="hello")
            self.next(data="world")

    table = pw.io.python.read(TestSubject(), format="raw")

    calls = []

    async def on_change_async(key, row, time, is_addition):
        # Simulate async work
        await asyncio.sleep(0)
        calls.append({"key": key, "row": row, "time": time, "is_addition": is_addition})

    end_called = []

    def on_end():
        end_called.append(True)

    pw.io.subscribe(table, on_change=on_change_async, on_end=on_end)
    run()

    assert len(calls) == 2
    rows = [c["row"] for c in calls]
    assert {"data": "hello"} in rows
    assert {"data": "world"} in rows
    assert all(c["is_addition"] for c in calls)
    assert len(end_called) == 1


def test_subscribe_async_on_change_with_deletions():
    """Test async callback receives is_addition=False for deletions."""

    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self._add(pw.internals.api.ref_scalar(1), b'{"data": "foo"}')
            self.commit()
            self._remove(pw.internals.api.ref_scalar(1), b'{"data": "foo"}')

    table = pw.io.python.read(TestSubject(), format="raw")

    calls = []

    async def on_change_async(key, row, time, is_addition):
        await asyncio.sleep(0)
        calls.append({"row": row, "is_addition": is_addition})

    pw.io.subscribe(table, on_change=on_change_async)
    run()

    additions = [c for c in calls if c["is_addition"]]
    deletions = [c for c in calls if not c["is_addition"]]
    assert len(additions) == 1
    assert len(deletions) == 1


def test_subscribe_async_on_change_time_end():
    """Test that on_time_end is called after async on_change."""

    class TestSubject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next(data="test")

    table = pw.io.python.read(TestSubject(), format="raw")

    time_end_times = []
    change_times = []

    async def on_change_async(key, row, time, is_addition):
        await asyncio.sleep(0)
        change_times.append(time)

    def on_time_end(time):
        time_end_times.append(time)

    pw.io.subscribe(table, on_change=on_change_async, on_time_end=on_time_end)
    run()

    assert len(change_times) == 1
    assert len(time_end_times) >= 1
    # The time_end time should match the change time
    assert change_times[0] in time_end_times


def test_subscribe_async_incompatible_with_sort_by():
    """Test that sort_by raises an error with async callbacks."""

    table = pw.Table.empty(value=int)

    async def on_change_async(key, row, time, is_addition):
        pass

    pw.io.subscribe(table, on_change=on_change_async, sort_by=[table.value])
    with pytest.raises(
        ValueError, match="Using sort_by with async observer is not supported"
    ):
        run()


@only_with_license_key
def test_postgres_append_only():
    postgres_settings = {
        "user": "user",
        "password": "password",
        "host": "localhost",
        "port": 5432,
    }

    class InputSchema(pw.Schema):
        pkey: int = pw.column_definition(primary_key=True)
        data: str

    table = pw.io.postgres.read(postgres_settings, "table", InputSchema, mode="static")
    assert table.is_append_only

    table = pw.io.postgres.read(
        postgres_settings,
        "table",
        InputSchema,
        mode="streaming",
        publication_name="pub",
    )
    assert not table.is_append_only


@only_with_license_key
def test_mongodb_read_rejects_user_defined_primary_key():
    class SchemaWithPrimaryKey(pw.Schema):
        name: str = pw.column_definition(primary_key=True)
        count: int

    with pytest.raises(
        ValueError,
        match="Defining a primary key in the schema is not supported for pw.io.mongodb.read",
    ):
        pw.io.mongodb.read(
            connection_string="mongodb://localhost:27017/",
            database="test",
            collection="test",
            schema=SchemaWithPrimaryKey,
        )


@pytest.mark.parametrize("start_from", ["beginning", "end"])
@only_with_license_key
def test_rabbitmq_read_rejects_timestamp_with_wrong_start_from(start_from):
    with pytest.raises(
        ValueError,
        match="start_from_timestamp_ms must not be set",
    ):
        pw.io.rabbitmq.read(
            uri="rabbitmq-stream://guest:guest@localhost:5552",
            stream_name="test",
            start_from=start_from,
            start_from_timestamp_ms=1000,
        )


@only_with_license_key
def test_rabbitmq_read_requires_timestamp_with_timestamp_start_from():
    with pytest.raises(
        ValueError,
        match="start_from_timestamp_ms is required",
    ):
        pw.io.rabbitmq.read(
            uri="rabbitmq-stream://guest:guest@localhost:5552",
            stream_name="test",
            start_from="timestamp",
        )


@pytest.mark.parametrize("timestamp_ms", [-1, -1000])
@only_with_license_key
def test_rabbitmq_read_rejects_negative_timestamp(timestamp_ms):
    # The engine reserves -1 in the timestamp field as the internal sentinel
    # for start_from="end". An explicit negative timestamp must be rejected:
    # otherwise a user-provided -1 would silently start reading from the end
    # of the stream instead of from the requested moment.
    with pytest.raises(
        ValueError,
        match="start_from_timestamp_ms must be a non-negative",
    ):
        pw.io.rabbitmq.read(
            uri="rabbitmq-stream://guest:guest@localhost:5552",
            stream_name="test",
            start_from="timestamp",
            start_from_timestamp_ms=timestamp_ms,
        )


@pytest.mark.parametrize("bad_max_batch_size", [0, -1, -100])
def test_output_rejects_nonpositive_max_batch_size(bad_max_batch_size):
    # ``max_batch_size`` is the buffer threshold at which the size-based
    # output writers flush a transaction. It is validated once, centrally,
    # in the ``DataStorage`` constructor that every output connector builds,
    # so the rule applies uniformly to all of them: ``0`` would never reach
    # the threshold (size-based batching would silently never happen) and a
    # negative value is meaningless, so both are rejected up front instead
    # of surfacing later as unbounded buffering or an opaque integer
    # conversion error.
    with pytest.raises(ValueError, match="max_batch_size must be a positive integer"):
        api.DataStorage(storage_type="postgres", max_batch_size=bad_max_batch_size)


DURATION_30S_FORMS = [
    30,
    30.0,
    datetime.timedelta(seconds=30),
    pw.Duration("30s"),
    pd.Timedelta("30s"),
]


@pytest.mark.parametrize("value", DURATION_30S_FORMS)
def test_as_duration_seconds_accepts_all_duration_forms(value):
    assert as_duration_seconds(value, "param") == 30.0


def test_as_duration_seconds_keeps_fractional_seconds():
    assert as_duration_seconds(datetime.timedelta(milliseconds=1500), "param") == 1.5
    assert as_duration_seconds(0.25, "param") == 0.25


@pytest.mark.parametrize("value", [0, 0.0, datetime.timedelta(0)])
def test_as_duration_seconds_accepts_zero_by_default(value):
    # A zero polling interval is legitimate: it means "poll as fast as
    # possible", at the price of a busy-wait loop.
    assert as_duration_seconds(value, "param") == 0.0


@pytest.mark.parametrize("value", [-1, -0.5, datetime.timedelta(seconds=-1)])
def test_as_duration_seconds_rejects_negative_values(value):
    with pytest.raises(ValueError, match="'param' must be non-negative"):
        as_duration_seconds(value, "param")


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_as_duration_seconds_rejects_non_finite_values(value):
    with pytest.raises(ValueError, match="'param' must be finite"):
        as_duration_seconds(value, "param")


@pytest.mark.parametrize("value", ["30", None, True, [30]])
def test_as_duration_seconds_rejects_wrong_types(value):
    with pytest.raises(TypeError, match="'param' must be a number of seconds"):
        as_duration_seconds(value, "param")


def test_as_duration_seconds_can_require_positive_values():
    # Timeout-like parameters opt out of the zero allowance.
    with pytest.raises(ValueError, match="'param' must be positive"):
        as_duration_seconds(0, "param", allow_zero=False)
    with pytest.raises(ValueError, match="'param' must be positive"):
        as_duration_seconds(datetime.timedelta(0), "param", allow_zero=False)
    assert as_duration_seconds(1, "param", allow_zero=False) == 1.0


@pytest.mark.parametrize("refresh_interval", DURATION_30S_FORMS)
def test_pyfilesystem_read_accepts_all_duration_forms(refresh_interval):
    # In particular, a plain int (refresh_interval=30) must be accepted: the
    # parameter used to be annotated as float only, so the runtime type check
    # rejected integer values.
    with open_fs("mem://") as source:
        table = pw.io.pyfilesystem.read(source, refresh_interval=refresh_interval)
        assert table is not None


def test_pyfilesystem_read_accepts_zero_refresh_interval():
    # Zero means "poll as fast as possible" (busy-wait) and must stay allowed.
    with open_fs("mem://") as source:
        table = pw.io.pyfilesystem.read(source, refresh_interval=0)
        assert table is not None


def test_pyfilesystem_read_rejects_invalid_refresh_interval():
    with open_fs("mem://") as source:
        with pytest.raises(ValueError, match="'refresh_interval' must be non-negative"):
            pw.io.pyfilesystem.read(source, refresh_interval=-1)
        with pytest.raises(TypeError):
            pw.io.pyfilesystem.read(source, refresh_interval="30")


@pytest.mark.parametrize("refresh_interval", DURATION_30S_FORMS)
def test_gdrive_read_accepts_all_duration_forms(refresh_interval):
    # The credentials file is only opened when the pipeline runs, so building
    # the table is enough to exercise the parameter validation.
    table = pw.io.gdrive.read(
        object_id="fake-object-id",
        service_user_credentials_file="credentials.json",
        refresh_interval=refresh_interval,
    )
    assert table is not None


def test_gdrive_read_rejects_invalid_refresh_interval():
    with pytest.raises(ValueError, match="'refresh_interval' must be non-negative"):
        pw.io.gdrive.read(
            object_id="fake-object-id",
            service_user_credentials_file="credentials.json",
            refresh_interval=datetime.timedelta(seconds=-1),
        )


@pytest.mark.parametrize(
    "passed_ms,expected_suggestion",
    [
        (
            60000,
            "Use refresh_interval=60 (or timedelta(seconds=60)) "
            "instead of refresh_interval_ms=60000.",
        ),
        (
            90000,
            "Use refresh_interval=90 (or timedelta(seconds=90)) "
            "instead of refresh_interval_ms=90000.",
        ),
        (
            500,
            "Use refresh_interval=0.5 (or timedelta(seconds=0.5)) "
            "instead of refresh_interval_ms=500.",
        ),
    ],
)
def test_airbyte_refresh_interval_ms_raises_migration_error(
    passed_ms, expected_suggestion
):
    with pytest.raises(
        TypeError,
        match=re.escape(
            "`refresh_interval_ms` was replaced by `refresh_interval`, which takes "
            "seconds or a timedelta. " + expected_suggestion
        ),
    ):
        pw.io.airbyte.read(
            "connection.yaml",
            streams=["users"],
            refresh_interval_ms=passed_ms,
        )


def test_airbyte_read_rejects_invalid_refresh_interval():
    with pytest.raises(ValueError, match="'refresh_interval' must be non-negative"):
        pw.io.airbyte.read("connection.yaml", streams=["users"], refresh_interval=-1)


def test_airbyte_subject_refresh_interval_matches_old_ms_default():
    class FakeSource:
        configured_catalog = {
            "streams": [{"stream": {"name": "users"}, "sync_mode": "incremental"}]
        }

    # refresh_interval=60 (seconds) must configure the same polling period as
    # the previous refresh_interval_ms=60000 default.
    subject = _PathwayAirbyteSubject(
        source=FakeSource(),
        mode="streaming",
        refresh_interval=as_duration_seconds(60, "refresh_interval"),
        streams=["users"],
    )
    assert subject.refresh_interval == 60.0


def test_deltalake_table_optimizer_accepts_all_duration_forms():
    table = pw.debug.table_from_markdown(
        """
        day_utc
        2025-01-01
        """
    )
    for compression_frequency in (
        86400,
        86400.0,
        datetime.timedelta(days=1),
        pw.Duration("1d"),
    ):
        optimizer = pw.io.deltalake.TableOptimizer(
            tracked_column=table.day_utc,
            time_format="%Y-%m-%d",
            quick_access_window=datetime.timedelta(days=7),
            compression_frequency=compression_frequency,
        )
        assert optimizer.compression_frequency == datetime.timedelta(days=1)


def test_deltalake_table_optimizer_rejects_invalid_durations():
    table = pw.debug.table_from_markdown(
        """
        day_utc
        2025-01-01
        """
    )
    with pytest.raises(
        ValueError, match="'compression_frequency' must be non-negative"
    ):
        pw.io.deltalake.TableOptimizer(
            tracked_column=table.day_utc,
            time_format="%Y-%m-%d",
            quick_access_window=datetime.timedelta(days=7),
            compression_frequency=-1,
        )
    with pytest.raises(ValueError, match="'retention_period' must be non-negative"):
        pw.io.deltalake.TableOptimizer(
            tracked_column=table.day_utc,
            time_format="%Y-%m-%d",
            quick_access_window=datetime.timedelta(days=7),
            compression_frequency=datetime.timedelta(days=1),
            retention_period=-1,
        )


def test_streaming_queue_reader_requires_commit_timer(tmp_path):
    # A message-queue reader never signals that its source is exhausted, so
    # without an auto-commit timer nothing would ever be committed and the
    # pipeline would run forever without emitting a row. It must fail at
    # construction instead of starting.
    settings = {"bootstrap.servers": "localhost:9092", "group.id": "group"}
    with pytest.raises(ValueError, match="autocommit_duration_ms=None"):
        pw.io.kafka.read(
            settings, topic="topic", format="raw", autocommit_duration_ms=None
        )
    # a file source finishes on its own, so it may run without the timer
    pw.io.fs.read(tmp_path, format="plaintext", autocommit_duration_ms=None)


def test_rest_connector_reports_port_already_in_use():
    from pathway.io.http._server import PathwayWebserver

    with socket.socket() as blocker:
        blocker.bind(("127.0.0.1", 0))
        blocker.listen()
        port = blocker.getsockname()[1]
        server = PathwayWebserver("127.0.0.1", port)
        with pytest.raises(OSError, match=f"127.0.0.1:{port}.*already in use"):
            server._run()


@only_with_license_key
def test_rows_released_at_end_of_stream_are_written_with_end_of_stream_time(tmp_path):
    # A windowby with a delay keeps rows in a buffer and releases the ones it
    # still holds when the input ends, at the engine's maximal timestamp. That
    # timestamp does not fit the signed `time` column of the output; the
    # writer must record it as i64::MAX rather than fail the pipeline.
    t = pw.debug.table_from_markdown(
        """
        k | t | v
        1 | 1 | 10
        1 | 2 | 20
        1 | 9 | 30
        """
    )
    res = t.windowby(
        t.t,
        window=pw.temporal.tumbling(duration=4),
        behavior=pw.temporal.common_behavior(delay=3, cutoff=100, keep_results=True),
        instance=t.k,
    ).reduce(k=pw.this._pw_instance, s=pw.reducers.sum(pw.this.v))
    output_path = tmp_path / "delta"
    pw.io.deltalake.write(res, output_path)
    pw.run(monitoring_level=pw.MonitoringLevel.NONE)

    from deltalake import DeltaTable

    times = set(DeltaTable(str(output_path)).to_pandas()["time"])
    assert 2**63 - 1 in times
