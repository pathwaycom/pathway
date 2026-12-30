# Copyright © 2026 Pathway

import asyncio
import os
import re
import sqlite3
import threading
import urllib.error
import urllib.request

import pytest

import pathway as pw
from pathway.internals import api, graph_runner, monitoring
from pathway.internals.config import local_pathway_config
from pathway.internals.graph_runner.operator_handler import (
    ContextualizedIntermediateOperatorHandler,
)
from pathway.internals.parse_graph import G
from pathway.tests.utils import T, make_port_fixture, only_standard_build

port = make_port_fixture(block_size=16, range_start=40000, range_end=50000)


@only_standard_build
@pytest.mark.parametrize(
    ("level", "interactive", "expected"),
    [
        (pw.MonitoringLevel.NONE, False, False),
        (pw.MonitoringLevel.IN_OUT, False, False),
        (pw.MonitoringLevel.AUTO_ALL, False, False),
        (pw.MonitoringLevel.AUTO_ALL, True, True),
        (pw.MonitoringLevel.ALL, False, True),
    ],
)
def test_intermediate_probes_follow_monitoring_consumers(
    monkeypatch, level, interactive, expected
):
    calls = []
    original_probe_table = api.Scope.probe_table

    def record_probe(scope, table, operator_id):
        calls.append(operator_id)
        return original_probe_table(scope, table, operator_id)

    monkeypatch.setattr(api.Scope, "probe_table", record_probe)
    monkeypatch.setattr(
        monitoring, "_disable_monitoring_when_auto", lambda: not interactive
    )
    with local_pathway_config() as config:
        config.license_key = None
        config.monitoring_server = None
        config.detailed_metrics_dir = None
        source = T("value\n1\n2")
        result = source.select(value=source.value + 1)
        rows = graph_runner.GraphRunner(G, monitoring_level=level).run_tables(result)[0]
    assert sorted(row.values[0] for row in rows if row.diff > 0) == [2, 3]
    assert bool(calls) is expected


@only_standard_build
def test_all_monitoring_on_nonreporting_process_skips_probes(monkeypatch):
    calls = []
    original_probe = api.Scope.probe_table

    def record_probe(scope, table, operator_id):
        calls.append(operator_id)
        return original_probe(scope, table, operator_id)

    monkeypatch.setattr(api.Scope, "probe_table", record_probe)
    with local_pathway_config() as config:
        config.license_key = None
        config.monitoring_server = None
        config.detailed_metrics_dir = None
        # Python monitoring only renders a dashboard for process 0. The
        # native graph can still run as process 0 for this focused test.
        config.process_id = "1"
        source = T("value\n1")
        result = source.select(value=source.value + 1)
        rows = graph_runner.GraphRunner(
            G, monitoring_level=pw.MonitoringLevel.ALL
        ).run_tables(result)[0]
    assert [row.values[0] for row in rows if row.diff > 0] == [2]
    assert not calls


@only_standard_build
def test_all_monitoring_receives_operator_row_counts(monkeypatch):
    got_metrics = threading.Event()
    counts = []
    original_update = monitoring.StatsMonitor.update_monitoring

    def record_update(monitor, data, now):
        if any(stats.total_rows > 0 for stats in data.row_counts.values()):
            counts.append(data.row_counts)
            got_metrics.set()
        original_update(monitor, data, now)

    async def await_metrics(value: int) -> int:
        if not await asyncio.to_thread(got_metrics.wait, 30):
            raise TimeoutError("operator metrics were not reported")
        return value

    monkeypatch.setattr(monitoring.StatsMonitor, "update_monitoring", record_update)
    with local_pathway_config() as config:
        config.license_key = None
        config.monitoring_server = None
        config.detailed_metrics_dir = None
        source = T("value\n" + "\n".join(map(str, range(32))))
        mapped = source.select(value=source.value + 1)
        result = mapped.select(value=pw.apply_async(await_metrics, mapped.value))
        rows = graph_runner.GraphRunner(
            G, monitoring_level=pw.MonitoringLevel.ALL
        ).run_tables(result)[0]
    assert sorted(row.values[0] for row in rows if row.diff > 0) == list(range(1, 33))
    assert counts


@only_standard_build
@pytest.mark.parametrize(
    "level, expected",
    [(pw.MonitoringLevel.NONE, False), (pw.MonitoringLevel.ALL, True)],
)
def test_intermediate_probes_follow_monitoring_in_iteration(
    monkeypatch, level, expected
):
    local = threading.local()
    calls = []
    original_run = ContextualizedIntermediateOperatorHandler._run
    original_probe = api.Scope.probe_table

    def record_run(handler, *args):
        previous = getattr(local, "inside_iterate", False)
        local.inside_iterate = handler.scope_context.inside_iterate
        try:
            return original_run(handler, *args)
        finally:
            local.inside_iterate = previous

    def record_probe(scope, table, operator_id):
        calls.append(getattr(local, "inside_iterate", False))
        return original_probe(scope, table, operator_id)

    monkeypatch.setattr(ContextualizedIntermediateOperatorHandler, "_run", record_run)
    monkeypatch.setattr(api.Scope, "probe_table", record_probe)
    with local_pathway_config() as config:
        config.license_key = None
        config.monitoring_server = None
        config.detailed_metrics_dir = None
        source = T("value\n1\n2")

        def step(iterated):
            return iterated.select(value=iterated.value + 1)

        result = pw.iterate(step, iteration_limit=3, iterated=source)
        rows = graph_runner.GraphRunner(G, monitoring_level=level).run_tables(result)[0]
    assert sorted(row.values[0] for row in rows if row.diff > 0) == [4, 5]
    assert any(calls) is expected


@only_standard_build
def test_http_monitoring_exports_operator_row_counts(monkeypatch, port):
    monkeypatch.setenv("PATHWAY_MONITORING_HTTP_PORT", str(port))

    def read_metrics():
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}/metrics", timeout=1
            ) as r:
                return r.read().decode()
        except (urllib.error.URLError, TimeoutError):
            return ""

    async def await_operator_metrics(value: int) -> int:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 30
        while loop.time() < deadline:
            metrics = await asyncio.to_thread(read_metrics)
            if re.search(r"\b\d+_rows_positive\s+[1-9]", metrics):
                return value
            await asyncio.sleep(0.05)
        raise TimeoutError("operator metrics were not exposed over HTTP")

    with local_pathway_config() as config:
        config.license_key = None
        config.monitoring_server = None
        config.detailed_metrics_dir = None
        source = T("value\n1\n2")
        mapped = source.select(value=source.value + 1)
        result = mapped.select(
            value=pw.apply_async(await_operator_metrics, mapped.value)
        )
        rows = graph_runner.GraphRunner(
            G, monitoring_level=pw.MonitoringLevel.NONE, with_http_server=True
        ).run_tables(result)[0]
    assert sorted(row.values[0] for row in rows if row.diff > 0) == [2, 3]


@pytest.mark.skipif(
    not os.environ.get("PATHWAY_LICENSE_KEY"), reason="license required"
)
def test_detailed_metrics_keep_intermediate_probes(monkeypatch, tmp_path):
    try:
        api.TelemetryConfig.create(
            license_key=os.environ["PATHWAY_LICENSE_KEY"],
            detailed_metrics_dir=str(tmp_path),
        )
    except api.EngineError:
        pytest.skip("license does not enable monitoring")
    calls = []
    original_probe_table = api.Scope.probe_table

    def record_probe(scope, table, operator_id):
        calls.append(operator_id)
        return original_probe_table(scope, table, operator_id)

    monkeypatch.setattr(api.Scope, "probe_table", record_probe)
    with local_pathway_config() as config:
        config.license_key = os.environ["PATHWAY_LICENSE_KEY"]
        config.monitoring_server = None
        config.detailed_metrics_dir = str(tmp_path)
        source = T("value\n1\n2")
        result = source.select(value=source.value + 1)
        rows = graph_runner.GraphRunner(
            G, monitoring_level=pw.MonitoringLevel.NONE
        ).run_tables(result)[0]
    assert sorted(row.values[0] for row in rows if row.diff > 0) == [2, 3]
    assert calls
    assert list(tmp_path.glob("metrics_*.db"))


@pytest.mark.skipif(
    not os.environ.get("PATHWAY_LICENSE_KEY"), reason="license required"
)
def test_detailed_metrics_export_operator_counts(tmp_path):
    key = os.environ["PATHWAY_LICENSE_KEY"]
    try:
        api.TelemetryConfig.create(
            license_key=key,
            detailed_metrics_dir=str(tmp_path),
            metrics_reader_interval_secs=1,
        )
    except api.EngineError:
        pytest.skip("license does not enable rapid monitoring")

    async def await_operator_metrics(value: int) -> int:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 30
        while loop.time() < deadline:
            for path in tmp_path.glob("metrics_*.db"):
                try:
                    with sqlite3.connect(path, timeout=1) as db:
                        count = db.execute(
                            "SELECT COUNT(*) FROM Metrics "
                            "WHERE name = 'operator.insertions' AND value > 0"
                        ).fetchone()[0]
                except sqlite3.OperationalError:
                    continue
                if count:
                    return value
            await asyncio.sleep(0.05)
        raise TimeoutError("operator metrics were not exported")

    with local_pathway_config() as config:
        config.license_key = key
        config.monitoring_server = None
        config.detailed_metrics_dir = str(tmp_path)
        config.metrics_reader_interval_secs = 1
        source = T("value\n1\n2")
        mapped = source.select(value=source.value + 1)
        result = mapped.select(
            value=pw.apply_async(await_operator_metrics, mapped.value)
        )
        rows = graph_runner.GraphRunner(
            G, monitoring_level=pw.MonitoringLevel.NONE
        ).run_tables(result)[0]
    assert sorted(row.values[0] for row in rows if row.diff > 0) == [2, 3]
