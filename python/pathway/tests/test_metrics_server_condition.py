# Copyright © 2026 Pathway

import os

import pytest

import pathway as pw
from pathway.internals import api, graph_runner
from pathway.internals.config import local_pathway_config
from pathway.internals.graph_runner import telemetry
from pathway.internals.parse_graph import G
from pathway.tests.utils import T, only_standard_build


@only_standard_build
@pytest.mark.skipif(
    not os.environ.get("PATHWAY_LICENSE_KEY"), reason="license required"
)
def test_metrics_endpoint_alone_enables_intermediate_probes(monkeypatch):
    calls = []
    original = api.Scope.probe_table

    def record(scope, table, operator_id):
        calls.append(operator_id)
        return original(scope, table, operator_id)

    monkeypatch.setattr(api.Scope, "probe_table", record)

    def init_without_export(self, telemetry_config):
        # Keep the configuration, which decides about the probes, but export
        # no spans or logs.
        self.config = telemetry_config
        self._exporter = None
        self.tracer = telemetry.Tracer(None)

    monkeypatch.setattr(telemetry.Telemetry, "__init__", init_without_export)
    monkeypatch.setattr(
        telemetry.Telemetry,
        "engine_telemetry_config",
        lambda self, trace_parent: api.TelemetryConfig.create(
            run_id="test", license_key=None
        ),
    )
    with local_pathway_config() as config:
        config.license_key = os.environ["PATHWAY_LICENSE_KEY"]
        config.monitoring_server = "https://localhost:1"
        config.detailed_metrics_dir = None
        try:
            actual_config = api.TelemetryConfig.create(
                run_id="test",
                license_key=config.license_key,
                monitoring_server=config.monitoring_server,
            )
        except api.EngineError:
            pytest.skip("license does not enable monitoring")
        assert actual_config.metrics_servers
        source = T("value\n1\n2")
        result = source.select(value=source.value + 1)
        rows = graph_runner.GraphRunner(
            G, monitoring_level=pw.MonitoringLevel.NONE
        ).run_tables(result)[0]
    assert sorted(row.values[0] for row in rows if row.diff > 0) == [2, 3]
    assert calls
