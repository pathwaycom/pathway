import pytest

import pathway as pw
from pathway.internals import api, graph_runner
from pathway.internals.config import local_pathway_config
from pathway.internals.parse_graph import G
from pathway.tests.utils import T, only_standard_build


@only_standard_build
@pytest.mark.parametrize("level", [pw.MonitoringLevel.NONE, pw.MonitoringLevel.ALL])
@pytest.mark.parametrize("limit", [1, 2])
def test_iterate_probe_scope(monkeypatch, level, limit):
    calls = []
    original = api.Scope.probe_table

    def record(scope, table, operator_id):
        calls.append((scope.parent is not None, operator_id))
        return original(scope, table, operator_id)

    monkeypatch.setattr(api.Scope, "probe_table", record)
    with local_pathway_config() as config:
        config.license_key = None
        config.monitoring_server = None
        config.detailed_metrics_dir = None
        source = T("value\n0")

        def step(t):
            return t.select(value=t.value + 1)

        result = pw.iterate(step, iteration_limit=limit, t=source)
        rows = graph_runner.GraphRunner(G, monitoring_level=level).run_tables(result)[0]
    assert [r.values[0] for r in rows if r.diff > 0] == [limit]
    if level == pw.MonitoringLevel.NONE:
        assert calls == []
    else:
        assert calls
        assert any(inner for inner, _ in calls) == (limit > 1)
