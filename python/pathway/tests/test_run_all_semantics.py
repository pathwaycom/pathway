# Copyright © 2026 Pathway

import pytest

import pathway as pw
from pathway.internals.parse_graph import G
from pathway.tests.utils import T


@pytest.fixture(autouse=True)
def clear_graph():
    G.clear()
    yield
    G.clear()


@pytest.mark.parametrize("deterministic", [False, True])
def test_unused_udf_is_executed_by_run_all(deterministic):
    calls = []

    @pw.udf(deterministic=deterministic)
    def observe(value: int) -> int:
        calls.append(value)
        return value + 1

    source = T("value\n1\n2")
    source.select(result=observe(source.value))
    pw.run_all(monitoring_level=pw.MonitoringLevel.NONE)
    assert sorted(calls) == [1, 2]


def test_unused_error_is_not_pruned_by_run_all():
    source = T("value\n1\n2")
    source.select(result=source.value // (source.value - 1))
    with pytest.raises(ZeroDivisionError):
        pw.run_all(monitoring_level=pw.MonitoringLevel.NONE)
