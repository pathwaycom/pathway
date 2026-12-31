# Copyright © 2026 Pathway

# Contract of the spans and logs that the Python side of a run sends over OTLP:
# a `graph_runner.run` span, one `graph_runner.build` span per worker and the
# records of the `logging` module. The collector below receives them the way
# a monitoring server does.
#
# Tools that analyze this telemetry read it in the OTLP/JSON form an
# OpenTelemetry Collector writes to files and object storage. The spans and
# records keep the form they had when the OpenTelemetry Python SDK exported
# them: `otlp_python_telemetry.json` records that form, and
# `test_telemetry_keeps_recorded_form` compares every run with it.

from __future__ import annotations

import json
import logging
import os
import pathlib
import re
import subprocess
import sys
import sysconfig
import textwrap
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import grpc
import pytest
from google.protobuf.json_format import MessageToDict
from opentelemetry import trace
from opentelemetry.proto.collector.logs.v1 import (
    logs_service_pb2 as logs_pb,
    logs_service_pb2_grpc as logs_grpc,
)
from opentelemetry.proto.collector.metrics.v1 import (
    metrics_service_pb2 as metrics_pb,
    metrics_service_pb2_grpc as metrics_grpc,
)
from opentelemetry.proto.collector.trace.v1 import (
    trace_service_pb2 as trace_pb,
    trace_service_pb2_grpc as trace_grpc,
)
from opentelemetry.proto.common.v1.common_pb2 import AnyValue
from opentelemetry.proto.trace.v1.trace_pb2 import Span, Status

import pathway as pw
from pathway.internals import api
from pathway.internals.config import local_pathway_config

from .test_otlp import tls_credentials

pytestmark = pytest.mark.requires_license

LOGGER_NAME = "pathway_test.telemetry"
RESOURCE_KEYS = {
    "service.name",
    "service.version",
    "service.namespace",
    "service.instance.id",
    "run.id",
    "python.version",
    "license.key",
}
# Spans and logs are exported in batches; the collector waits for them.
DELIVERY_TIMEOUT_S = 30


class Collector(
    trace_grpc.TraceServiceServicer,
    logs_grpc.LogsServiceServicer,
    metrics_grpc.MetricsServiceServicer,
):
    def __init__(self):
        self.lock = threading.Lock()
        self.spans: list = []
        self.logs: list = []
        # the requests in their OTLP/JSON form
        self.requests: list[dict] = []
        self.endpoint = ""

    def Export(self, request, context):
        # The three services share the method name; dispatch on the request.
        with self.lock:
            if not isinstance(request, metrics_pb.ExportMetricsServiceRequest):
                self.requests.append(MessageToDict(request))
            if isinstance(request, trace_pb.ExportTraceServiceRequest):
                for resource_spans in request.resource_spans:
                    for scope_spans in resource_spans.scope_spans:
                        for span in scope_spans.spans:
                            self.spans.append(
                                (resource_spans.resource, scope_spans.scope, span)
                            )
                return trace_pb.ExportTraceServiceResponse()
            if isinstance(request, logs_pb.ExportLogsServiceRequest):
                for resource_logs in request.resource_logs:
                    for scope_logs in resource_logs.scope_logs:
                        for record in scope_logs.log_records:
                            self.logs.append(
                                (resource_logs.resource, scope_logs.scope, record)
                            )
                return logs_pb.ExportLogsServiceResponse()
        return metrics_pb.ExportMetricsServiceResponse()

    def wait_for(self, predicate, what):
        deadline = time.monotonic() + DELIVERY_TIMEOUT_S
        while time.monotonic() < deadline:
            with self.lock:
                if predicate(self):
                    return
            time.sleep(0.1)
        with self.lock:
            names = [span.name for _, _, span in self.spans]
            bodies = [value_of(record.body) for _, _, record in self.logs]
        raise AssertionError(f"{what} not delivered; spans={names}, logs={bodies}")

    def wait_until_quiet(self, quiet_s=2):
        deadline = time.monotonic() + DELIVERY_TIMEOUT_S
        last = -1
        while time.monotonic() < deadline:
            with self.lock:
                count = len(self.requests)
            if count == last:
                return
            last = count
            time.sleep(quiet_s)
        raise AssertionError("the exports did not stop")

    def run_spans(self):
        return [entry for entry in self.spans if entry[2].name == "graph_runner.run"]


@pytest.fixture
def collector(tcp_port, request, tmp_path, monkeypatch):
    tls = getattr(request, "param", False)
    collector = Collector()
    server = grpc.server(ThreadPoolExecutor(max_workers=4))
    trace_grpc.add_TraceServiceServicer_to_server(collector, server)
    logs_grpc.add_LogsServiceServicer_to_server(collector, server)
    metrics_grpc.add_MetricsServiceServicer_to_server(collector, server)
    address = f"localhost:{tcp_port}"
    if tls:
        assert server.add_secure_port(address, tls_credentials(tmp_path, monkeypatch))
    else:
        assert server.add_insecure_port(address)
    server.start()
    collector.endpoint = f"{'https' if tls else 'http'}://{address}"
    try:
        yield collector
    finally:
        server.stop(0).wait()


def value_of(any_value: AnyValue):
    kind = any_value.WhichOneof("value")
    if kind is None:
        return None
    if kind == "array_value":
        return [value_of(v) for v in any_value.array_value.values]
    if kind == "kvlist_value":
        return {kv.key: value_of(kv.value) for kv in any_value.kvlist_value.values}
    return getattr(any_value, kind)


def attributes_of(item) -> dict:
    return {kv.key: value_of(kv.value) for kv in item.attributes}


def run_monitored(collector, build, *, threads=1):
    with local_pathway_config() as config:
        config.license_key = os.environ.get("PATHWAY_LICENSE_KEY")
        config.monitoring_server = collector.endpoint
        config.metrics_reader_interval_secs = None
        os.environ["PATHWAY_THREADS"] = str(threads)
        try:
            build()
            pw.run(monitoring_level=pw.MonitoringLevel.NONE)
        finally:
            del os.environ["PATHWAY_THREADS"]


class Schema(pw.Schema):
    value: int


def logging_pipeline():
    logger = logging.getLogger(LOGGER_NAME)

    class Source(pw.io.python.ConnectorSubject):
        def run(self):
            logger.warning(
                "source says %s", "hello", extra={"custom_int": 7, "custom_str": "x"}
            )
            self.next(value=42)

    @pw.udf
    def check(value: int) -> int:
        try:
            raise ValueError("boom")
        except ValueError:
            logger.error("udf failed", exc_info=True)
        return value

    table = pw.io.python.read(Source(), schema=Schema)
    pw.io.null.write(table.select(value=check(pw.this.value)))


@pytest.mark.parametrize(
    "collector", [False, True], indirect=True, ids=["plain", "tls"]
)
def test_python_spans_and_logs(collector):
    run_monitored(collector, logging_pipeline, threads=2)

    collector.wait_for(
        lambda c: len(c.run_spans()) == 1
        and sum(span.name == "graph_runner.build" for _, _, span in c.spans) == 2
        and len(c.logs) >= 2,
        "spans and logs of the run",
    )

    [(resource, scope, run)] = collector.run_spans()
    builds = [
        entry for entry in collector.spans if entry[2].name == "graph_runner.build"
    ]
    assert {span.name for _, _, span in collector.spans} == {
        "graph_runner.run",
        "graph_runner.build",
    }

    # resource and scope
    for span_resource, span_scope, span in collector.spans:
        resource_attributes = attributes_of(span_resource)
        assert set(resource_attributes) == RESOURCE_KEYS, span.name
        assert span_scope.name == "pathway-tracer"
    resource_attributes = attributes_of(resource)
    assert resource_attributes["service.name"] == "pathway"
    assert resource_attributes["python.version"] == sys.version
    assert resource_attributes["run.id"]
    assert resource_attributes["service.instance.id"]

    # the run span is a root span and the build spans are its children
    assert run.parent_span_id == b""
    assert len(run.trace_id) == 16 and len(run.span_id) == 8
    assert run.kind == Span.SPAN_KIND_INTERNAL
    assert run.status.code == Status.STATUS_CODE_UNSET
    assert attributes_of(run) == {}
    worker_ids = set()
    for _, _, build in builds:
        assert build.trace_id == run.trace_id
        assert build.parent_span_id == run.span_id
        assert build.kind == Span.SPAN_KIND_INTERNAL
        assert build.status.code == Status.STATUS_CODE_UNSET
        assert run.start_time_unix_nano <= build.start_time_unix_nano
        assert build.end_time_unix_nano <= run.end_time_unix_nano
        attributes = attributes_of(build)
        assert set(attributes) == {
            "worker_id",
            "worker_count",
            "graph_statistics",
            "xpacks_used",
        }
        worker_ids.add(attributes["worker_id"])
        assert attributes["worker_count"] == 2
        assert isinstance(json.loads(attributes["graph_statistics"]), dict)
        assert attributes["xpacks_used"] == []
    assert worker_ids == {0, 1}

    # logs
    records = {value_of(record.body): (r, s, record) for r, s, record in collector.logs}
    log_resource, log_scope, warning = records["source says hello"]
    assert set(attributes_of(log_resource)) == RESOURCE_KEYS
    assert attributes_of(log_resource)["run.id"] == resource_attributes["run.id"]
    assert log_scope.name == LOGGER_NAME
    assert warning.severity_number == 13
    assert warning.severity_text == "WARN"
    assert warning.time_unix_nano > 0
    assert warning.observed_time_unix_nano >= warning.time_unix_nano
    attributes = attributes_of(warning)
    assert attributes["custom_int"] == 7
    assert attributes["custom_str"] == "x"
    assert attributes["code.file.path"] == __file__
    assert attributes["code.function.name"] == "run"
    assert isinstance(attributes["code.line.number"], int)
    assert not any(key.startswith("exception.") for key in attributes)

    _, error_scope, error = records["udf failed"]
    assert error_scope.name == LOGGER_NAME
    assert error.severity_number == 17
    assert error.severity_text == "ERROR"
    attributes = attributes_of(error)
    assert attributes["code.function.name"] == "check"
    assert attributes["exception.type"] == "ValueError"
    assert attributes["exception.message"] == "boom"
    assert "ValueError: boom" in attributes["exception.stacktrace"]

    # A record is tied to the span that is current in its thread: the source
    # runs in a thread of its own, without one.
    assert warning.trace_id == b"" and warning.span_id == b""
    if error.span_id:
        assert error.trace_id == run.trace_id
        assert error.span_id in {run.span_id} | {b.span_id for _, _, b in builds}


def test_python_span_is_child_of_current_span(collector):
    trace_id = 0x0123456789ABCDEF0123456789ABCDEF
    span_id = 0x0123456789ABCDEF
    parent = trace.NonRecordingSpan(
        trace.SpanContext(
            trace_id=trace_id,
            span_id=span_id,
            is_remote=True,
            trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
        )
    )

    def build():
        table = pw.debug.table_from_markdown(
            """
            value
            1
            """
        )
        pw.io.null.write(table)

    with trace.use_span(parent):
        run_monitored(collector, build)

    collector.wait_for(lambda c: len(c.run_spans()) == 1, "the run span")
    [(_, _, run)] = collector.run_spans()
    assert run.trace_id == trace_id.to_bytes(16, "big")
    assert run.parent_span_id == span_id.to_bytes(8, "big")
    collector.wait_for(
        lambda c: any(span.name == "graph_runner.build" for _, _, span in c.spans),
        "the build span",
    )
    for _, _, span in collector.spans:
        assert span.trace_id == run.trace_id


def test_python_span_records_exception(collector):
    def build():
        @pw.udf
        def fail(value: int) -> int:
            raise ValueError("boom in udf")

        table = pw.debug.table_from_markdown(
            """
            value
            1
            """
        )
        pw.io.null.write(table.select(value=fail(pw.this.value)))

    with pytest.raises(Exception) as raised:
        run_monitored(collector, build)

    collector.wait_for(lambda c: len(c.run_spans()) == 1, "the run span")
    [(_, _, run)] = collector.run_spans()
    exc = raised.value
    module = type(exc).__module__
    qualname = type(exc).__qualname__
    exception_type = (
        f"{module}.{qualname}" if module and module != "builtins" else qualname
    )
    assert run.status.code == Status.STATUS_CODE_ERROR
    assert run.status.message == f"{type(exc).__name__}: {exc}"
    [event] = run.events
    assert event.name == "exception"
    attributes = attributes_of(event)
    assert attributes["exception.type"] == exception_type
    assert attributes["exception.message"] == str(exc)
    assert attributes["exception.escaped"] == "False"
    assert type(exc).__name__ in attributes["exception.stacktrace"]


@pytest.mark.skipif(
    not sysconfig.get_config_var("Py_GIL_DISABLED"),
    reason="needs a free-threaded build of Python",
)
def test_telemetry_keeps_gil_disabled(collector):
    # The run happens in a subprocess: this process loads grpc for the
    # collector, which enables the GIL here.
    program = textwrap.dedent(
        """
        import logging, sys
        import pathway as pw

        table = pw.debug.table_from_markdown('''
        value
        1
        ''')
        pw.io.null.write(table)
        logging.getLogger("pathway_test.telemetry").warning("from free-threaded run")
        pw.run(monitoring_level=pw.MonitoringLevel.NONE)
        assert not sys._is_gil_enabled(), "the GIL got enabled"
        """
    )
    env = dict(
        os.environ,
        PATHWAY_MONITORING_SERVER=collector.endpoint,
        PYTHONWARNINGS="error::RuntimeWarning",
    )
    subprocess.run([sys.executable, "-c", program], env=env, check=True)
    collector.wait_for(lambda c: len(c.run_spans()) == 1, "the run span")


def test_export_errors_of_spans_and_logs_are_not_logged(tcp_port, caplog):
    # Nothing listens on the port. The errors of the exports are not shown,
    # nor are they sent as log records to the server that is down.
    endpoint = f"http://localhost:{tcp_port}"

    def build():
        logging.getLogger(LOGGER_NAME).warning("to a server that is down")
        pw.io.null.write(static_table())

    collector = Collector()
    collector.endpoint = endpoint
    with caplog.at_level(logging.DEBUG):
        run_monitored(collector, build)
        api.PythonTelemetry.wait_for_pending_exports()

    # what remains is about the metrics of the engine, as before
    reported = [
        record.getMessage()
        for record in caplog.records
        if record.name.startswith("opentelemetry")
        and (
            record.levelno >= logging.WARNING
            or re.search(r"\bExport", record.getMessage())
        )
        and "Metric" not in record.getMessage()
    ]
    assert reported == []


RECORDED_FORM = pathlib.Path(__file__).with_name("otlp_python_telemetry.json")
# Set to record the form of the current implementation, for an intended change.
RECORD_FORM_ENV = "PATHWAY_RECORD_TELEMETRY_FORM"
# The low byte of span flags holds the W3C trace flags. The OpenTelemetry
# Python SDK left it out and the Rust one sets it, as OTLP asks; the recorded
# form keeps only the bits that say whether the parent is remote.
SPAN_FLAGS_RECORDED = 0x300


def static_table():
    return pw.debug.table_from_markdown(
        """
        value
        1
        """
    )


def scenario_logs():
    # one worker: the UDF runs in the thread of the run span
    return logging_pipeline, 1, None


def scenario_workers():
    return (lambda: pw.io.null.write(static_table())), 2, None


def scenario_error():
    def build():
        @pw.udf
        def fail(value: int) -> int:
            raise ValueError("boom in udf")

        pw.io.null.write(static_table().select(value=fail(pw.this.value)))

    return build, 1, None


def scenario_remote_parent():
    parent = trace.NonRecordingSpan(
        trace.SpanContext(
            trace_id=0x0123456789ABCDEF0123456789ABCDEF,
            span_id=0x0123456789ABCDEF,
            is_remote=True,
            trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
        )
    )
    return (lambda: pw.io.null.write(static_table())), 1, parent


SCENARIOS = {
    "logs": scenario_logs,
    "workers": scenario_workers,
    "error": scenario_error,
    "remote_parent": scenario_remote_parent,
}


def license_shortcut(key: str | None) -> str:
    # what the engine reports for a license key (`License::shortcut`)
    if key is None or not re.fullmatch(r"([^-\s]+-){4}[^-\s]+(-[^-\s]+)*", key):
        return ""
    return "-".join(key.split("-")[:2])


class FormNormalizer:
    """Replaces the values that change from run to run by placeholders, once
    they are checked, and labels trace and span ids in the order they appear."""

    def __init__(self, license_key: str):
        self.ids: dict[str, str] = {}
        self.per_run: dict[str, str] = {}
        self.license_key = license_key

    def id(self, value: str | None, prefix: str) -> str | None:
        if not value:
            return None
        if value not in self.ids:
            count = sum(label.startswith(prefix) for label in self.ids.values())
            self.ids[value] = f"<{prefix}{count}>"
        return self.ids[value]

    def resource(self, resource: dict) -> dict:
        attributes = {}
        for attribute in resource.get("attributes", []):
            key, value = attribute["key"], attribute.get("value", {})
            text = value.get("stringValue")
            if key == "run.id":
                # the same in every span and record of the run
                assert text, key
                assert self.per_run.setdefault(key, text) == text, key
                value = {"stringValue": f"<{key}>"}
            elif key == "python.version":
                assert text == sys.version
                value = {"stringValue": "<sys.version>"}
            elif key == "service.version":
                # a checkout that is not a built package has no version
                if pw.__version__ != "UNKNOWN":
                    assert text == pw.__version__
                assert text and re.fullmatch(r"\d+\.\d+\.\d+\S*", text), text
                value = {"stringValue": "<pathway.__version__>"}
            elif key == "license.key":
                assert text == self.license_key
                value = {"stringValue": "<license key>"}
            attributes[key] = value
        return dict(resource, attributes=attributes)

    @staticmethod
    def time(item: dict, *keys: str) -> None:
        for key in keys:
            if key in item:
                assert int(item[key]) > 0, key
                item[key] = "<time>"

    def attributes(self, item: dict) -> None:
        result = {}
        for attribute in item.get("attributes", []):
            key, value = attribute["key"], attribute.get("value")
            # An attribute without a value is the same as no attribute to
            # OTLP: the Python SDK sent `code.function.name` without a value
            # for the records of the engine, the Rust SDK cannot.
            if not value:
                continue
            if key == "code.line.number":
                assert int(value["intValue"]) > 0
                value = "<line>"
            elif key == "code.file.path" and value["stringValue"] == __file__:
                value = "<this file>"
            elif key == "exception.stacktrace":
                text = value["stringValue"]
                assert text.startswith("Traceback (most recent call last):\n"), text
                value = "<traceback>"
            result[key] = value
        if "attributes" in item:
            item["attributes"] = result

    def span(self, span: dict) -> dict:
        span = dict(span)
        assert int(span["startTimeUnixNano"]) <= int(span["endTimeUnixNano"])
        self.time(span, "startTimeUnixNano", "endTimeUnixNano")
        span["traceId"] = self.id(span.get("traceId"), "trace")
        span["spanId"] = self.id(span.get("spanId"), "span")
        span["parentSpanId"] = self.id(span.get("parentSpanId"), "span")
        if "flags" in span:
            span["flags"] = span["flags"] & SPAN_FLAGS_RECORDED
        self.attributes(span)
        for event in span.get("events", []):
            self.time(event, "timeUnixNano")
            self.attributes(event)
        return span

    def record(self, record: dict) -> dict:
        record = dict(record)
        self.time(record, "timeUnixNano", "observedTimeUnixNano")
        record["traceId"] = self.id(record.get("traceId"), "trace")
        record["spanId"] = self.id(record.get("spanId"), "span")
        self.attributes(record)
        return record


def recorded_form(requests: list[dict], license_key: str) -> dict:
    """The spans and log records of a run in OTLP/JSON, with the values that
    change from run to run replaced. The records of the engine depend on the
    timing of the run: only their distinct forms are kept, without bodies."""
    spans: list[tuple[dict, dict]] = []
    records: list[tuple[dict, dict]] = []
    for request in requests:
        for kind, scopes_key, items_key in (
            ("resourceSpans", "scopeSpans", "spans"),
            ("resourceLogs", "scopeLogs", "logRecords"),
        ):
            for resource_entry in request.get(kind, []):
                for scope_entry in resource_entry.get(scopes_key, []):
                    for item in scope_entry.get(items_key, []):
                        context = {
                            "resource": resource_entry.get("resource", {}),
                            "resourceSchemaUrl": resource_entry.get("schemaUrl"),
                            "scope": scope_entry.get("scope", {}),
                            "scopeSchemaUrl": scope_entry.get("schemaUrl"),
                        }
                        (spans if items_key == "spans" else records).append(
                            (context, item)
                        )

    def worker_id(span: dict) -> int:
        for attribute in span.get("attributes", []):
            if attribute["key"] == "worker_id":
                return int(attribute["value"]["intValue"])
        return -1

    normalizer = FormNormalizer(license_key)
    form: dict = {"spans": [], "logs": [], "engine_log_forms": []}
    for context, span in sorted(spans, key=lambda e: (e[1]["name"], worker_id(e[1]))):
        form["spans"].append(
            dict(
                context,
                resource=normalizer.resource(context["resource"]),
                span=normalizer.span(span),
            )
        )
    engine_forms = set()
    for context, record in sorted(
        records, key=lambda e: json.dumps(e[1].get("body"), sort_keys=True)
    ):
        entry = dict(
            context,
            resource=normalizer.resource(context["resource"]),
            record=normalizer.record(record),
        )
        if context["scope"].get("name", "").startswith("pathway_engine"):
            # The thread that logs, and so the span, depends on the timing too.
            record = entry.pop("record")
            entry["record"] = {
                "attributes": sorted(record.get("attributes", {})),
                "body": sorted(record.get("body", {})),
                "severityNumber": record.get("severityNumber"),
                "severityText": record.get("severityText"),
            }
            entry["scope"] = {"name": "pathway_engine.*"}
            engine_forms.add(json.dumps(entry, sort_keys=True))
        else:
            form["logs"].append(entry)
    form["engine_log_forms"] = [json.loads(entry) for entry in sorted(engine_forms)]
    return json.loads(json.dumps(form, sort_keys=True))


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_telemetry_keeps_recorded_form(collector, scenario, monkeypatch, caplog):
    # otherwise both are random, or depend on the machine
    monkeypatch.setenv("PATHWAY_SERVICE_INSTANCE_ID", "telemetry-form-test")
    monkeypatch.setenv("PATHWAY_SERVICE_NAMESPACE", "telemetry-form-test")
    # The records of the engine reach the exporter at the level of the root
    # logger. `pw.run` sets INFO only when no handler is configured yet, which
    # depends on the environment.
    caplog.set_level(logging.INFO)
    build, threads, parent = SCENARIOS[scenario]()
    try:
        if parent is None:
            run_monitored(collector, build, threads=threads)
        else:
            with trace.use_span(parent):
                run_monitored(collector, build, threads=threads)
    except Exception:
        if scenario != "error":
            raise

    collector.wait_for(
        lambda c: len(c.run_spans()) == 1
        and sum(span.name == "graph_runner.build" for _, _, span in c.spans) == threads,
        "the spans of the run",
    )
    collector.wait_until_quiet()
    with collector.lock:
        form = recorded_form(
            collector.requests, license_shortcut(os.environ.get("PATHWAY_LICENSE_KEY"))
        )

    if os.environ.get(RECORD_FORM_ENV):
        recorded = (
            json.loads(RECORDED_FORM.read_text()) if RECORDED_FORM.exists() else {}
        )
        recorded[scenario] = form
        RECORDED_FORM.write_text(json.dumps(recorded, indent=1, sort_keys=True) + "\n")
        return
    assert form == json.loads(RECORDED_FORM.read_text())[scenario]
