# Copyright © 2026 Pathway

"""
EXPERIMENTAL
This module provides functionality for monitoring, telemetry, and quality of service.

When enabled, telemetry data, including pipeline metadata and process metrics,
is gathered and dispatched to specified endpoints utilizing the OpenTelemetry protocol.
Logs are not included in the telemetry data sent to the telemetry server.

Additionally, the module permits the configuration of an extra OpenTelemetry Collector endpoint
or another endpoint compatible with the OTLP (via gRPC), supporting logs, metrics, and tracing.
Data forwarded to the monitoring server will include both logs and telemetry data.

By default, both telemetry and monitoring are turned OFF.

The engine exports the spans and logs made here, the same way as its own
metrics; this module only tracks the current span with the OpenTelemetry API.
"""

from __future__ import annotations

import atexit
import json
import logging
import re
import sys
import time
import traceback
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from pathway.internals import api
from pathway.internals.operator import Operator
from pathway.internals.parse_graph import ParseGraph
from pathway.internals.trace import trace_user_frame

propagator = TraceContextTextMapPropagator()


# shush strange warnings from openetelemetry itself to not spoil the logs
logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)


class _SpanAndLogExportErrorsFilter(logging.Filter):
    """Drops what the OpenTelemetry SDK of the engine reports about exporting
    the spans and logs of this module, which the Python SDK kept silent. Such a
    record about logs would itself be exported, and fail, again. What it
    reports about the metrics of the engine is kept."""

    _PATTERN = re.compile(
        r"\b(BatchSpanProcessor|BatchLogProcessor|TonicTracesClient|TonicLogsClient)\b"
    )

    def filter(self, record: logging.LogRecord) -> bool:
        return not self._PATTERN.search(record.getMessage())


# the targets of the internal logs of the Rust SDK
for _name in ("opentelemetry_sdk", "opentelemetry-otlp"):
    logging.getLogger(_name).addFilter(_SpanAndLogExportErrorsFilter())

# The process waits for the spans and logs of finished runs before it exits.
atexit.register(api.PythonTelemetry.wait_for_pending_exports)


class Tracer:
    """Starts the spans of a run. The started span becomes the current span of
    the OpenTelemetry context, so that spans and log records made inside it,
    also by other instrumentation, are tied to it."""

    def __init__(self, exporter: api.PythonTelemetry | None) -> None:
        self._exporter = exporter

    @contextmanager
    def start_as_current_span(
        self,
        name: str,
        *,
        context: Context | None = None,
        attributes: Mapping[str, Any] | None = None,
    ) -> Iterator[None]:
        span = None
        if self._exporter is not None:
            parent = trace.get_current_span(context).get_span_context()
            span = self._exporter.start_span(
                name,
                parent=(
                    (
                        parent.trace_id,
                        parent.span_id,
                        parent.trace_flags,
                        parent.is_remote,
                    )
                    if parent.is_valid
                    else None
                ),
                attributes=dict(attributes) if attributes else None,
            )
        if span is None:
            # spans are not exported
            with trace.use_span(trace.INVALID_SPAN):
                yield
            return

        current = trace.NonRecordingSpan(
            trace.SpanContext(
                trace_id=span.trace_id,
                span_id=span.span_id,
                is_remote=False,
                trace_flags=trace.TraceFlags(span.trace_flags),
            )
        )
        try:
            with trace.use_span(
                current, record_exception=False, set_status_on_exception=False
            ):
                yield
        # Like the OpenTelemetry SDK, record only errors, not exceptions such as
        # GeneratorExit that derive from BaseException directly.
        except Exception as exc:
            span.record_exception(
                _exception_type(exc),
                str(exc),
                "".join(traceback.format_exception(exc)),
                f"{type(exc).__name__}: {exc}",
            )
            raise
        finally:
            span.end()


class Telemetry:
    config: api.TelemetryConfig
    tracer: Tracer

    def __init__(self, telemetry_config: api.TelemetryConfig) -> None:
        self.config = telemetry_config
        self._exporter = (
            api.PythonTelemetry(telemetry_config, python_version=sys.version)
            if telemetry_config.tracing_servers or telemetry_config.logging_servers
            else None
        )
        self.tracer = Tracer(self._exporter)

    @classmethod
    @trace_user_frame
    def create(
        cls,
        *,
        run_id: str,
        graph: ParseGraph,
        license_key: str | None = None,
        monitoring_server: str | None = None,
        detailed_metrics_dir: str | None = None,
        metrics_reader_interval_secs: int | None = None,
    ) -> Telemetry:
        config = api.TelemetryConfig.create(
            run_id=run_id,
            license_key=license_key,
            monitoring_server=monitoring_server,
            detailed_metrics_dir=detailed_metrics_dir,
            metrics_reader_interval_secs=metrics_reader_interval_secs,
            graph=_serialize_graph(graph),
        )
        return cls(config)

    def __enter__(self) -> Telemetry:
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def close(self) -> None:
        """Exports the spans and logs that are still buffered, in the background."""
        if self._exporter is not None:
            self._exporter.close()

    def engine_telemetry_config(
        self,
        trace_parent: str | None,
    ) -> api.TelemetryConfig:
        if trace_parent is None:
            return self.config
        else:
            return self.config.with_trace_parent(trace_parent)

    @contextmanager
    def with_logging_handler(self):
        logging_handler = self._logging_handler()
        root_logger = logging.getLogger()
        try:
            root_logger.addHandler(logging_handler)
            yield
        finally:
            logging_handler.flush()
            root_logger.removeHandler(logging_handler)

    def _logging_handler(self) -> logging.Handler:
        if self._exporter is not None and len(self.config.logging_servers) > 0:
            return _LoggingHandler(self._exporter)
        else:
            return logging.NullHandler()


class _LoggingHandler(logging.Handler):
    """Sends the records of the `logging` module over OTLP, translated the way
    the `LoggingHandler` of the OpenTelemetry SDK for Python does."""

    def __init__(self, exporter: api.PythonTelemetry) -> None:
        super().__init__(level=logging.NOTSET)
        self._exporter = exporter

    def emit(self, record: logging.LogRecord) -> None:
        if self.formatter:
            body: Any = self.format(record)
        elif not record.args and not isinstance(record.msg, str):
            # A non-string message is sent as is, when OTLP can represent it.
            body = (
                record.msg
                if isinstance(
                    record.msg,
                    (type(None), bool, bytes, int, float, str, Sequence, Mapping),
                )
                else str(record.msg)
            )
        else:
            body = record.getMessage()

        span_context = trace.get_current_span().get_span_context()
        self._exporter.emit_log(
            scope=record.name,
            timestamp_ns=int(record.created * 1e9),
            observed_timestamp_ns=time.time_ns(),
            severity_number=_severity_number(record.levelno),
            severity_text=_SEVERITY_TEXTS.get(record.levelname, record.levelname),
            body=_clean_value(body),
            attributes=_log_attributes(record),
            trace_context=(
                (span_context.trace_id, span_context.span_id, span_context.trace_flags)
                if span_context.is_valid
                else None
            ),
        )


# The attributes of `logging.LogRecord` that are not sent as log attributes:
# those of every record, those a `Formatter` adds, and, like the OpenTelemetry
# SDK, `getMessage` and `taskName` (which Python 3.11 records lack) when they
# come from `extra`.
_RESERVED_ATTRS = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {
    "asctime",
    "message",
    "getMessage",
    "taskName",
}
# The OpenTelemetry limit on the number of attributes of a log record.
_MAX_LOG_ATTRIBUTES = 128
# The level names of `logging` that the OpenTelemetry log data model spells
# differently.
_SEVERITY_TEXTS = {"WARNING": "WARN", "CRITICAL": "FATAL"}


def _severity_number(levelno: int) -> int:
    """Maps a `logging` level to an OpenTelemetry severity number: DEBUG (10)
    to 5, INFO (20) to 9, WARNING (30) to 13, ERROR (40) to 17, CRITICAL (50) to
    21, the levels in between to the next three numbers."""
    if levelno < 10:
        return 0  # unspecified
    if levelno > 53:
        return 24
    return 1 + 4 * (levelno // 10) + min(levelno % 10, 3)


def _log_attributes(record: logging.LogRecord) -> dict[str, Any]:
    attributes: dict[str, Any] = {
        key: value for key, value in vars(record).items() if key not in _RESERVED_ATTRS
    }
    attributes["code.file.path"] = record.pathname
    attributes["code.function.name"] = record.funcName
    attributes["code.line.number"] = record.lineno
    if record.exc_info:
        exctype, value, tb = record.exc_info
        if exctype is not None:
            attributes["exception.type"] = exctype.__name__
        if value is not None and value.args:
            attributes["exception.message"] = str(value.args[0])
        if tb is not None:
            attributes["exception.stacktrace"] = "".join(
                traceback.format_exception(*record.exc_info)
            )
    # When there are too many, the oldest attributes are dropped.
    items = list(attributes.items())[-_MAX_LOG_ATTRIBUTES:]
    return {key: _clean_value(value) for key, value in items}


def _clean_value(value: Any) -> Any:
    """Turns a value into one that OTLP can represent: sequences become
    tuples, mappings dicts with string keys, other values their `str`."""
    if isinstance(value, (type(None), bool, int, float, bytes, str)):
        return value
    if isinstance(value, Sequence):
        return tuple(_clean_value(item) for item in value)
    if isinstance(value, Mapping):
        cleaned: dict[str, Any] = {}
        for key, item in value.items():
            if not key:
                continue
            if not isinstance(key, str):
                if not _has_str(key):
                    continue
                key = str(key)
            cleaned[key] = _clean_value(item)
        return cleaned
    return str(value) if _has_str(value) else None


def _has_str(value: Any) -> bool:
    cls: Any = type(value)
    return cls.__str__ is not object.__str__ or cls.__repr__ is not object.__repr__


def _exception_type(exc: BaseException) -> str:
    module = type(exc).__module__
    qualname = type(exc).__qualname__
    return f"{module}.{qualname}" if module and module != "builtins" else qualname


def get_current_context() -> tuple[Context, str | None]:
    carrier: dict[str, str | list[str]] = {}
    propagator.inject(carrier)
    context = propagator.extract(carrier)
    trace_parent = carrier.get("traceparent", None)
    assert trace_parent is None or isinstance(trace_parent, str)
    return context, trace_parent


XPACKS = {
    "pathway.xpacks.spatial",
    "pathway.xpacks.llm",
    "pathway.xpacks.connectors.sharepoint",
}


def get_imported_xpacks() -> list[str]:
    return sorted(XPACKS.intersection(sys.modules.keys()))


def _serialize_graph(graph: ParseGraph) -> str:
    stack: list[Operator] = list(graph.global_scope.output_nodes)
    visited: set[Operator] = set(stack)
    edges_set = set()

    while stack:
        node = stack.pop()
        for dependency in node.input_operators():
            if dependency in graph.global_scope._nodes:
                edges_set.add((dependency, node))
                if dependency not in visited:
                    visited.add(dependency)
                    stack.append(dependency)

    nodes = []
    edges = []
    groups: dict[str, Any] = {}

    for node in visited:
        if node.trace.user_frame is None:
            continue

        user_frame = {
            "user_frame_function": node.trace.user_frame.function,
            "user_frame_filename": node.trace.user_frame.filename,
            "user_frame_line": node.trace.user_frame.line,
            "user_frame_line_number": node.trace.user_frame.line_number,
        }

        parent = f"{node.trace.user_frame.filename}:{node.trace.user_frame.line_number}"
        grandparent = node.trace.user_frame.function

        if grandparent not in groups:
            groups[grandparent] = {
                "id": f"g_{len(groups)}",
                "level": 2,
                **user_frame,
            }

        if parent not in groups:
            groups[parent] = {
                "id": f"g_{len(groups)}",
                "level": 1,
                "parent": groups[grandparent]["id"],
                **user_frame,
            }

        nodes.append(
            {
                "id": str(node.id),
                "parent": groups[parent]["id"],
                "grand_parent": groups[grandparent]["id"],
                "operator_type": node.operator_type(),
                "level": 0,
                **user_frame,
            }
        )

    for source, target in edges_set:
        edges.append(
            {
                "source": str(source.id),
                "target": str(target.id),
            }
        )

    result = {
        "nodes": nodes,
        "edges": edges,
        "groups": list(groups.values()),
    }

    return json.dumps(result)
