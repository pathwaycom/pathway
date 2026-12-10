// Copyright © 2026 Pathway

//! Python bindings for the export of the spans and logs of the Python side of
//! a run, see `crate::engine::telemetry::python`.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use opentelemetry::logs::AnyValue;
use opentelemetry::trace::Span as _;
use opentelemetry::{Array, Key, KeyValue, StringValue, Value};
use opentelemetry_sdk::trace::Span;
use pyo3::exceptions::{PyRuntimeError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

use super::TelemetryConfig;
use crate::engine::telemetry::python::{
    record_exception, severity, wait_for_pending_exports, LogTraceContext, PythonLogRecord,
    PythonTelemetry as EnginePythonTelemetry, SpanParent,
};

/// Exports the spans and the log records of the Python side of a run.
#[pyclass(module = "pathway.engine", frozen, name = "PythonTelemetry")]
pub struct PyPythonTelemetry {
    inner: Mutex<Option<EnginePythonTelemetry>>,
}

#[pymethods]
impl PyPythonTelemetry {
    #[new]
    #[pyo3(signature = (config, *, python_version))]
    fn new(config: &TelemetryConfig, python_version: String) -> PyResult<Self> {
        let resource_attributes = vec![
            KeyValue::new(
                "service.name",
                config.service_name.clone().unwrap_or_default(),
            ),
            KeyValue::new(
                "service.version",
                config.service_version.clone().unwrap_or_default(),
            ),
            KeyValue::new(
                "service.namespace",
                config.service_namespace.clone().unwrap_or_default(),
            ),
            KeyValue::new(
                "service.instance.id",
                config.service_instance_id.clone().unwrap_or_default(),
            ),
            KeyValue::new("run.id", config.run_id.clone()),
            KeyValue::new("python.version", python_version),
            KeyValue::new(
                "license.key",
                config.license_key.clone().unwrap_or_default(),
            ),
        ];
        let telemetry = EnginePythonTelemetry::new(
            &config.tracing_servers,
            &config.logging_servers,
            resource_attributes,
        )
        .map_err(|e| PyRuntimeError::new_err(format!("cannot set up telemetry: {e}")))?;
        Ok(Self {
            inner: Mutex::new(Some(telemetry)),
        })
    }

    /// Starts a span; `parent` is `(trace_id, span_id, trace_flags, is_remote)`.
    /// Returns `None` when spans are not exported.
    #[pyo3(signature = (name, *, parent = None, attributes = None))]
    fn start_span(
        &self,
        name: String,
        parent: Option<(u128, u64, u8, bool)>,
        attributes: Option<&Bound<PyDict>>,
    ) -> PyResult<Option<PyPythonSpan>> {
        let attributes = match attributes {
            Some(attributes) => attributes
                .iter()
                .map(|(key, value)| {
                    Ok(KeyValue::new(key.extract::<String>()?, span_value(&value)?))
                })
                .collect::<PyResult<Vec<_>>>()?,
            None => Vec::new(),
        };
        let parent = parent.map(|(trace_id, span_id, trace_flags, is_remote)| SpanParent {
            trace_id,
            span_id,
            trace_flags,
            is_remote,
        });
        let inner = self.inner.lock().unwrap();
        let Some(span) = inner
            .as_ref()
            .and_then(|telemetry| telemetry.start_span(name, parent, attributes))
        else {
            return Ok(None);
        };
        let span_context = span.span_context().clone();
        Ok(Some(PyPythonSpan {
            trace_id: u128::from_be_bytes(span_context.trace_id().to_bytes()),
            span_id: u64::from_be_bytes(span_context.span_id().to_bytes()),
            trace_flags: span_context.trace_flags().to_u8(),
            span: Mutex::new(Some(span)),
        }))
    }

    /// Emits a log record. `trace_context` is `(trace_id, span_id, trace_flags)`
    /// of the span current where the record was made, if any.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        *,
        scope,
        timestamp_ns,
        observed_timestamp_ns,
        severity_number,
        severity_text,
        body,
        attributes,
        trace_context = None,
    ))]
    fn emit_log(
        &self,
        scope: String,
        timestamp_ns: u64,
        observed_timestamp_ns: u64,
        severity_number: i32,
        severity_text: String,
        body: &Bound<PyAny>,
        attributes: &Bound<PyDict>,
        trace_context: Option<(u128, u64, u8)>,
    ) -> PyResult<()> {
        let mut log_attributes = Vec::with_capacity(attributes.len());
        for (key, value) in attributes.iter() {
            if let Some(value) = any_value(&value)? {
                log_attributes.push((Key::new(key.extract::<String>()?), value));
            }
        }
        let record = PythonLogRecord {
            scope,
            timestamp: time_from_nanos(timestamp_ns),
            observed_timestamp: time_from_nanos(observed_timestamp_ns),
            severity_number: severity(severity_number),
            severity_text,
            body: any_value(body)?,
            attributes: log_attributes,
            trace_context: trace_context.map(|(trace_id, span_id, trace_flags)| LogTraceContext {
                trace_id,
                span_id,
                trace_flags,
            }),
        };
        if let Some(telemetry) = self.inner.lock().unwrap().as_ref() {
            telemetry.emit_log(record);
        }
        Ok(())
    }

    /// Exports what is buffered in the background and stops the exporters.
    fn close(&self) {
        if let Some(mut telemetry) = self.inner.lock().unwrap().take() {
            telemetry.close();
        }
    }

    /// Waits until the exports that `close` left in the background are done.
    #[staticmethod]
    fn wait_for_pending_exports(py: Python) {
        // The logger that passes the records of the exporters on to Python
        // attaches to the interpreter on its own while this waits.
        py.detach(wait_for_pending_exports);
    }
}

#[pyclass(module = "pathway.engine", frozen, name = "PythonSpan")]
pub struct PyPythonSpan {
    #[pyo3(get)]
    trace_id: u128,
    #[pyo3(get)]
    span_id: u64,
    #[pyo3(get)]
    trace_flags: u8,
    span: Mutex<Option<Span>>,
}

#[pymethods]
impl PyPythonSpan {
    /// Records an exception that escaped the span and marks the span as failed.
    fn record_exception(
        &self,
        exception_type: String,
        message: String,
        stacktrace: String,
        status_description: String,
    ) {
        if let Some(span) = self.span.lock().unwrap().as_mut() {
            record_exception(
                span,
                exception_type,
                message,
                stacktrace,
                status_description,
            );
        }
    }

    fn end(&self) {
        if let Some(mut span) = self.span.lock().unwrap().take() {
            span.end();
        }
    }
}

fn time_from_nanos(nanos: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_nanos(nanos)
}

/// Converts an attribute of a span. The Python side passes only values of the
/// types listed here.
fn span_value(value: &Bound<PyAny>) -> PyResult<Value> {
    if let Ok(value) = value.cast::<PyBool>() {
        return Ok(Value::Bool(value.is_true()));
    }
    if value.is_instance_of::<PyInt>() {
        return Ok(Value::I64(value.extract()?));
    }
    if value.is_instance_of::<PyFloat>() {
        return Ok(Value::F64(value.extract()?));
    }
    if value.is_instance_of::<PyString>() {
        return Ok(Value::String(value.extract::<String>()?.into()));
    }
    if value.is_instance_of::<PyList>() || value.is_instance_of::<PyTuple>() {
        let items: Vec<String> = value.extract()?;
        return Ok(Value::Array(Array::String(
            items.into_iter().map(StringValue::from).collect(),
        )));
    }
    Err(PyTypeError::new_err(format!(
        "unsupported span attribute value: {value}"
    )))
}

/// Converts a value of a log record, already cleaned on the Python side to
/// `None`, `bool`, `int`, `float`, `str`, `bytes`, tuples and dicts of those.
/// `None`, and integers that do not fit in 64 bits, have no OTLP value here
/// and are left out.
fn any_value(value: &Bound<PyAny>) -> PyResult<Option<AnyValue>> {
    if value.is_none() {
        return Ok(None);
    }
    if let Ok(value) = value.cast::<PyBool>() {
        return Ok(Some(AnyValue::Boolean(value.is_true())));
    }
    if value.is_instance_of::<PyInt>() {
        return Ok(value.extract::<i64>().ok().map(AnyValue::Int));
    }
    if value.is_instance_of::<PyFloat>() {
        return Ok(Some(AnyValue::Double(value.extract()?)));
    }
    if value.is_instance_of::<PyString>() {
        return Ok(Some(AnyValue::String(value.extract::<String>()?.into())));
    }
    if let Ok(value) = value.cast::<PyBytes>() {
        return Ok(Some(AnyValue::Bytes(Box::new(value.as_bytes().to_vec()))));
    }
    if let Ok(dict) = value.cast::<PyDict>() {
        let mut map = HashMap::with_capacity(dict.len());
        for (key, value) in dict.iter() {
            if let Some(value) = any_value(&value)? {
                map.insert(Key::new(key.extract::<String>()?), value);
            }
        }
        return Ok(Some(AnyValue::Map(Box::new(map))));
    }
    if value.is_instance_of::<PyList>() || value.is_instance_of::<PyTuple>() {
        let mut items = Vec::new();
        for item in value.try_iter()? {
            if let Some(item) = any_value(&item?)? {
                items.push(item);
            }
        }
        return Ok(Some(AnyValue::ListAny(Box::new(items))));
    }
    Err(PyTypeError::new_err(format!(
        "unsupported log record value: {value}"
    )))
}
