// Copyright © 2026 Pathway

//! Spans and log records produced by the Python side of a run. The engine
//! exports them over OTLP the way it exports its own metrics, so Python needs
//! no OpenTelemetry SDK and no gRPC stack of its own.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, SystemTime};

use log::{debug, error};
use opentelemetry::logs::{AnyValue, LogRecord as _, Logger as _, LoggerProvider as _, Severity};
use opentelemetry::trace::{
    Span as _, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
    TraceState, Tracer as _, TracerProvider as _,
};
use opentelemetry::{Context, Key, KeyValue};
use opentelemetry_otlp::{Protocol, WithExportConfig, WithTonicConfig};
use opentelemetry_sdk::logs::{SdkLogger, SdkLoggerProvider};
use opentelemetry_sdk::trace::{SdkTracer, SdkTracerProvider, Span};
use opentelemetry_sdk::Resource;
use tokio::runtime::Runtime;

use super::{exporter_tls_config, OPENTELEMETRY_EXPORT_TIMEOUT};
use crate::engine::error::DynError;

const TRACER_NAME: &str = "pathway-tracer";
// The runtime only drives the gRPC channels of the exporters.
const RUNTIME_WORKER_THREADS: usize = 1;
// How long the runtime may take to wind down once the exporters are shut down.
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Exports that are finishing in the background after the end of a run. The
/// process waits for them before it exits, see [`wait_for_pending_exports`].
static PENDING_EXPORTS: Mutex<Vec<JoinHandle<()>>> = Mutex::new(Vec::new());

/// Severity texts come from the names of `logging` levels: a small set, kept
/// for the lifetime of the process, as the log record API needs them `'static`.
static SEVERITY_TEXTS: LazyLock<Mutex<HashSet<&'static str>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// The parent of a span, as given by the current context on the Python side.
#[derive(Clone, Copy, Debug)]
pub struct SpanParent {
    pub trace_id: u128,
    pub span_id: u64,
    pub trace_flags: u8,
    pub is_remote: bool,
}

/// The span context a log record is tied to.
#[derive(Clone, Copy, Debug)]
pub struct LogTraceContext {
    pub trace_id: u128,
    pub span_id: u64,
    pub trace_flags: u8,
}

/// A log record of the Python `logging` module, already translated to the
/// OpenTelemetry data model.
pub struct PythonLogRecord {
    pub scope: String,
    pub timestamp: SystemTime,
    pub observed_timestamp: SystemTime,
    pub severity_number: Option<Severity>,
    pub severity_text: String,
    pub body: Option<AnyValue>,
    pub attributes: Vec<(Key, AnyValue)>,
    pub trace_context: Option<LogTraceContext>,
}

pub struct PythonTelemetry {
    tracer_provider: Option<SdkTracerProvider>,
    tracer: Option<SdkTracer>,
    logger_provider: Option<SdkLoggerProvider>,
    loggers: Mutex<HashMap<String, SdkLogger>>,
    // Drives the gRPC channels of the exporters; kept until they are shut down.
    runtime: Option<Runtime>,
}

impl PythonTelemetry {
    pub fn new(
        tracing_servers: &[String],
        logging_servers: &[String],
        resource_attributes: Vec<KeyValue>,
    ) -> Result<Self, DynError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(RUNTIME_WORKER_THREADS)
            .thread_name("pathway:python_telemetry")
            .enable_time()
            .enable_io()
            .build()?;
        // The gRPC channels are created on the runtime.
        let _guard = runtime.enter();
        let resource = Resource::builder_empty()
            .with_attributes(resource_attributes)
            .build();

        let tracer_provider = if tracing_servers.is_empty() {
            None
        } else {
            let mut builder = SdkTracerProvider::builder().with_resource(resource.clone());
            for endpoint in tracing_servers {
                let exporter = opentelemetry_otlp::SpanExporter::builder()
                    .with_tonic()
                    .with_protocol(Protocol::Grpc)
                    .with_endpoint(endpoint)
                    .with_timeout(OPENTELEMETRY_EXPORT_TIMEOUT)
                    .with_tls_config(exporter_tls_config())
                    .build()?;
                builder = builder.with_batch_exporter(exporter);
            }
            Some(builder.build())
        };

        let logger_provider = if logging_servers.is_empty() {
            None
        } else {
            let mut builder = SdkLoggerProvider::builder().with_resource(resource);
            for endpoint in logging_servers {
                let exporter = opentelemetry_otlp::LogExporter::builder()
                    .with_tonic()
                    .with_protocol(Protocol::Grpc)
                    .with_endpoint(endpoint)
                    .with_timeout(OPENTELEMETRY_EXPORT_TIMEOUT)
                    .with_tls_config(exporter_tls_config())
                    .build()?;
                builder = builder.with_batch_exporter(exporter);
            }
            Some(builder.build())
        };

        let tracer = tracer_provider
            .as_ref()
            .map(|provider| provider.tracer(TRACER_NAME));

        Ok(Self {
            tracer_provider,
            tracer,
            logger_provider,
            loggers: Mutex::new(HashMap::new()),
            runtime: Some(runtime),
        })
    }

    /// Starts a span, a child of `parent` if given and a root span otherwise.
    /// Returns `None` when spans are not exported.
    pub fn start_span(
        &self,
        name: String,
        parent: Option<SpanParent>,
        attributes: Vec<KeyValue>,
    ) -> Option<Span> {
        let tracer = self.tracer.as_ref()?;
        let parent_context = match parent {
            Some(parent) => Context::new().with_remote_span_context(SpanContext::new(
                TraceId::from_bytes(parent.trace_id.to_be_bytes()),
                SpanId::from_bytes(parent.span_id.to_be_bytes()),
                TraceFlags::new(parent.trace_flags),
                parent.is_remote,
                TraceState::default(),
            )),
            None => Context::new(),
        };
        Some(
            tracer
                .span_builder(name)
                .with_kind(SpanKind::Internal)
                .with_attributes(attributes)
                .start_with_context(tracer, &parent_context),
        )
    }

    pub fn emit_log(&self, record: PythonLogRecord) {
        let Some(provider) = self.logger_provider.as_ref() else {
            return;
        };
        let logger = self
            .loggers
            .lock()
            .unwrap()
            .entry(record.scope.clone())
            .or_insert_with(|| provider.logger(record.scope))
            .clone();

        let mut log_record = logger.create_log_record();
        log_record.set_timestamp(record.timestamp);
        log_record.set_observed_timestamp(record.observed_timestamp);
        if let Some(severity_number) = record.severity_number {
            log_record.set_severity_number(severity_number);
        }
        log_record.set_severity_text(severity_text(record.severity_text));
        if let Some(body) = record.body {
            log_record.set_body(body);
        }
        log_record.add_attributes(record.attributes);
        if let Some(trace_context) = record.trace_context {
            log_record.set_trace_context(
                TraceId::from_bytes(trace_context.trace_id.to_be_bytes()),
                SpanId::from_bytes(trace_context.span_id.to_be_bytes()),
                Some(TraceFlags::new(trace_context.trace_flags)),
            );
        }
        logger.emit(log_record);
    }

    /// Exports what is still buffered and shuts the exporters down, in a
    /// background thread: the run that produced the data does not wait for
    /// the collector, the process does before it exits.
    pub fn close(&mut self) {
        let tracer_provider = self.tracer_provider.take();
        let logger_provider = self.logger_provider.take();
        let runtime = self.runtime.take();
        self.tracer = None;
        self.loggers.lock().unwrap().clear();
        if tracer_provider.is_none() && logger_provider.is_none() && runtime.is_none() {
            return;
        }
        let handle = Builder::new()
            .name("pathway:python_telemetry_shutdown".to_string())
            .spawn(move || {
                if let Some(provider) = tracer_provider {
                    // The exporters report their own failures.
                    if let Err(e) = provider.shutdown() {
                        debug!("Shutting down the span exporters failed: {e}");
                    }
                }
                if let Some(provider) = logger_provider {
                    if let Err(e) = provider.shutdown() {
                        debug!("Shutting down the log exporters failed: {e}");
                    }
                }
                if let Some(runtime) = runtime {
                    runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
                }
            })
            .expect("python telemetry shutdown thread creation failed");
        let mut pending = PENDING_EXPORTS.lock().unwrap();
        pending.retain(|handle| !handle.is_finished());
        pending.push(handle);
    }
}

impl Drop for PythonTelemetry {
    fn drop(&mut self) {
        self.close();
    }
}

/// Waits until the exports finishing in the background are done, and until
/// what they logged has been passed on.
pub fn wait_for_pending_exports() {
    let pending = std::mem::take(&mut *PENDING_EXPORTS.lock().unwrap());
    for handle in pending {
        if handle.join().is_err() {
            error!("Exporting the telemetry of a run failed");
        }
    }
    log::logger().flush();
}

/// Records an exception the way the OpenTelemetry SDK for Python does: as an
/// `exception` event, and as the error status of the span.
pub fn record_exception(
    span: &mut Span,
    exception_type: String,
    message: String,
    stacktrace: String,
    status_description: String,
) {
    span.add_event(
        "exception",
        vec![
            KeyValue::new("exception.type", exception_type),
            KeyValue::new("exception.message", message),
            KeyValue::new("exception.stacktrace", stacktrace),
            KeyValue::new("exception.escaped", "False"),
        ],
    );
    span.set_status(Status::error(status_description));
}

pub fn severity(number: i32) -> Option<Severity> {
    let severity = match number {
        1 => Severity::Trace,
        2 => Severity::Trace2,
        3 => Severity::Trace3,
        4 => Severity::Trace4,
        5 => Severity::Debug,
        6 => Severity::Debug2,
        7 => Severity::Debug3,
        8 => Severity::Debug4,
        9 => Severity::Info,
        10 => Severity::Info2,
        11 => Severity::Info3,
        12 => Severity::Info4,
        13 => Severity::Warn,
        14 => Severity::Warn2,
        15 => Severity::Warn3,
        16 => Severity::Warn4,
        17 => Severity::Error,
        18 => Severity::Error2,
        19 => Severity::Error3,
        20 => Severity::Error4,
        21 => Severity::Fatal,
        22 => Severity::Fatal2,
        23 => Severity::Fatal3,
        24 => Severity::Fatal4,
        _ => return None,
    };
    Some(severity)
}

fn severity_text(text: String) -> &'static str {
    let mut texts = SEVERITY_TEXTS.lock().unwrap();
    if let Some(text) = texts.get(text.as_str()) {
        text
    } else {
        let text: &'static str = Box::leak(text.into_boxed_str());
        texts.insert(text);
        text
    }
}
