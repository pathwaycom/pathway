use itertools::Itertools;
use log::{error, info, warn};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::io::Write as _;
use std::mem::take;
use std::ptr::NonNull;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use native_tls::Error as NativeTlsError;
use native_tls::{Certificate, TlsConnector};
use ndarray::ArrayD;
use ordered_float::OrderedFloat;
use pg_walstream::{
    format_lsn, parse_lsn, CancellationToken, ChangeEvent, ColumnValue, EventType,
    LogicalReplicationStream, PgReplicationConnection, ReplicationSlotOptions,
    ReplicationStreamConfig, RetryConfig, RowData, SharedLsnFeedback, SlotType, StreamingMode,
};
use postgres::binary_copy::BinaryCopyInWriter;
use postgres::types::Type as PgType;
use postgres::types::{IsNull, ToSql};
use postgres::Client as PsqlClient;
use postgres::CopyInWriter;
use postgres::NoTls;
use postgres_native_tls::MakeTlsConnector;
use tokio::runtime::Runtime as TokioRuntime;
use uuid::Uuid;

use crate::async_runtime::create_async_tokio_runtime;
use crate::connectors::data_format::FormatterContext;
use crate::connectors::data_storage::{
    format_error_chain, CommitPossibility, ConversionError, DeferredAckWorker, SqlQueryTemplate,
    StopSignal, TableContext, TableWriterInitMode, ValuesMap,
};
use crate::connectors::exploration::ExploredField;
use crate::connectors::metadata::PostgresMetadata;
use crate::connectors::{
    DataEventType, Offset, OffsetKey, OffsetValue, ReadError, ReadResult, Reader, ReaderContext,
    StorageType, WriteError, Writer,
};
use crate::engine::error::{limit_length, STANDARD_OBJECT_LENGTH_LIMIT};
use crate::engine::value::parse_pathway_pointer;
use crate::engine::{DateTimeNaive, DateTimeUtc, Duration as EngineDuration, Type, Value};
use crate::persistence::frontier::OffsetAntichain;
use crate::python_api::ValueField;
use crate::retry::execute_with_retries_if;

/// `PostGIS` `geometry` / `geography` are extension types without a static
/// `Type` constant, so they are matched by name. The `Kind::Simple` guard
/// keeps user-defined ENUM / composite types that happen to carry the same
/// name on their own code paths.
fn is_postgis_type(ty: &PgType) -> bool {
    matches!(ty.kind(), postgres::types::Kind::Simple)
        && matches!(ty.name(), "geometry" | "geography")
}

#[derive(Debug, thiserror::Error)]
pub enum SslError {
    #[error(transparent)]
    Tls(#[from] NativeTlsError),

    #[error("ssl certificate is not provided")]
    CertificateNotProvided,

    #[error("ssl mode is not expected in the raw connection string, it is deduced downstream")]
    UnexpectedSslMode,
}

/// Top-level `PostgreSQL` error type. Every postgres-specific failure
/// — raw driver errors, TLS handshake failures, WAL replication
/// errors, query/preflight validation errors — lives here so that
/// `ReadError` and `WriteError` only need to carry a single
/// `Postgres(#[from] PostgresError)` variant.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresError {
    #[error(transparent)]
    Postgres(#[from] postgres::Error),

    #[error(transparent)]
    Ssl(#[from] SslError),

    #[error(transparent)]
    Replication(#[from] ReplicationError),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(
        "{}; the failing query was: {}",
        format_error_chain(.error),
        limit_length(.query.clone(), STANDARD_OBJECT_LENGTH_LIMIT)
    )]
    PsqlQueryFailed {
        query: String,
        error: postgres::Error,
    },

    #[error(
        "destination table \"{schema}\".\"{table}\" has generated column(s) {columns:?} \
         (GENERATED ALWAYS AS ... / AS IDENTITY) that pw.Schema also names; \
         drop them from the schema — the reader will still return their computed \
         values on SELECT, or use init_mode=\"replace\"/\"create_if_not_exists\" to \
         have Pathway recreate the table without generated columns"
    )]
    GeneratedColumnInSchema {
        schema: String,
        table: String,
        columns: Vec<String>,
    },

    #[error(
        "primary_key columns {primary_key:?} do not correspond to any UNIQUE or \
         PRIMARY KEY constraint on \"{schema}\".\"{table}\". Add one in PostgreSQL \
         (ALTER TABLE ... ADD PRIMARY KEY (...) or ALTER TABLE ... ADD UNIQUE (...)) \
         or set init_mode=\"replace\" / \"create_if_not_exists\" to have Pathway \
         recreate the table with a matching PRIMARY KEY"
    )]
    NoMatchingUniqueConstraint {
        schema: String,
        table: String,
        primary_key: Vec<String>,
    },

    #[error(
        "destination table \"{schema}\".\"{table}\" has NOT NULL column(s) \
         {columns:?} without a DEFAULT value that pw.Schema does not name; \
         add them to the Pathway schema, give them a DEFAULT in PostgreSQL, \
         or use init_mode=\"replace\" / \"create_if_not_exists\" to have \
         Pathway recreate the table"
    )]
    ExtraNotNullColumns {
        schema: String,
        table: String,
        columns: Vec<String>,
    },

    #[error(
        "pw.Schema references column(s) {columns:?} that do not exist in \
         destination table \"{schema}\".\"{table}\"; check the spelling, \
         or use init_mode=\"replace\" / \"create_if_not_exists\" to have \
         Pathway recreate the table with these columns"
    )]
    WriterMissingDestinationColumns {
        schema: String,
        table: String,
        columns: Vec<String>,
    },

    #[error(
        "destination \"{schema}\".\"{table}\" is a {kind}, not a regular \
         table; choose a different table_name, drop the {kind} in \
         PostgreSQL first, or refine your pipeline to read from it instead"
    )]
    DestinationIsNotATable {
        schema: String,
        table: String,
        kind: &'static str,
    },

    #[error(
        "schema \"{schema}\" does not exist in the PostgreSQL database; \
         create it (CREATE SCHEMA \"{schema}\") or fix the schema_name parameter"
    )]
    SchemaDoesNotExist { schema: String },

    #[error(
        "destination table \"{schema}\".\"{table}\" does not exist. \
         init_mode=\"default\" never issues DDL and requires the table to \
         already exist; create it in PostgreSQL first, or use \
         init_mode=\"create_if_not_exists\" / \"replace\" to have Pathway \
         create it"
    )]
    WriterDestinationTableMissing { schema: String, table: String },

    #[error(
        "destination column \"{schema}\".\"{table}\".\"{column}\" has \
         PostgreSQL type '{actual_udt}' which is not compatible with the \
         declared Pathway type '{declared}'"
    )]
    WriterColumnTypeMismatch {
        schema: String,
        table: String,
        column: String,
        declared: String,
        actual_udt: String,
    },

    #[error(
        "destination table \"{schema}\".\"{table}\" has metadata column \
         \"{column}\" declared as '{actual_udt}', which is too narrow — \
         Pathway emits a 64-bit '{expected}' value there (timestamps in \
         milliseconds since epoch). Use BIGINT for 'time' / SMALLINT or \
         BIGINT for 'diff'"
    )]
    MetadataColumnTooNarrow {
        schema: String,
        table: String,
        column: String,
        actual_udt: String,
        expected: &'static str,
    },

    #[error(
        "pw.Schema declares nullable column(s) {columns:?}, but destination \
         \"{schema}\".\"{table}\" marks them NOT NULL. A None row would be \
         rejected by PostgreSQL at flush time and panic the writer worker. \
         Either drop the Optional wrapper in the schema (after filtering out \
         nulls upstream, e.g. via .filter(t.x.is_not_none())), make the \
         destination column nullable (ALTER TABLE ... ALTER COLUMN ... DROP \
         NOT NULL), or use init_mode=\"replace\" / \"create_if_not_exists\" \
         so Pathway recreates the table with matching nullability"
    )]
    OptionalSchemaVsNotNullDestination {
        schema: String,
        table: String,
        columns: Vec<String>,
    },

    #[error(
        "cannot write a value of column \"{column}\" into table {table}: {}",
        format_error_chain(.error.as_ref())
    )]
    ValueSerializationFailed {
        table: String,
        column: String,
        error: Box<dyn std::error::Error + Send + Sync>,
    },
}

const SSLMODE_PARAM: &str = "sslmode=";
const SSLMODE_DISABLE: &str = "sslmode=disable";
const SSLMODE_REQUIRE: &str = "sslmode=require";

/// Escapes a `PostgreSQL` identifier by wrapping it in double quotes
/// and doubling any internal double-quote characters. Shared by the
/// reader and writer so that table and schema names containing
/// characters that require quoting (hyphens, mixed case, reserved
/// words, ...) are accepted uniformly on both sides.
fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[derive(Debug, Clone, Copy)]
pub enum SslMode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl SslMode {
    pub fn connect(
        self,
        connection_string: &str,
        ssl_cert_path: Option<String>,
    ) -> Result<PsqlClient, PostgresError> {
        if connection_string.contains(SSLMODE_PARAM) {
            return Err(PostgresError::Ssl(SslError::UnexpectedSslMode));
        }

        match self {
            Self::Disable => Ok(PsqlClient::connect(
                &format!("{connection_string} {SSLMODE_DISABLE}"),
                NoTls,
            )?),
            Self::Allow => {
                if let Ok(c) =
                    PsqlClient::connect(&format!("{connection_string} {SSLMODE_DISABLE}"), NoTls)
                {
                    return Ok(c);
                }

                let tls = self.build_connector(None)?;
                Ok(PsqlClient::connect(
                    &format!("{connection_string} {SSLMODE_REQUIRE}"),
                    tls,
                )?)
            }
            Self::Prefer => {
                if let Ok(tls) = self.build_connector(None) {
                    if let Ok(c) =
                        PsqlClient::connect(&format!("{connection_string} {SSLMODE_REQUIRE}"), tls)
                    {
                        return Ok(c);
                    }
                }
                Ok(PsqlClient::connect(
                    &format!("{connection_string} {SSLMODE_DISABLE}"),
                    NoTls,
                )?)
            }
            Self::Require | Self::VerifyCa | Self::VerifyFull => {
                let tls = self.build_connector(ssl_cert_path)?;
                Ok(PsqlClient::connect(
                    &format!("{connection_string} {SSLMODE_REQUIRE}"),
                    tls,
                )?)
            }
        }
    }

    fn build_connector(
        self,
        ssl_cert_path: Option<String>,
    ) -> Result<MakeTlsConnector, PostgresError> {
        let mut builder = TlsConnector::builder();
        match self {
            Self::Disable => unreachable!("Disable uses NoTls"),
            Self::Allow | Self::Prefer => {
                builder.danger_accept_invalid_certs(true);
                builder.danger_accept_invalid_hostnames(true);
            }
            Self::Require => {
                if let Some(path) = ssl_cert_path {
                    let cert = std::fs::read(path)?;
                    let cert = Certificate::from_pem(&cert).map_err(SslError::Tls)?;
                    builder.add_root_certificate(cert);
                } else {
                    builder.danger_accept_invalid_certs(true);
                    builder.danger_accept_invalid_hostnames(true);
                }
            }
            Self::VerifyCa | Self::VerifyFull => {
                let path =
                    ssl_cert_path.ok_or(PostgresError::Ssl(SslError::CertificateNotProvided))?;
                let cert = std::fs::read(path)?;
                let cert = Certificate::from_pem(&cert).map_err(SslError::Tls)?;
                builder.add_root_certificate(cert);
                if matches!(self, Self::VerifyCa) {
                    builder.danger_accept_invalid_hostnames(true);
                }
            }
        }
        let connector = builder.build().map_err(SslError::Tls)?;
        Ok(MakeTlsConnector::new(connector))
    }
}

pub fn create_psql_client(
    connection_string: &str,
    ssl_mode: SslMode,
    ssl_cert_path: Option<String>,
) -> Result<PsqlClient, PostgresError> {
    // Bound connection establishment unless the caller configured it
    // explicitly: without a cap, a host that silently drops packets blocks
    // the connect for ~130 s of kernel-level retries (twice that under
    // sslmode=prefer/allow, which attempt two connections in sequence). The
    // Python layer injects the same default; filling it here as well keeps
    // every construction path covered.
    if connection_string.contains("connect_timeout") {
        ssl_mode.connect(connection_string, ssl_cert_path)
    } else {
        let bounded = format!(
            "{connection_string} connect_timeout={}",
            crate::connectors::socket_guard::TCP_CONNECT_TIMEOUT.as_secs()
        );
        ssl_mode.connect(&bounded, ssl_cert_path)
    }
}

/// Bundle of inputs sufficient to (re)open a `PostgreSQL` connection.
/// Held by `PsqlWriter` so that a transient failure on the flush path
/// can drop the current `PsqlClient` and rebuild a fresh one from the
/// same parameters without plumbing four positional arguments through
/// every retry call site.
#[derive(Clone)]
pub struct PsqlConnectionConfig {
    pub connection_string: String,
    pub ssl_mode: SslMode,
    pub ssl_cert_path: Option<String>,
}

impl PsqlConnectionConfig {
    pub fn connect(&self) -> Result<PsqlClient, PostgresError> {
        create_psql_client(
            &self.connection_string,
            self.ssl_mode,
            self.ssl_cert_path.clone(),
        )
    }
}

/// Number of times the writer retries a transient failure before giving
/// up. Matches the MSSQL connector's `MAX_MSSQL_RETRIES` so operators see
/// comparable behavior across the two SQL backends.
const MAX_PSQL_RETRIES: usize = 3;

/// Classify a `postgres::Error` as transient — i.e. the operation has a
/// realistic chance of succeeding on a fresh connection. Used to gate
/// the writer's retry loop so that real bugs (syntax errors,
/// constraint violations, missing tables, type mismatches) propagate
/// on the first attempt without burning backoff latency.
///
/// Two signals make an error transient:
/// 1. `postgres::Error::is_closed()` — the underlying TCP/TLS stream
///    is gone (PG restart, network blip, server-side timeout). The
///    next attempt will reconnect from scratch.
/// 2. SQLSTATE class `08` (connection exceptions) or class `57`
///    (operator intervention: `admin_shutdown`, `crash_shutdown`,
///    `cannot_connect_now`). Both are universally documented as
///    "retry the operation." `40001` (`serialization_failure`) and
///    `40P01` (`deadlock_detected`) are listed as "rerun the
///    transaction" by `PostgreSQL` and benefit from a backoff.
fn is_transient_pg_error(err: &postgres::Error) -> bool {
    if err.is_closed() {
        return true;
    }
    if let Some(db_err) = err.as_db_error() {
        let code = db_err.code().code();
        let class = code.get(..2).unwrap_or("");
        return class == "08" || class == "57" || code == "40001" || code == "40P01";
    }
    false
}

fn is_transient_pg_write(err: &WriteError) -> bool {
    let WriteError::Postgres(pg) = err else {
        return false;
    };
    match pg {
        PostgresError::Postgres(e) => is_transient_pg_error(e),
        PostgresError::PsqlQueryFailed { error, .. } => is_transient_pg_error(error),
        // A TLS handshake error during reconnect is transient — the
        // certificate / mode is unchanged across retries, so a
        // failure here is a transport-level issue (the freshly
        // reconnected stream failed to negotiate). Try again.
        PostgresError::Ssl(_) => true,
        _ => false,
    }
}

pub struct PsqlWriter {
    /// The `COPY` of the current stream-of-changes batch, once its first
    /// encoded rows have been sent, so that Postgres ingests them while the
    /// rest of the batch is still being encoded. It owns the connection
    /// while it is open (`client` is `None` then) and gives it back when the
    /// batch is committed.
    open_copy: Option<OpenCopy>,
    /// Bytes of `encoded` already sent through `open_copy`.
    sent_bytes: usize,
    /// Streaming failed for the current batch: the rest of it waits for
    /// the flush, whose bounded retries take over, instead of reconnecting
    /// once per chunk.
    stream_failed: bool,
    /// `None` between a failed flush and the next reconnect. Held as
    /// `Option` so that the retry loop can drop a poisoned connection
    /// and reconnect on the next attempt without forcing an explicit
    /// `is_closed()` probe.
    client: Option<PsqlClient>,
    /// Stored for reconnect after a transient failure drops `client`.
    /// We can't keep the original `PsqlClient` factory closure on the
    /// struct (the closure captures `tls.root_cert_path` which is
    /// non-`Copy`), so we just keep the inputs and re-call
    /// `create_psql_client` on the retry path.
    connection_string: String,
    ssl_mode: SslMode,
    ssl_cert_path: Option<String>,
    max_batch_size: Option<usize>,
    /// Rows waiting for the next flush, in the modes that need the rows
    /// themselves at flush time (snapshot merge, legacy INSERT path).
    buffer: Vec<FormatterContext>,
    /// Rows waiting for the next flush in stream-of-changes `COPY` mode,
    /// already encoded as binary `COPY` tuples by `write`.
    encoded: BytesMut,
    /// Number of rows in `encoded`.
    encoded_rows: usize,
    snapshot_mode: bool,
    table_name: String,
    query: SqlQueryTemplate,
    legacy_mode: bool,
    /// Precomputed column OIDs and SQL fragments for the binary `COPY`
    /// path, so the per-flush hot path only streams rows. `Some` for
    /// every normal write; `None` only in deprecated legacy snapshot
    /// mode, which still appends `time`/`diff` and falls back to the
    /// row-by-row INSERT loop.
    copy_ctx: Option<CopyContext>,
}

/// Precomputed metadata for the binary-`COPY` fast path. Built once at
/// writer construction so the per-flush path never re-derives column
/// types or re-assembles SQL fragments.
///
/// Binary `COPY` serializes every value according to the *destination
/// column's* on-the-wire type, so we resolve the real OIDs by preparing
/// a zero-row `SELECT` against the target rather than guessing from the
/// Pathway schema.
struct CopyContext {
    /// `"schema"."table"`, already quoted.
    quoted_table: String,
    /// Quoted, comma-joined list of the value columns (no `time`/`diff`).
    value_field_list: String,
    /// `COPY ... FROM STDIN (FORMAT binary)` for stream-of-changes mode.
    stream_copy_sql: String,
    /// OIDs for the columns streamed in stream-of-changes mode:
    /// value columns followed by `time` and `diff`.
    stream_types: Vec<PgType>,
    /// Names of the `stream_types` columns, for error messages.
    stream_column_names: Vec<String>,
    /// `stream_types.len()`, as the field count of a binary `COPY` tuple.
    stream_field_count: i16,
    /// OIDs for the value columns only (used by snapshot staging).
    value_types: Vec<PgType>,
    /// Primary-key column positions within `value_fields`, sorted — the
    /// order shared with `SqlQueryTemplate::primary_key_fields`.
    pk_indices: Vec<usize>,
    /// Quoted primary-key column names in `pk_indices` order.
    pk_cols: Vec<String>,
    /// Quoted, comma-joined primary-key columns in `pk_indices` order.
    pk_field_list: String,
    /// OIDs of the primary-key columns in `pk_indices` order.
    pk_types: Vec<PgType>,
    /// Quoted, comma-joined `ON CONFLICT (...)` target columns.
    conflict_target: String,
    /// `SET col=EXCLUDED.col, ...` body for the upsert merge; empty when
    /// every column is part of the primary key (→ `DO NOTHING`).
    upsert_set: String,
}

impl CopyContext {
    fn new(
        client: &mut PsqlClient,
        quoted_table: &str,
        value_fields: &[ValueField],
        key_field_names: Option<&[String]>,
        snapshot_mode: bool,
    ) -> Result<Self, PostgresError> {
        let value_field_list = value_fields
            .iter()
            .map(|f| quote_identifier(&f.name))
            .join(",");

        // Resolve the destination column OIDs. For stream-of-changes we
        // also need the `time`/`diff` columns; snapshot mode writes only
        // the value columns into staging.
        let (value_types, stream_types) = if snapshot_mode {
            let stmt = client.prepare(&format!(
                "SELECT {value_field_list} FROM {quoted_table} LIMIT 0"
            ))?;
            let value_types: Vec<PgType> =
                stmt.columns().iter().map(|c| c.type_().clone()).collect();
            (value_types, Vec::new())
        } else {
            let stmt = client.prepare(&format!(
                "SELECT {value_field_list},time,diff FROM {quoted_table} LIMIT 0"
            ))?;
            let all_types: Vec<PgType> = stmt.columns().iter().map(|c| c.type_().clone()).collect();
            let value_types = all_types[..value_fields.len()].to_vec();
            (value_types, all_types)
        };

        let stream_copy_sql = format!(
            "COPY {quoted_table} ({value_field_list},time,diff) FROM STDIN (FORMAT binary)"
        );
        let stream_column_names: Vec<String> = value_fields
            .iter()
            .map(|f| f.name.clone())
            .chain(["time".to_string(), "diff".to_string()])
            .collect();
        // A PostgreSQL table has at most 1600 columns, so the count of the
        // streamed columns always fits the 16-bit field count of a tuple.
        let stream_field_count = i16::try_from(stream_column_names.len())
            .expect("a PostgreSQL table has at most 1600 columns");

        // Primary-key bookkeeping for the snapshot merge. The names are
        // already validated against `value_fields` upstream (Python
        // rejects foreign references; the engine preflight checks the
        // unique constraint), so `position` cannot be `None` here.
        let mut pk_indices: Vec<usize> = key_field_names
            .unwrap_or(&[])
            .iter()
            .map(|name| {
                value_fields
                    .iter()
                    .position(|vf| vf.name == *name)
                    .expect("primary_key column validated to exist in value_fields")
            })
            .collect();
        pk_indices.sort_unstable();

        let pk_cols: Vec<String> = pk_indices
            .iter()
            .map(|i| quote_identifier(&value_fields[*i].name))
            .collect();
        let pk_field_list = pk_cols.join(",");
        let pk_types: Vec<PgType> = pk_indices.iter().map(|i| value_types[*i].clone()).collect();
        let conflict_target = key_field_names
            .unwrap_or(&[])
            .iter()
            .map(|name| quote_identifier(name))
            .join(",");
        let pk_name_set: HashSet<&str> = key_field_names
            .unwrap_or(&[])
            .iter()
            .map(String::as_str)
            .collect();
        let upsert_set = value_fields
            .iter()
            .filter(|f| !pk_name_set.contains(f.name.as_str()))
            .map(|f| {
                let q = quote_identifier(&f.name);
                format!("{q}=EXCLUDED.{q}")
            })
            .join(",");

        Ok(CopyContext {
            quoted_table: quoted_table.to_string(),
            value_field_list,
            stream_copy_sql,
            stream_types,
            stream_column_names,
            stream_field_count,
            value_types,
            pk_indices,
            pk_cols,
            pk_field_list,
            pk_types,
            conflict_target,
            upsert_set,
        })
    }
}

mod to_sql {
    use std::error::Error;

    use bytes::{BufMut, BytesMut};
    use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
    use geozero::{wkt::Wkt, CoordDimensions, ToWkb};
    use half::f16;
    use ndarray::ArrayD;
    use numpy::Ix1;
    use ordered_float::OrderedFloat;
    use pgvector::{HalfVector, Vector};
    use postgres::types::{to_sql_checked, Format, IsNull, ToSql, Type};
    use wkt::types::{Coord, Point as WktPoint};
    use wkt::Wkt as ParsedWkt;

    use crate::engine::time::DateTime as _;
    use crate::engine::Value;

    #[derive(Debug, thiserror::Error)]
    enum ToSqlError {
        #[error("cannot convert value of type {pathway_type:?} to Postgres type {postgres_type}")]
        WrongPathwayType {
            pathway_type: String,
            postgres_type: Type,
        },

        #[error("array serialization error: {0}")]
        ArraySerialization(#[from] ArraySerializationError),
    }

    #[derive(Debug, thiserror::Error)]
    pub enum ArraySerializationError {
        #[error("the number of shape dimensions does not fit in i32")]
        DimensionsOverflow,

        #[error("unknown OID for element type {0}")]
        UnknownOid(Type),

        #[error("serialized element length does not fit in i32")]
        ElementLengthOverflow,

        #[error("jagged (non-rectangular) nested array")]
        JaggedArray,

        #[error("array shape element does not fit in i32")]
        ShapeElementOverflow,
    }

    /// Recursively determines the shape (dimensions) of a nested `Value::Tuple`.
    /// Returns None if the array is not rectangular (jagged).
    fn tuple_shape(value: &Value) -> Option<Vec<usize>> {
        match value {
            Value::Tuple(elements) => {
                if elements.is_empty() {
                    return Some(vec![0]);
                }
                let len = elements.len();
                // Check if elements are themselves tuples (nested array)
                if let Value::Tuple(_) = &elements[0] {
                    let inner_shape = tuple_shape(&elements[0])?;
                    // Ensure all elements have the same inner shape
                    for elem in elements.iter().skip(1) {
                        let s = tuple_shape(elem)?;
                        if s != inner_shape {
                            return None; // Jagged - not rectangular
                        }
                    }
                    let mut shape = vec![len];
                    shape.extend(inner_shape);
                    Some(shape)
                } else {
                    Some(vec![len])
                }
            }
            _ => Some(vec![]), // Scalar leaf
        }
    }

    /// Flattens a (potentially nested) `Value::Tuple` into a flat list of leaf Values.
    fn flatten_tuple(value: &Value, out: &mut Vec<Value>) {
        match value {
            Value::Tuple(elements) => {
                for elem in elements.iter() {
                    flatten_tuple(elem, out);
                }
            }
            other => out.push(other.clone()),
        }
    }

    /// Returns the Postgres element OID for common scalar types.
    fn element_oid(ty: &Type) -> Option<u32> {
        Some(match ty {
            t if *t == Type::BOOL => 16,
            t if *t == Type::INT2 => 21,
            t if *t == Type::INT4 => 23,
            t if *t == Type::INT8 => 20,
            t if *t == Type::FLOAT4 => 700,
            t if *t == Type::FLOAT8 => 701,
            t if *t == Type::TEXT || *t == Type::VARCHAR => 25,
            t if *t == Type::BYTEA => 17,
            t if *t == Type::JSONB => 3802,
            t if *t == Type::JSON => 114,
            t if *t == Type::TIMESTAMP => 1114,
            t if *t == Type::TIMESTAMPTZ => 1184,
            t if *t == Type::INTERVAL => 1186,
            t if *t == Type::UUID => 2950,
            _ => return None,
        })
    }

    /// Writes a Postgres binary-format array into `out`.
    ///
    /// Layout:
    /// - i32: ndim
    /// - i32: `has_nulls` flag (0 or 1)
    /// - u32: element OID
    /// - for each dim: i32 size, i32 `lower_bound` (always 1)
    /// - for each element: i32 length (-1 for NULL), then bytes
    fn write_pg_array(
        elem_type: &Type,
        shape: &[i32],
        elements: &[Value],
        out: &mut BytesMut,
    ) -> Result<(), Box<dyn Error + Sync + Send>> {
        let ndim =
            i32::try_from(shape.len()).map_err(|_| ArraySerializationError::DimensionsOverflow)?;
        let oid = element_oid(elem_type)
            .ok_or_else(|| ArraySerializationError::UnknownOid(elem_type.clone()))?;

        // Check for NULLs. The protocol requires the flag to be a signed 32-bit integer.
        let has_nulls = i32::from(elements.iter().any(|v| matches!(v, Value::None)));

        out.put_i32(ndim);
        out.put_i32(has_nulls);
        out.put_u32(oid);

        for &dim_size in shape {
            out.put_i32(dim_size);
            out.put_i32(1); // lower bound is always 1 in Postgres
        }

        for elem in elements {
            if matches!(elem, Value::None) {
                out.put_i32(-1); // NULL
            } else {
                // Serialize element into a temporary buffer
                let mut elem_buf = BytesMut::new();
                match elem.to_sql(elem_type, &mut elem_buf)? {
                    IsNull::Yes => {
                        out.put_i32(-1);
                    }
                    IsNull::No => {
                        let len = i32::try_from(elem_buf.len())
                            .map_err(|_| ArraySerializationError::ElementLengthOverflow)?;
                        out.put_i32(len);
                        out.extend_from_slice(&elem_buf);
                    }
                }
            }
        }

        Ok(())
    }

    fn ndarray_shape(shape: &[usize]) -> Result<Vec<i32>, ArraySerializationError> {
        shape
            .iter()
            .map(|&d| i32::try_from(d).map_err(|_| ArraySerializationError::ShapeElementOverflow))
            .collect()
    }

    impl Value {
        /// Attempt to serialize this value into `out` as a `PostgreSQL` array.
        ///
        /// Returns `Ok(true)` if serialization succeeded, `Ok(false)` if the value
        /// cannot be represented as a PG array and the caller should fall through.
        fn try_to_sql_as_array(
            &self,
            elem_type: &Type,
            out: &mut BytesMut,
        ) -> Result<bool, Box<dyn Error + Sync + Send>> {
            let maybe: Option<(Vec<usize>, Vec<Value>)> = match self {
                Self::Tuple(_) => {
                    let shape = tuple_shape(self).ok_or(ArraySerializationError::JaggedArray)?;
                    let mut flat = Vec::new();
                    flatten_tuple(self, &mut flat);
                    Some((shape, flat))
                }
                Self::IntArray(arr) => {
                    let flat = arr.iter().map(|&i| Value::Int(i)).collect();
                    Some((arr.shape().to_vec(), flat))
                }
                Self::FloatArray(arr) => {
                    let flat = arr.iter().map(|&f| Value::Float(OrderedFloat(f))).collect();
                    Some((arr.shape().to_vec(), flat))
                }
                _ => None,
            };

            if let Some((shape, flat)) = maybe {
                write_pg_array(elem_type, &ndarray_shape(&shape)?, &flat, out)?;
                Ok(true)
            } else {
                Ok(false)
            }
        }

        /// Try to forward a `Value::Int` to one of the compatible PG numeric types.
        ///
        /// Returns `Some(result)` if a compatible type was found and serialized,
        /// `None` if no PG type matched.
        fn try_int_to_sql(
            &self,
            i: i64,
            ty: &Type,
            out: &mut BytesMut,
        ) -> Option<Result<IsNull, Box<dyn Error + Sync + Send>>> {
            macro_rules! try_forward {
                ($type:ty, $expr:expr) => {
                    if <$type as ToSql>::accepts(ty) {
                        let value: $type = match $expr.map_err(Box::<dyn Error + Sync + Send>::from)
                        {
                            Ok(v) => v,
                            Err(e) => return Some(Err(e)),
                        };
                        assert!(matches!(self.encode_format(ty), Format::Binary));
                        assert!(matches!(value.encode_format(ty), Format::Binary));
                        return Some(value.to_sql(ty, out));
                    }
                };
            }
            try_forward!(i64, Ok::<i64, std::convert::Infallible>(i));
            try_forward!(i32, i32::try_from(i));
            try_forward!(i16, i16::try_from(i));
            try_forward!(i8, i8::try_from(i));
            #[allow(clippy::cast_precision_loss)]
            {
                try_forward!(f64, Ok::<f64, std::convert::Infallible>(i as f64));
                try_forward!(f32, Ok::<f32, std::convert::Infallible>(i as f32));
            }
            // An i64 is by itself a valid JSON value, so a Pathway int
            // has an unambiguous representation in a JSON / JSONB
            // destination column.
            if <serde_json::Value as ToSql>::accepts(ty) {
                let value = serde_json::Value::from(i);
                assert!(matches!(self.encode_format(ty), Format::Binary));
                assert!(matches!(value.encode_format(ty), Format::Binary));
                return Some(value.to_sql(ty, out));
            }
            None
        }

        /// Try to forward a `Value::Float` to `f64` or `f32`.
        ///
        /// Returns `Some(result)` if a compatible type was found and serialized,
        /// `None` if no PG type matched.
        fn try_float_to_sql(
            &self,
            f: f64,
            ty: &Type,
            out: &mut BytesMut,
        ) -> Option<Result<IsNull, Box<dyn Error + Sync + Send>>> {
            macro_rules! try_forward {
                ($type:ty, $expr:expr) => {
                    if <$type as ToSql>::accepts(ty) {
                        let value: $type = $expr;
                        assert!(matches!(self.encode_format(ty), Format::Binary));
                        assert!(matches!(value.encode_format(ty), Format::Binary));
                        return Some(value.to_sql(ty, out));
                    }
                };
            }
            try_forward!(f64, f);
            #[allow(clippy::cast_possible_truncation)]
            let f32_val = f as f32;
            try_forward!(f32, f32_val);
            // A finite f64 is a valid JSON value. NaN and the infinities
            // are not representable in JSON (PostgreSQL rejects them for
            // jsonb as well), so they get an explicit error instead of
            // the generic type-mismatch fallthrough.
            if <serde_json::Value as ToSql>::accepts(ty) {
                let Some(number) = serde_json::Number::from_f64(f) else {
                    return Some(Err(format!(
                        "cannot represent non-finite float {f} as a JSON value"
                    )
                    .into()));
                };
                let value = serde_json::Value::Number(number);
                assert!(matches!(self.encode_format(ty), Format::Binary));
                assert!(matches!(value.encode_format(ty), Format::Binary));
                return Some(value.to_sql(ty, out));
            }
            None
        }

        /// Try to forward a 1-D `Value::FloatArray` to `pgvector::Vector` or `pgvector::HalfVector`.
        ///
        /// Returns `Some(result)` if a compatible type was found and serialized,
        /// `None` if no PG type matched (including multi-dimensional arrays — TODO).
        #[allow(clippy::cast_possible_truncation)]
        fn try_float_array_to_sql(
            &self,
            a: &ArrayD<f64>,
            ty: &Type,
            out: &mut BytesMut,
        ) -> Option<Result<IsNull, Box<dyn Error + Sync + Send>>> {
            // TODO: handle regular (non-vector) multi-dimensional arrays
            if a.ndim() != 1 {
                return None;
            }
            let v = a
                .clone()
                .into_dimensionality::<Ix1>()
                .expect("ndim == 1")
                .to_vec();

            if <Vector as ToSql>::accepts(ty) {
                let v_32: Vec<f32> = v.iter().map(|e| *e as f32).collect();
                let value = Vector::from(v_32);
                assert!(matches!(self.encode_format(ty), Format::Binary));
                assert!(matches!(value.encode_format(ty), Format::Binary));
                return Some(value.to_sql(ty, out));
            }
            if <HalfVector as ToSql>::accepts(ty) {
                let v_16: Vec<f16> = v.iter().map(|e| f16::from_f64(*e)).collect();
                let value = HalfVector::from(v_16);
                assert!(matches!(self.encode_format(ty), Format::Binary));
                assert!(matches!(value.encode_format(ty), Format::Binary));
                return Some(value.to_sql(ty, out));
            }
            None
        }
    }

    /// The coordinate dimensions found in a parsed WKT geometry, as
    /// `(has_z, has_m)`, or `None` for a geometry without coordinates.
    /// Every coordinate has to agree - `PostGIS` rejects a geometry that
    /// mixes dimensionalities, so a mismatch (e.g. `GEOMETRYCOLLECTION Z`
    /// with a 2D member) is an error rather than a zero-filled coordinate.
    /// Empty points nested in a collection are rejected as well: the WKB
    /// writer has no representation for them and would emit a member
    /// count the payload does not match.
    fn wkt_coordinate_dimensions(
        geometry: &ParsedWkt<f64>,
    ) -> Result<Option<(bool, bool)>, String> {
        fn record(coord: &Coord<f64>, dims: &mut Option<(bool, bool)>) -> Result<(), String> {
            let coord_dims = (coord.z.is_some(), coord.m.is_some());
            match dims {
                Some(seen) if *seen != coord_dims => {
                    Err("mixed coordinate dimensions in a geometry".to_string())
                }
                _ => {
                    *dims = Some(coord_dims);
                    Ok(())
                }
            }
        }
        fn point(point: &WktPoint<f64>, dims: &mut Option<(bool, bool)>) -> Result<(), String> {
            match point.coord() {
                Some(coord) => record(coord, dims),
                None => Err("empty points inside a collection are not supported".to_string()),
            }
        }
        fn visit(geometry: &ParsedWkt<f64>, dims: &mut Option<(bool, bool)>) -> Result<(), String> {
            match geometry {
                ParsedWkt::Point(p) => point(p, dims),
                ParsedWkt::LineString(l) => l.coords().iter().try_for_each(|c| record(c, dims)),
                ParsedWkt::Polygon(p) => p
                    .rings()
                    .iter()
                    .flat_map(|l| l.coords().iter())
                    .try_for_each(|c| record(c, dims)),
                ParsedWkt::MultiPoint(m) => m.points().iter().try_for_each(|p| point(p, dims)),
                ParsedWkt::MultiLineString(m) => m
                    .line_strings()
                    .iter()
                    .flat_map(|l| l.coords().iter())
                    .try_for_each(|c| record(c, dims)),
                ParsedWkt::MultiPolygon(m) => m
                    .polygons()
                    .iter()
                    .flat_map(|p| p.rings().iter())
                    .flat_map(|l| l.coords().iter())
                    .try_for_each(|c| record(c, dims)),
                ParsedWkt::GeometryCollection(g) => {
                    g.geometries().iter().try_for_each(|m| visit(m, dims))
                }
            }
        }
        let mut dims = None;
        match geometry {
            // A top-level empty point is fine (see `empty_point_ewkb`).
            ParsedWkt::Point(p) if p.coord().is_none() => {}
            _ => visit(geometry, &mut dims)?,
        }
        Ok(dims)
    }

    /// The dimensions declared in the WKT header, used for geometries
    /// without coordinates (`LINESTRING Z EMPTY`), where the coordinates
    /// cannot tell. The `Z` / `M` / `ZM` token follows the type keyword,
    /// either separated by whitespace (`POINT ZM (...)`) or glued to it
    /// (`POINTZM(...)`); squashing the whitespace makes both spellings
    /// alike, and no WKT type name ends with `Z` or `M`.
    fn wkt_header_dimensions(wkt: &str) -> (bool, bool) {
        let head: String = wkt[..wkt.find('(').unwrap_or(wkt.len())]
            .split_whitespace()
            .collect::<String>()
            .to_uppercase();
        let head = head.strip_suffix("EMPTY").unwrap_or(&head);
        if head.ends_with("ZM") {
            (true, true)
        } else if head.ends_with('Z') {
            (true, false)
        } else if head.ends_with('M') {
            (false, true)
        } else {
            (false, false)
        }
    }

    /// `POINT EMPTY` in EWKB, the way `PostGIS` encodes it: a point whose
    /// coordinates are all NaN. `geozero` cannot write empty points.
    fn empty_point_ewkb(dims: CoordDimensions, srid: Option<i32>) -> Vec<u8> {
        let mut out = vec![0x01]; // little-endian
        let mut type_with_flags: u32 = 1; // POINT
        if dims.z {
            type_with_flags |= 0x8000_0000;
        }
        if dims.m {
            type_with_flags |= 0x4000_0000;
        }
        if srid.is_some() {
            type_with_flags |= 0x2000_0000;
        }
        out.extend_from_slice(&type_with_flags.to_le_bytes());
        if let Some(srid) = srid {
            out.extend_from_slice(&srid.to_le_bytes());
        }
        let n_coords = 2 + usize::from(dims.z) + usize::from(dims.m);
        for _ in 0..n_coords {
            out.extend_from_slice(&f64::NAN.to_le_bytes());
        }
        out
    }

    /// Converts the textual geometry representations users keep in `str`
    /// columns into EWKB — the binary wire format `PostGIS` expects for
    /// `geometry` / `geography` values. Accepts hex-encoded (E)WKB
    /// (the canonical `PostgreSQL` output format, so values read from a
    /// `PostGIS` column can be written back verbatim) and (E)WKT,
    /// optionally with an `SRID=n;` prefix.
    fn ewkb_from_string(s: &str) -> Result<Vec<u8>, String> {
        let s = s.trim();
        // A hex-encoded (E)WKB payload starts with the byte-order marker
        // (`00` big-endian / `01` little-endian). No WKT keyword starts
        // with a digit, so the prefix alone tells the two forms apart, and
        // a damaged payload gets the hex decoder's own diagnostics.
        if s.starts_with("00") || s.starts_with("01") {
            return hex::decode(s).map_err(|e| format!("malformed hex EWKB: {e}"));
        }
        // The EWKT `SRID=n;` prefix; PostGIS matches the keyword
        // case-insensitively.
        let (srid, wkt) = match s.get(..5) {
            Some(prefix) if prefix.eq_ignore_ascii_case("srid=") => {
                let (srid, wkt) = s[5..]
                    .split_once(';')
                    .ok_or("expected ';' after the SRID prefix of a WKT geometry")?;
                let srid: i32 = srid
                    .trim()
                    .parse()
                    .map_err(|e| format!("malformed SRID '{srid}': {e}"))?;
                (Some(srid), wkt.trim())
            }
            _ => (None, s),
        };
        // `geozero` needs the coordinate dimensions up front and silently
        // drops whatever the requested dimensions leave out, so they are
        // taken from the parsed coordinates themselves (`POINTZ(1 2 3)`
        // and `POINT Z (1 2 3)` alike), falling back to the header for
        // empty geometries.
        let parsed: ParsedWkt<f64> = wkt
            .parse()
            .map_err(|e| format!("cannot parse WKT geometry: {e}"))?;
        let (header_z, header_m) = wkt_header_dimensions(wkt);
        let (has_z, has_m) = wkt_coordinate_dimensions(&parsed)
            .map_err(|e| format!("cannot parse WKT geometry: {e}"))?
            .unwrap_or((header_z, header_m));
        // A header that declares Z / M while the coordinates lack it
        // (`GEOMETRYCOLLECTION Z (POINT(1 2))`) is a mixed-dimension
        // geometry, which PostGIS rejects too.
        if (header_z && !has_z) || (header_m && !has_m) {
            return Err(
                "cannot parse WKT geometry: mixed coordinate dimensions in a geometry".to_string(),
            );
        }
        let dims = CoordDimensions {
            z: has_z,
            m: has_m,
            t: false,
            tm: false,
        };
        if matches!(&parsed, ParsedWkt::Point(p) if p.coord().is_none()) {
            return Ok(empty_point_ewkb(dims, srid));
        }
        Wkt(wkt)
            .to_ewkb(dims, srid)
            .map_err(|e| format!("cannot parse WKT geometry: {e}"))
    }

    impl ToSql for Value {
        #[allow(clippy::too_many_lines)]
        fn to_sql(
            &self,
            ty: &Type,
            out: &mut BytesMut,
        ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
            // PostgreSQL ``DOMAIN`` types share the wire format of the
            // wrapped base type. rust-postgres' built-in ``ToSql``
            // ``accepts`` impls match the *exact* ``Type`` (not the
            // kind), so they reject every domain — without this
            // unwrap, writing into a DOMAIN column would fall through
            // every branch and surface as an opaque
            // ``WrongPathwayType`` error at flush time. Recurse with
            // the base type so the rest of the function sees the
            // unwrapped scalar.
            if let postgres::types::Kind::Domain(base) = ty.kind() {
                return self.to_sql(base, out);
            }
            macro_rules! try_forward {
                ($type:ty, $expr:expr) => {
                    if <$type as ToSql>::accepts(ty) {
                        let value: $type = $expr.try_into()?;
                        assert!(matches!(self.encode_format(ty), Format::Binary));
                        assert!(matches!(value.encode_format(ty), Format::Binary));
                        return value.to_sql(ty, out);
                    }
                };
            }

            // Handle Postgres array types for Value::Tuple (List) and ndarray types
            if let postgres::types::Kind::Array(elem_type) = ty.kind() {
                if self.try_to_sql_as_array(elem_type, out)? {
                    return Ok(IsNull::No);
                }
            }

            // Try to forward each variant to a compatible native Postgres type.
            // If no compatible type is found, fall through to the error at the bottom.
            #[allow(clippy::match_same_arms)]
            let pathway_type = match self {
                Self::None => return Ok(IsNull::Yes),
                Self::Bool(b) => {
                    try_forward!(bool, *b);
                    if <serde_json::Value as ToSql>::accepts(ty) {
                        let value = serde_json::Value::Bool(*b);
                        assert!(matches!(value.encode_format(ty), Format::Binary));
                        return value.to_sql(ty, out);
                    }
                    "bool"
                }
                Self::Int(i) => {
                    if let Some(result) = self.try_int_to_sql(*i, ty, out) {
                        return result;
                    }
                    "int"
                }
                Self::Float(OrderedFloat(f)) => {
                    if let Some(result) = self.try_float_to_sql(*f, ty, out) {
                        return result;
                    }
                    "float"
                }
                Self::Pointer(p) => {
                    try_forward!(String, p.to_string());
                    "pointer"
                }
                Self::String(s) => {
                    // PostGIS ``geometry`` / ``geography``: the binary wire
                    // format is EWKB; see `ewkb_from_string` for the
                    // accepted textual forms.
                    if super::is_postgis_type(ty) {
                        out.extend_from_slice(&ewkb_from_string(s)?);
                        return Ok(IsNull::No);
                    }
                    // A Pathway string maps to the JSON *string* value in a
                    // JSON / JSONB destination column — the value-preserving
                    // counterpart of writing it into TEXT. A string holding a
                    // serialized JSON document is deliberately NOT parsed:
                    // that conversion is explicit via the pw.Json column
                    // type, and parsing here would silently turn "123" into
                    // a number.
                    if <serde_json::Value as ToSql>::accepts(ty) {
                        let value = serde_json::Value::String(s.to_string());
                        assert!(matches!(value.encode_format(ty), Format::Binary));
                        return value.to_sql(ty, out);
                    }
                    // PostgreSQL UUID binary layout is the raw 16
                    // bytes of the uuid. Parse the user's string here
                    // (accepting both canonical `xxxxxxxx-xxxx-…` and
                    // hyphen-less hex forms, same as uuid::parse_str)
                    // when the destination column is UUID. A malformed
                    // value surfaces as a uuid::Error via `?` and gets
                    // wrapped into `PostgresError::PsqlQueryFailed` by
                    // the flush path — no opaque driver panic. TEXT
                    // remains the default for `str` when Pathway
                    // creates the table itself.
                    if matches!(*ty, Type::UUID) {
                        let uuid = uuid::Uuid::parse_str(s)?;
                        out.extend_from_slice(uuid.as_bytes());
                        return Ok(IsNull::No);
                    }
                    // ENUM types accept the raw UTF-8 label as their
                    // binary representation. rust-postgres' `&str`
                    // ToSql rejects `Kind::Enum`, so without this
                    // branch writing a Pathway `str` column into an
                    // ENUM column panicked the worker.
                    if let postgres::types::Kind::Enum(_) = ty.kind() {
                        out.extend_from_slice(s.as_bytes());
                        return Ok(IsNull::No);
                    }
                    // INET / CIDR binary wire format:
                    //   family (u8: 2=AF_INET, 3=AF_INET6)
                    //   prefix_len (u8)
                    //   is_cidr (u8: 0 for INET, 1 for CIDR)
                    //   addr_len (u8: 4 for IPv4, 16 for IPv6)
                    //   raw address bytes
                    // The reader side already emits the host/prefix
                    // form the same way libpq's `inet_out` does —
                    // matching it here closes the round-trip.
                    if matches!(*ty, Type::INET | Type::CIDR) {
                        let (host_str, prefix_override) = match s.split_once('/') {
                            Some((h, p)) => (
                                h,
                                Some(
                                    p.parse::<u8>()
                                        .map_err(|e| format!("Cannot parse prefix '{p}': {e}"))?,
                                ),
                            ),
                            None => (s.as_str(), None),
                        };
                        let ip: std::net::IpAddr = host_str
                            .parse()
                            .map_err(|e| format!("Cannot parse IP '{host_str}': {e}"))?;
                        let (family, addr_bytes): (u8, Vec<u8>) = match ip {
                            std::net::IpAddr::V4(v4) => (2, v4.octets().to_vec()),
                            std::net::IpAddr::V6(v6) => (3, v6.octets().to_vec()),
                        };
                        let max_prefix: u8 = if family == 2 { 32 } else { 128 };
                        let prefix_len = prefix_override.unwrap_or(max_prefix);
                        if prefix_len > max_prefix {
                            return Err(format!(
                                "prefix length {prefix_len} exceeds {max_prefix} for family {family}"
                            )
                            .into());
                        }
                        let addr_len = u8::try_from(addr_bytes.len()).expect("4 or 16");
                        let is_cidr = u8::from(matches!(*ty, Type::CIDR));
                        out.put_u8(family);
                        out.put_u8(prefix_len);
                        out.put_u8(is_cidr);
                        out.put_u8(addr_len);
                        out.extend_from_slice(&addr_bytes);
                        return Ok(IsNull::No);
                    }
                    // MACADDR: 6 raw bytes, MACADDR8: 8 raw bytes.
                    // The reader already formats as lowercase
                    // colon-separated hex, so we accept that form
                    // here (plus the hyphen separator that libpq
                    // also tolerates).
                    if matches!(*ty, Type::MACADDR | Type::MACADDR8) {
                        let expected_len = if matches!(*ty, Type::MACADDR) { 6 } else { 8 };
                        let hex_only: String = s
                            .chars()
                            .filter(|c| !matches!(c, ':' | '-' | '.'))
                            .collect();
                        if hex_only.len() != expected_len * 2 {
                            return Err(format!(
                                "MAC address '{s}' does not have {} hex digits",
                                expected_len * 2
                            )
                            .into());
                        }
                        let bytes = hex::decode(&hex_only)
                            .map_err(|e| format!("Cannot decode MAC '{s}': {e}"))?;
                        out.extend_from_slice(&bytes);
                        return Ok(IsNull::No);
                    }
                    try_forward!(&str, s.as_str());
                    "string"
                }
                Self::Bytes(b) => {
                    try_forward!(&[u8], &b[..]);
                    "bytes"
                }
                Self::Tuple(t) => {
                    try_forward!(&[Value], &t[..]);
                    "tuple"
                }
                Self::IntArray(_) => "int array", // TODO
                Self::FloatArray(a) => {
                    if let Some(result) = self.try_float_array_to_sql(a, ty, out) {
                        return result;
                    }
                    "float array"
                }
                Self::DateTimeNaive(dt) => {
                    // PostgreSQL DATE binary layout is an i32 count of
                    // days since 2000-01-01. Emit that directly when
                    // the destination column is DATE; any non-midnight
                    // time components are silently truncated, matching
                    // PostgreSQL's own implicit TIMESTAMP→DATE cast.
                    // TIMESTAMP remains the default CREATE TABLE type
                    // for DateTimeNaive (see `postgres_data_type`).
                    if matches!(*ty, Type::DATE) {
                        let naive_date = dt.as_chrono_datetime().date();
                        let pg_epoch = NaiveDate::from_ymd_opt(2000, 1, 1)
                            .expect("2000-01-01 is a valid date");
                        let days = (naive_date - pg_epoch).num_days();
                        let days_i32 = i32::try_from(days)?;
                        out.put_i32(days_i32);
                        return Ok(IsNull::No);
                    }
                    try_forward!(NaiveDateTime, dt.as_chrono_datetime());
                    "naive date/time"
                }
                Self::DateTimeUtc(dt) => {
                    try_forward!(DateTime<Utc>, dt.as_chrono_datetime().and_utc());
                    "UTC date/time"
                }
                Self::Duration(dr) => {
                    // Emit PostgreSQL's INTERVAL binary layout when
                    // the destination column is INTERVAL:
                    //   i64 microseconds, i32 days, i32 months
                    // We pack the entire duration into `microseconds`
                    // and leave days/months at zero so the round-trip
                    // through FromSql (which multiplies months by
                    // 30*86400*10^6) is exact. BIGINT remains the
                    // default CREATE TABLE type for Duration (see
                    // `postgres_data_type`); this branch keeps a
                    // pre-existing INTERVAL column usable.
                    if matches!(*ty, Type::INTERVAL) {
                        out.put_i64(dr.microseconds());
                        out.put_i32(0);
                        out.put_i32(0);
                        return Ok(IsNull::No);
                    }
                    // PostgreSQL TIME binary layout is i64 microseconds
                    // since midnight. The input connector already maps
                    // TIME columns to pw.Duration, so the natural
                    // round-trip would fail without this branch —
                    // rust-postgres' i64 ToSql does not accept Type::TIME.
                    if matches!(*ty, Type::TIME) {
                        out.put_i64(dr.microseconds());
                        return Ok(IsNull::No);
                    }
                    try_forward!(i64, dr.microseconds());
                    "duration"
                }
                Self::Json(j) => {
                    try_forward!(&serde_json::Value, &**j);
                    "JSON"
                }
                Self::Error => "error",
                Self::PyObjectWrapper(_) => {
                    try_forward!(Vec<u8>, bincode::serialize(self).map_err(|e| *e)?);
                    "python object"
                }
                Self::Pending => "pending",
            };

            Err(Box::new(ToSqlError::WrongPathwayType {
                pathway_type: pathway_type.to_owned(),
                postgres_type: ty.clone(),
            }))
        }

        fn accepts(_ty: &Type) -> bool {
            true // we double-check anyway
        }

        to_sql_checked!();
    }
}

/// Maps a raw driver error from a `COPY` step into
/// `PostgresError::PsqlQueryFailed`, whose `Display` runs
/// `format_error_chain` and therefore surfaces the wrapped root cause
/// (e.g. `ArraySerializationError::JaggedArray`). `postgres::Error`'s
/// own `Display` collapses a value-serialization failure to the opaque
/// `"error serializing parameter N"`; without this wrapper the actual
/// offending cause stays hidden behind the transparent `Postgres`
/// variant.
fn copy_step_err(query: &str) -> impl Fn(postgres::Error) -> WriteError + '_ {
    move |error| {
        PostgresError::PsqlQueryFailed {
            query: query.to_string(),
            error,
        }
        .into()
    }
}

/// Signature, flags and header-extension length that open a binary `COPY`
/// stream (see "Binary Format" in the `PostgreSQL` documentation of `COPY`).
const BINARY_COPY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";
/// The file trailer of a binary `COPY` stream: a tuple with field count -1.
const BINARY_COPY_TRAILER: [u8; 2] = (-1_i16).to_be_bytes();
/// Encoded rows are handed to the connection in pieces of this size, so
/// that a large batch never becomes one oversized `CopyData` message.
const COPY_SEND_CHUNK_SIZE: usize = 256 * 1024;

/// Append one stream-of-changes row (value columns, then `time` and `diff`)
/// to `out` as a binary `COPY` tuple. Values go through the same `ToSql`
/// implementation as every other write path. On error `out` is left as it
/// was before the call, so a failed row never leaves a partial tuple behind.
fn encode_stream_row(
    out: &mut BytesMut,
    ctx: &CopyContext,
    data: &FormatterContext,
    table_name: &str,
) -> Result<(), WriteError> {
    debug_assert_eq!(data.values.len() + 2, ctx.stream_types.len());
    let row_start = out.len();
    let time = Value::Int(data.time.as_i64_saturating());
    let diff = Value::Int(data.diff.try_into().unwrap());
    out.put_i16(ctx.stream_field_count);
    let values = data.values.iter().chain([&time, &diff]);
    for (index, (value, pg_type)) in values.zip(&ctx.stream_types).enumerate() {
        let length_at = out.len();
        out.put_i32(0); // placeholder for the field length, patched below
        let data_start = out.len();
        let length = match value.to_sql(pg_type, out) {
            Ok(IsNull::No) => i32::try_from(out.len() - data_start).map_err(|_| {
                Box::<dyn std::error::Error + Send + Sync>::from(
                    "the value exceeds the maximum size of a PostgreSQL field",
                )
            }),
            Ok(IsNull::Yes) => {
                out.truncate(data_start);
                Ok(-1)
            }
            Err(error) => Err(error),
        };
        match length {
            Ok(length) => out[length_at..data_start].copy_from_slice(&length.to_be_bytes()),
            Err(error) => {
                out.truncate(row_start);
                return Err(PostgresError::ValueSerializationFailed {
                    table: table_name.to_string(),
                    column: ctx.stream_column_names[index].clone(),
                    error,
                }
                .into());
            }
        }
    }
    Ok(())
}

/// Map an I/O error of a `COPY` stream to a `WriteError`. The `COPY`
/// writer wraps connection errors into `io::Error`; unwrapping them back
/// into `postgres::Error` keeps the transient-error detection of the flush
/// retry loop working for them.
fn copy_io_err(query: &str) -> impl Fn(io::Error) -> WriteError + '_ {
    move |error| match error.downcast::<postgres::Error>() {
        Ok(error) => copy_step_err(query)(error),
        Err(error) => PostgresError::Io(error).into(),
    }
}

/// A binary `COPY` into the target that stays open between calls, in its
/// own transaction, so that a batch can be sent while it is still being
/// encoded. It owns its connection: `finish` commits and gives it back;
/// dropping it instead aborts the `COPY` and closes the connection.
struct OpenCopy {
    /// Borrows `*client`; `Drop` and `finish` drop it before the
    /// connection.
    sink: Option<CopyInWriter<'static>>,
    /// The connection, leaked from a `Box` in `start`. `finish` takes it
    /// back; otherwise `Drop` frees it.
    client: Option<NonNull<PsqlClient>>,
    copy_sql: String,
}

// SAFETY: `OpenCopy` exclusively owns the connection behind `client` (moved
// in by `start`), and `PsqlClient` and `CopyInWriter` are both `Send`.
unsafe impl Send for OpenCopy {}
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<PsqlClient>();
    assert_send::<CopyInWriter<'static>>();
};

impl OpenCopy {
    fn start(client: PsqlClient, copy_sql: &str) -> Result<Self, WriteError> {
        let client_ptr = NonNull::from(Box::leak(Box::new(client)));
        // From here on dropping `open_copy` frees the connection.
        let mut open_copy = Self {
            sink: None,
            client: Some(client_ptr),
            copy_sql: copy_sql.to_string(),
        };
        // SAFETY: the connection lives on the heap until `finish` or `Drop`
        // and is reached only through this pointer; the `COPY` writer that
        // borrows it is always dropped first (`Drop`, `finish`).
        let client: &'static mut PsqlClient = unsafe { &mut *client_ptr.as_ptr() };
        client
            .batch_execute("BEGIN")
            .map_err(copy_step_err("BEGIN"))?;
        let mut sink = client.copy_in(copy_sql).map_err(copy_step_err(copy_sql))?;
        sink.write_all(BINARY_COPY_HEADER)
            .map_err(copy_io_err(copy_sql))?;
        open_copy.sink = Some(sink);
        Ok(open_copy)
    }

    /// Sends encoded rows. They reach the server now rather than at the
    /// end of the batch, so that it ingests them while more are encoded.
    fn send(&mut self, rows: &[u8]) -> Result<(), WriteError> {
        let sink = self.sink.as_mut().expect("the COPY is open until finish");
        for chunk in rows.chunks(COPY_SEND_CHUNK_SIZE) {
            sink.write_all(chunk)
                .and_then(|()| sink.flush())
                .map_err(copy_io_err(&self.copy_sql))?;
        }
        Ok(())
    }

    /// Sends the remaining rows, completes the `COPY`, commits, and gives
    /// the connection back.
    fn finish(mut self, rows: &[u8]) -> Result<PsqlClient, WriteError> {
        self.send(rows)?;
        let mut sink = self.sink.take().expect("the COPY is open until finish");
        sink.write_all(&BINARY_COPY_TRAILER)
            .map_err(copy_io_err(&self.copy_sql))?;
        sink.finish().map_err(copy_step_err(&self.copy_sql))?;
        let client_ptr = self
            .client
            .take()
            .expect("the connection is owned until finish");
        // SAFETY: allocated by `Box` in `start`; the `COPY` writer that
        // borrowed it is gone, and taking the pointer out of `self` makes
        // this the only owner, so `Drop` will not free it again.
        let mut client = *unsafe { Box::from_raw(client_ptr.as_ptr()) };
        client
            .batch_execute("COMMIT")
            .map_err(copy_step_err("COMMIT"))?;
        Ok(client)
    }
}

impl Drop for OpenCopy {
    fn drop(&mut self) {
        // The writer borrows the connection: drop it (aborting the `COPY`)
        // before the connection.
        drop(self.sink.take());
        if let Some(client_ptr) = self.client.take() {
            // SAFETY: allocated by `Box` in `start`; nothing borrows it
            // anymore, and `finish` has not taken it.
            drop(unsafe { Box::from_raw(client_ptr.as_ptr()) });
        }
    }
}

/// Flush a stream-of-changes batch through binary `COPY`. The rows were
/// encoded into the binary `COPY` tuple format as they arrived
/// (`encode_stream_row`); here they are appended to the target table in a
/// single `COPY` stream inside one transaction.
fn copy_flush_stream(
    client: &mut PsqlClient,
    ctx: &CopyContext,
    encoded_rows: &[u8],
) -> Result<(), WriteError> {
    let mut transaction = client.transaction().map_err(copy_step_err("BEGIN"))?;
    {
        let copy_sql = &ctx.stream_copy_sql;
        let mut sink = transaction
            .copy_in(copy_sql)
            .map_err(copy_step_err(copy_sql))?;
        sink.write_all(BINARY_COPY_HEADER)
            .map_err(copy_io_err(copy_sql))?;
        for chunk in encoded_rows.chunks(COPY_SEND_CHUNK_SIZE) {
            sink.write_all(chunk).map_err(copy_io_err(copy_sql))?;
        }
        sink.write_all(&BINARY_COPY_TRAILER)
            .map_err(copy_io_err(copy_sql))?;
        sink.finish().map_err(copy_step_err(copy_sql))?;
    }
    transaction.commit().map_err(copy_step_err("COMMIT"))?;
    Ok(())
}

/// Flush a snapshot batch through binary `COPY` + a set-based merge.
///
/// Per batch, in one transaction:
/// 1. retractions (`diff < 0`) are streamed into a temp table and the
///    matching rows removed via a single `DELETE ... USING`;
/// 2. additions (`diff > 0`) are streamed into a second temp table and
///    merged with `INSERT ... SELECT DISTINCT ON (pk) ... ON CONFLICT
///    (pk) DO UPDATE`.
///
/// Deletes are applied before upserts, which yields the correct final
/// state for the usual snapshot update pattern (a key change arrives as
/// retraction + addition of the same key). `DISTINCT ON (pk) ... ORDER
/// BY pk, ctid DESC` collapses multiple additions of the same key within
/// one batch to the most recent one, so the `ON CONFLICT` merge never
/// touches a row twice.
fn copy_flush_snapshot(
    client: &mut PsqlClient,
    ctx: &CopyContext,
    buffer: &[FormatterContext],
) -> Result<(), WriteError> {
    let target = &ctx.quoted_table;
    let mut transaction = client.transaction()?;

    let has_deletes = buffer.iter().any(|d| d.diff < 0);
    let has_inserts = buffer.iter().any(|d| d.diff > 0);

    if has_deletes {
        // Stage retraction keys. `... AS SELECT pk FROM target WITH NO
        // DATA` mirrors the destination column types without copying the
        // NOT NULL constraints on the columns we don't fill.
        transaction.batch_execute(&format!(
            "CREATE TEMP TABLE _pw_copy_del ON COMMIT DROP AS \
             SELECT {} FROM {target} WITH NO DATA",
            ctx.pk_field_list
        ))?;
        {
            let copy_sql = format!(
                "COPY _pw_copy_del ({}) FROM STDIN (FORMAT binary)",
                ctx.pk_field_list
            );
            let sink = transaction
                .copy_in(&copy_sql)
                .map_err(copy_step_err(&copy_sql))?;
            let mut writer = BinaryCopyInWriter::new(sink, &ctx.pk_types);
            for data in buffer {
                if data.diff >= 0 {
                    continue;
                }
                let row: Vec<&(dyn ToSql + Sync)> = ctx
                    .pk_indices
                    .iter()
                    .map(|i| &data.values[*i] as &(dyn ToSql + Sync))
                    .collect();
                writer.write(&row).map_err(copy_step_err(&copy_sql))?;
            }
            writer.finish().map_err(copy_step_err(&copy_sql))?;
        }
        let join_cond = ctx
            .pk_cols
            .iter()
            .map(|c| format!("{target}.{c}=_pw_copy_del.{c}"))
            .join(" AND ");
        transaction.batch_execute(&format!(
            "DELETE FROM {target} USING _pw_copy_del WHERE {join_cond}"
        ))?;
    }

    if has_inserts {
        // Stage additions with the destination value-column types but
        // without its PRIMARY KEY / NOT NULL constraints, so duplicate
        // keys within one batch can land here and be collapsed by the
        // DISTINCT ON merge below.
        transaction.batch_execute(&format!(
            "CREATE TEMP TABLE _pw_copy_ins ON COMMIT DROP AS \
             SELECT {} FROM {target} WITH NO DATA",
            ctx.value_field_list
        ))?;
        {
            let copy_sql = format!(
                "COPY _pw_copy_ins ({}) FROM STDIN (FORMAT binary)",
                ctx.value_field_list
            );
            let sink = transaction
                .copy_in(&copy_sql)
                .map_err(copy_step_err(&copy_sql))?;
            let mut writer = BinaryCopyInWriter::new(sink, &ctx.value_types);
            for data in buffer {
                if data.diff <= 0 {
                    continue;
                }
                let row: Vec<&(dyn ToSql + Sync)> = data
                    .values
                    .iter()
                    .map(|v| v as &(dyn ToSql + Sync))
                    .collect();
                writer.write(&row).map_err(copy_step_err(&copy_sql))?;
            }
            writer.finish().map_err(copy_step_err(&copy_sql))?;
        }
        let conflict_action = if ctx.upsert_set.is_empty() {
            "DO NOTHING".to_string()
        } else {
            format!("DO UPDATE SET {}", ctx.upsert_set)
        };
        transaction.batch_execute(&format!(
            "INSERT INTO {target} ({cols}) \
             SELECT DISTINCT ON ({pk}) {cols} FROM _pw_copy_ins ORDER BY {pk}, ctid DESC \
             ON CONFLICT ({conflict}) {action}",
            cols = ctx.value_field_list,
            pk = ctx.pk_field_list,
            conflict = ctx.conflict_target,
            action = conflict_action,
        ))?;
    }

    transaction.commit()?;
    Ok(())
}

impl Writer for PsqlWriter {
    fn write(&mut self, data: &FormatterContext) -> Result<(), WriteError> {
        match self.copy_ctx.as_ref() {
            // Stream-of-changes rows are encoded right away: the flush then
            // only streams bytes, and no copy of the row is kept.
            Some(ctx) if !self.snapshot_mode => {
                encode_stream_row(&mut self.encoded, ctx, data, &self.table_name)?;
                self.encoded_rows += 1;
                if !self.stream_failed
                    && self.encoded.len() - self.sent_bytes >= COPY_SEND_CHUNK_SIZE
                {
                    self.stream_encoded();
                }
            }
            _ => self.buffer.push(data.clone()),
        }
        if let Some(max_batch_size) = self.max_batch_size {
            // Defensive ``>=`` rather than ``==``: an upstream caller
            // that passes ``max_batch_size = 0`` (or any value smaller
            // than the buffer ever observes here) used to leave the
            // buffer growing without bound because the equality check
            // was never satisfied. Python rejects the zero case
            // up-front, so this branch only fires for a buffer that
            // happens to overshoot the configured size by a single
            // ``write`` — the loop guarantees a flush in that case.
            if self.pending_rows() >= max_batch_size {
                self.flush(true)?;
            }
        }
        Ok(())
    }

    fn flush(&mut self, _forced: bool) -> Result<(), WriteError> {
        if self.pending_rows() == 0 {
            return Ok(());
        }
        execute_with_retries_if(
            || self.flush_impl(),
            is_transient_pg_write,
            crate::retry::RetryConfig::default(),
            MAX_PSQL_RETRIES,
        )
    }

    fn name(&self) -> String {
        format!("Postgres({})", self.table_name)
    }

    fn single_threaded(&self) -> bool {
        self.snapshot_mode
    }
}

impl PsqlWriter {
    /// Sends the encoded rows not sent yet into the batch's `COPY`,
    /// starting it first if needed. A failure abandons the `COPY` and its
    /// connection without losing rows: they all stay in `encoded`, and the
    /// flush writes the whole batch again through its retry loop.
    fn stream_encoded(&mut self) {
        if let Err(error) = self.try_stream_encoded() {
            let rejected_by_server = matches!(
                &error,
                WriteError::Postgres(
                    PostgresError::Postgres(e) | PostgresError::PsqlQueryFailed { error: e, .. }
                ) if e.as_db_error().is_some() && !is_transient_pg_error(e)
            );
            if !rejected_by_server {
                warn!(
                    "Failed to stream rows into {}, the batch will be written again: {error}",
                    self.table_name
                );
            }
            self.open_copy = None;
            self.sent_bytes = 0;
            self.stream_failed = true;
        }
    }

    fn try_stream_encoded(&mut self) -> Result<(), WriteError> {
        if self.open_copy.is_none() {
            let client = match self.client.take() {
                Some(client) => client,
                None => self.reconnect()?,
            };
            let ctx = self
                .copy_ctx
                .as_ref()
                .expect("rows are encoded only with a COPY context");
            self.open_copy = Some(OpenCopy::start(client, &ctx.stream_copy_sql)?);
            self.sent_bytes = 0;
        }
        let open_copy = self.open_copy.as_mut().expect("started above");
        open_copy.send(&self.encoded[self.sent_bytes..])?;
        self.sent_bytes = self.encoded.len();
        Ok(())
    }

    fn pending_rows(&self) -> usize {
        self.buffer.len() + self.encoded_rows
    }

    /// Rebuild a fresh `PsqlClient` from the stored connection
    /// parameters. Called from `flush_impl` between retry attempts
    /// when the previous client was dropped because it observed a
    /// transient error.
    fn reconnect(&self) -> Result<PsqlClient, PostgresError> {
        create_psql_client(
            &self.connection_string,
            self.ssl_mode,
            self.ssl_cert_path.clone(),
        )
    }

    /// Inner flush body. Returns the pending rows (`self.buffer`, or
    /// the encoded `self.encoded`) on failure so that the surrounding
    /// retry loop can re-attempt with the same rows, and drops
    /// `self.client` on failure so the next attempt reconnects from
    /// scratch rather than reusing a poisoned session. `Vec::drain(..)` cannot be used here — its iterator
    /// clears the remaining buffer on drop, which would silently drop
    /// rows on a retriable mid-flush failure.
    fn flush_impl(&mut self) -> Result<(), WriteError> {
        self.stream_failed = false;
        if let Some(open_copy) = self.open_copy.take() {
            let sent_bytes = take(&mut self.sent_bytes);
            // On failure the connection is gone with the `COPY`, and the rows
            // stay in `encoded`: the retry writes them all again over a new
            // connection.
            self.client = Some(open_copy.finish(&self.encoded[sent_bytes..])?);
            self.encoded.clear();
            self.encoded_rows = 0;
            return Ok(());
        }
        let buffer = take(&mut self.buffer);
        let encoded = take(&mut self.encoded);
        let encoded_rows = take(&mut self.encoded_rows);

        // Reconnect lazily — if a previous flush succeeded `client` is
        // still populated and we reuse it; if a previous flush failed
        // we dropped the client and connect now.
        if self.client.is_none() {
            match self.reconnect() {
                Ok(client) => self.client = Some(client),
                Err(e) => {
                    self.buffer = buffer;
                    self.encoded = encoded;
                    self.encoded_rows = encoded_rows;
                    return Err(e.into());
                }
            }
        }
        // ``unwrap`` is safe: the block above either populated
        // ``self.client`` or returned. ``expect`` documents the
        // invariant for future readers.
        let client = self
            .client
            .as_mut()
            .expect("client populated by reconnect above");

        let result = if let Some(ctx) = self.copy_ctx.as_ref() {
            // Default binary-COPY path. Snapshot mode stages into a temp
            // table and merges; stream-of-changes copies straight into
            // the target.
            if self.snapshot_mode {
                copy_flush_snapshot(client, ctx, &buffer)
            } else {
                copy_flush_stream(client, ctx, &encoded)
            }
        } else {
            // Fallback for deprecated legacy snapshot mode only.
            (|| -> Result<(), WriteError> {
                let mut transaction = client.transaction()?;
                for data in &buffer {
                    // We reuse `Value`'s serialization to pass additional `time` and `diff` columns.
                    let diff = Value::Int(data.diff.try_into().unwrap());
                    let time = Value::Int(data.time.as_i64_saturating());
                    let mut params: Vec<_> = data
                        .values
                        .iter()
                        .map(|v| v as &(dyn ToSql + Sync))
                        .collect();
                    let params = if self.snapshot_mode {
                        if data.diff > 0 && self.legacy_mode {
                            params.push(&time);
                            params.push(&diff);
                            params
                        } else if data.diff > 0 && !self.legacy_mode {
                            params
                        } else {
                            self.query.primary_key_fields(params)
                        }
                    } else {
                        params.push(&time);
                        params.push(&diff);
                        params
                    };

                    let query = self.query.build_query(data.diff);
                    transaction
                        .execute(&query, params.as_slice())
                        .map_err(|error| PostgresError::PsqlQueryFailed {
                            query: query.clone(),
                            error,
                        })?;
                }
                transaction.commit()?;
                Ok(())
            })()
        };

        if let Err(e) = result {
            // Drop the poisoned client so the next retry reconnects
            // from scratch; restore the buffer so retries (and the
            // user, if all retries are exhausted) see the unflushed
            // rows.
            self.client = None;
            self.buffer = buffer;
            self.encoded = encoded;
            self.encoded_rows = encoded_rows;
            return Err(e);
        }

        // Keep the allocation for the next batch.
        let mut encoded = encoded;
        encoded.clear();
        self.encoded = encoded;

        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    pub fn new(
        connection_config: PsqlConnectionConfig,
        max_batch_size: Option<usize>,
        snapshot_mode: bool,
        table_ctx: &TableContext,
        init_mode: TableWriterInitMode,
        legacy_mode: bool,
    ) -> Result<PsqlWriter, WriteError> {
        let mut client = connection_config.connect()?;
        let TableContext {
            schema_name,
            table_name,
            value_fields,
            key_field_names,
        } = table_ctx;
        let value_fields = value_fields.as_slice();
        let key_field_names = key_field_names.as_deref();
        // Compose the fully qualified target as quote(schema).quote(table)
        // so generated SQL targets the right schema and so identifiers
        // PostgreSQL accepts only when quoted (hyphens, mixed case,
        // reserved words) survive interpolation. The `quote_ident`
        // callback handles column and primary-key names uniformly
        // inside the shared template builders.
        let quoted_table_name = format!(
            "{}.{}",
            quote_identifier(schema_name),
            quote_identifier(table_name),
        );
        // When the user opts out of table creation (`init_mode=default`),
        // the destination table may contain `GENERATED ALWAYS AS (...)
        // STORED` columns or `GENERATED ALWAYS AS IDENTITY` columns
        // that are not writable through a plain INSERT. Without this
        // preflight, PostgreSQL rejects the generated INSERT at flush
        // time and the worker panics with an opaque `db error`. Surface
        // it as a clean Pathway-level error at pipeline start so the
        // user knows which column to drop from the schema.
        // A non-existent schema_name is a user-facing configuration
        // error — without this check, every init_mode panics the
        // worker with an opaque "db error" from libpq.
        Self::validate_schema_exists(&mut client, schema_name)?;

        // If the destination name already exists as a view, sequence,
        // index, or other non-table relation, every downstream step
        // (CREATE TABLE on init_mode=Replace/CreateIfNotExists, or
        // INSERT on init_mode=Default) fails with an opaque driver
        // error. Detect it up-front regardless of init_mode.
        Self::validate_destination_is_table_or_absent(&mut client, schema_name, table_name)?;

        // `init_mode=Default` issues no DDL — it writes straight into the
        // user's pre-existing table. If that table is absent, the binary
        // `COPY` fast path can't resolve its column OIDs and the writer
        // init panics the worker with an opaque `db error`. Reject a
        // missing destination here so the user gets a clear, actionable
        // message at pipeline start. `CreateIfNotExists` / `Replace`
        // create the table themselves, so an absent table is fine there.
        if matches!(init_mode, TableWriterInitMode::Default) {
            Self::validate_destination_table_exists(&mut client, schema_name, table_name)?;
        }

        // Preflights run whenever the table may already exist and
        // not be overwritten: `Default` (we never touch it) and
        // `CreateIfNotExists` (no-op CREATE when the table exists,
        // falling through to INSERT against the user's schema).
        // `Replace` drops + recreates the table, so the pre-existing
        // shape is irrelevant there.
        let validate_existing = matches!(
            init_mode,
            TableWriterInitMode::Default | TableWriterInitMode::CreateIfNotExists
        );
        if validate_existing {
            // The next three checks all read from
            // `information_schema.columns` for the same table. Do them
            // in declared order so the first failing one surfaces the
            // most specific message: (1) schema column doesn't exist,
            // (2) schema column matches a GENERATED ALWAYS column,
            // (3) destination carries an extra NOT NULL.
            let appends_time_diff = !snapshot_mode || legacy_mode;
            Self::validate_schema_columns_exist_in_destination(
                &mut client,
                schema_name,
                table_name,
                value_fields,
                appends_time_diff,
            )?;
            // Reject destinations whose column type is incompatible
            // with the Pathway declared type. Without this check the
            // INSERT panics the worker with a bare "error serializing
            // parameter N" from the driver at flush time.
            Self::validate_destination_column_types(
                &mut client,
                schema_name,
                table_name,
                value_fields,
            )?;
            // Pathway emits i64 for the `time` metadata column
            // (milliseconds since epoch, routinely > i32::MAX) and
            // i16 for `diff`. A destination that pre-declares them
            // with narrower types would silently accept small test
            // values but overflow in production.
            if appends_time_diff {
                Self::validate_time_diff_column_widths(&mut client, schema_name, table_name)?;
            }
            Self::validate_no_always_generated_columns(
                &mut client,
                schema_name,
                table_name,
                value_fields,
            )?;
            // Reject destination columns declared NOT NULL without a
            // DEFAULT that the writer's INSERT would silently omit.
            // Stream-of-changes mode injects the `time`/`diff`
            // metadata columns itself; snapshot / legacy modes don't.
            Self::validate_no_extra_not_null_columns(
                &mut client,
                schema_name,
                table_name,
                value_fields,
                appends_time_diff,
            )?;
            // Reject Optional[T] schema columns writing into NOT NULL
            // destination columns — a single None row would otherwise
            // panic the worker with a constraint-violation error that
            // can land arbitrarily far into the job's lifetime.
            Self::validate_nullability_matches_destination(
                &mut client,
                schema_name,
                table_name,
                value_fields,
            )?;
            // For snapshot mode, the generated INSERT ... ON CONFLICT
            // (...) DO UPDATE statement requires a full UNIQUE or
            // PRIMARY KEY constraint on the primary_key columns.
            // `init_mode=replace` / `create_if_not_exists` paths create
            // the table with PRIMARY KEY themselves, so this check is
            // only needed when the user pre-created the table.
            if snapshot_mode {
                if let Some(keys) = key_field_names {
                    Self::validate_matching_unique_constraint(
                        &mut client,
                        schema_name,
                        table_name,
                        keys,
                    )?;
                }
            }
        }
        let mut transaction = client.transaction()?;
        init_mode.initialize(
            &quoted_table_name,
            value_fields,
            key_field_names,
            !snapshot_mode || legacy_mode,
            |query| {
                transaction.execute(query, &[])?;
                Ok(())
            },
            Self::postgres_data_type,
            quote_identifier,
        )?;
        transaction.commit()?;

        let query = SqlQueryTemplate::new(
            snapshot_mode,
            &quoted_table_name,
            value_fields,
            key_field_names,
            legacy_mode,
            |index| format!("${}", index + 1),
            Self::on_insert_conflict_condition,
            quote_identifier,
        )?;

        // Binary-COPY is the default and only write path. Legacy
        // snapshot mode (the deprecated `write_snapshot`, which still
        // appends `time`/`diff` to the snapshot table) is the one
        // exception: it is not supported here and falls back to the
        // INSERT loop.
        let copy_ctx = if legacy_mode {
            None
        } else {
            Some(CopyContext::new(
                &mut client,
                &quoted_table_name,
                value_fields,
                key_field_names,
                snapshot_mode,
            )?)
        };

        let PsqlConnectionConfig {
            connection_string,
            ssl_mode,
            ssl_cert_path,
        } = connection_config;
        let writer = PsqlWriter {
            open_copy: None,
            sent_bytes: 0,
            stream_failed: false,
            client: Some(client),
            connection_string,
            ssl_mode,
            ssl_cert_path,
            max_batch_size,
            query,
            buffer: Vec::new(),
            encoded: BytesMut::new(),
            encoded_rows: 0,
            snapshot_mode,
            table_name: table_name.clone(),
            legacy_mode,
            copy_ctx,
        };

        Ok(writer)
    }

    // Generates a statement that is used in "on conflict" part of the query
    fn on_insert_conflict_condition(
        table_name: &str,
        key_field_names: &[String],
        value_fields: &[ValueField],
        legacy_mode: bool,
    ) -> String {
        let mut value_field_positions = Vec::new();
        let mut key_field_positions = vec![0; key_field_names.len()];
        for (value_index, value_field) in value_fields.iter().enumerate() {
            value_field_positions.push(value_index);
            for (key_index, key_field) in key_field_names.iter().enumerate() {
                if *key_field == value_field.name {
                    value_field_positions.pop();
                    key_field_positions[key_index] = value_index;
                    break;
                }
            }
        }

        let mut legacy_update_pairs = Vec::with_capacity(2);
        if legacy_mode {
            legacy_update_pairs.push(format!("time=${}", value_fields.len() + 1));
            legacy_update_pairs.push(format!("diff=${}", value_fields.len() + 2));
        }

        let update_pairs = value_field_positions
            .iter()
            .map(|position| format!("{}=${}", value_fields[*position].name, *position + 1))
            .chain(legacy_update_pairs)
            .join(",");

        if update_pairs.is_empty() {
            format!(
                "ON CONFLICT ({}) DO NOTHING",
                key_field_names.iter().join(",")
            )
        } else {
            let update_condition = key_field_positions
                .iter()
                .map(|position| {
                    format!(
                        "{}.{}=${}",
                        table_name,
                        value_fields[*position].name,
                        *position + 1
                    )
                })
                .join(" AND ");

            format!(
                "ON CONFLICT ({}) DO UPDATE SET {update_pairs} WHERE {update_condition}",
                key_field_names.iter().join(",")
            )
        }
    }

    /// Rejects any `value_fields` entry whose destination column is
    /// `GENERATED ALWAYS AS (expr) STORED` or `GENERATED ALWAYS AS IDENTITY` —
    /// both forms are non-writable through a plain INSERT and would
    /// otherwise surface as a raw `db error` panic from the engine
    /// worker mid-flush. The `information_schema.columns` view exposes
    /// these shapes via the `is_generated` and `identity_generation`
    /// columns respectively.
    fn validate_no_always_generated_columns(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
        value_fields: &[ValueField],
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT column_name
             FROM information_schema.columns
             WHERE table_schema = $1 AND table_name = $2
               AND (is_generated = 'ALWAYS' OR identity_generation = 'ALWAYS')",
            &[&schema_name, &table_name],
        )?;
        let non_writable: HashSet<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
        let offending: Vec<String> = value_fields
            .iter()
            .map(|f| f.name.clone())
            .filter(|name| non_writable.contains(name))
            .collect();
        if !offending.is_empty() {
            return Err(PostgresError::GeneratedColumnInSchema {
                schema: schema_name.to_string(),
                table: table_name.to_string(),
                columns: offending,
            });
        }
        Ok(())
    }

    /// Verifies that the requested `schema_name` exists in the
    /// database. Without this check the CREATE TABLE / INSERT steps
    /// panic with an opaque driver error. `pg_namespace` is readable
    /// by every role.
    fn validate_schema_exists(
        client: &mut PsqlClient,
        schema_name: &str,
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT 1 FROM pg_namespace WHERE nspname = $1",
            &[&schema_name],
        )?;
        if rows.is_empty() {
            return Err(PostgresError::SchemaDoesNotExist {
                schema: schema_name.to_string(),
            });
        }
        Ok(())
    }

    /// Rejects a destination name that already exists as something
    /// other than an ordinary or partitioned table — views,
    /// materialized views, sequences, indices, composite types, and
    /// so on. All of these make both the `CREATE TABLE`-based init
    /// modes and the `INSERT` of `init_mode=Default` fail with an
    /// opaque driver panic; surfacing the shape up-front lets the
    /// user pick a different `table_name` or drop the offending
    /// object.
    fn validate_destination_is_table_or_absent(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT c.relkind
             FROM pg_class c
             JOIN pg_namespace n ON c.relnamespace = n.oid
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema_name, &table_name],
        )?;
        let Some(row) = rows.first() else {
            return Ok(());
        };
        let relkind: i8 = row.get::<_, i8>(0);
        let kind: Option<&'static str> = match relkind.cast_unsigned() as char {
            'r' | 'p' => None, // ordinary / partitioned table
            'v' => Some("view"),
            'm' => Some("materialized view"),
            'i' | 'I' => Some("index"),
            'S' => Some("sequence"),
            'c' => Some("composite type"),
            'f' => Some("foreign table"),
            't' => Some("TOAST table"),
            _ => Some("non-table relation"),
        };
        if let Some(kind) = kind {
            return Err(PostgresError::DestinationIsNotATable {
                schema: schema_name.to_string(),
                table: table_name.to_string(),
                kind,
            });
        }
        Ok(())
    }

    /// Verifies that the destination table exists. Used for
    /// `init_mode=Default`, which never issues DDL: without this check
    /// the binary-`COPY` writer init fails to resolve the destination
    /// column OIDs and surfaces an opaque `db error` instead of a
    /// clear "table does not exist" message. `pg_class`/`pg_namespace`
    /// are readable by every role.
    fn validate_destination_table_exists(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT 1
             FROM pg_class c
             JOIN pg_namespace n ON c.relnamespace = n.oid
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')",
            &[&schema_name, &table_name],
        )?;
        if rows.is_empty() {
            return Err(PostgresError::WriterDestinationTableMissing {
                schema: schema_name.to_string(),
                table: table_name.to_string(),
            });
        }
        Ok(())
    }

    /// Rejects a user schema that references columns missing from the
    /// destination table, and — in stream-of-changes / legacy modes —
    /// also requires the `time` / `diff` metadata columns the writer
    /// is about to INSERT into. Without this check the writer's
    /// generated `INSERT` embeds unknown column names and `PostgreSQL`
    /// rejects it at flush time with an opaque worker panic.
    fn validate_schema_columns_exist_in_destination(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
        value_fields: &[ValueField],
        appends_time_diff: bool,
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2",
            &[&schema_name, &table_name],
        )?;
        // If the table doesn't exist at all, skip — the downstream
        // `INSERT` will surface the missing-table error as before,
        // and other preflights (e.g. the snapshot-mode PK check)
        // already short-circuit for non-existent tables.
        if rows.is_empty() {
            return Ok(());
        }
        let actual: HashSet<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
        let mut required: Vec<String> = value_fields.iter().map(|f| f.name.clone()).collect();
        if appends_time_diff {
            required.push("time".to_string());
            required.push("diff".to_string());
        }
        let missing: Vec<String> = required
            .into_iter()
            .filter(|name| !actual.contains(name))
            .collect();
        if !missing.is_empty() {
            return Err(PostgresError::WriterMissingDestinationColumns {
                schema: schema_name.to_string(),
                table: table_name.to_string(),
                columns: missing,
            });
        }
        Ok(())
    }

    /// Rejects a destination whose `time` metadata column is too
    /// narrow to hold a Pathway timestamp (ms since epoch, i64) or
    /// whose `diff` metadata column is too narrow to hold an i16.
    ///
    /// Without this check, small test values (debug time = 0) pass
    /// while production-time values overflow at flush with an opaque
    /// driver panic.
    fn validate_time_diff_column_widths(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT column_name, udt_name FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2 \
               AND column_name IN ('time', 'diff')",
            &[&schema_name, &table_name],
        )?;
        for row in rows {
            let col: String = row.get(0);
            let udt: String = row.get(1);
            let (expected, acceptable): (&'static str, &[&str]) = match col.as_str() {
                // Pathway timestamps are 64-bit milliseconds since
                // epoch — anything narrower than int8 overflows.
                "time" => ("BIGINT", &["int8"][..]),
                // Pathway diff is +1 / -1 — int2 / int4 / int8 all fit.
                "diff" => ("SMALLINT or BIGINT", &["int2", "int4", "int8"][..]),
                _ => continue,
            };
            if !acceptable.iter().any(|s| *s == udt) {
                return Err(PostgresError::MetadataColumnTooNarrow {
                    schema: schema_name.to_string(),
                    table: table_name.to_string(),
                    column: col,
                    actual_udt: udt,
                    expected,
                });
            }
        }
        Ok(())
    }

    /// Rejects a schema column declared ``Optional[T]`` that maps to
    /// a destination column marked ``NOT NULL``. Without this check,
    /// the very first None row surfaces as a worker panic with an
    /// opaque ``violates not-null constraint`` message at flush time —
    /// potentially long after pipeline start when small test fixtures
    /// happen not to contain nulls.
    fn validate_nullability_matches_destination(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
        value_fields: &[ValueField],
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2 \
               AND is_nullable = 'NO'",
            &[&schema_name, &table_name],
        )?;
        if rows.is_empty() {
            return Ok(());
        }
        let not_null_cols: HashSet<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
        let offending: Vec<String> = value_fields
            .iter()
            .filter(|f| f.type_.is_optional())
            .map(|f| f.name.clone())
            .filter(|name| not_null_cols.contains(name))
            .collect();
        if !offending.is_empty() {
            return Err(PostgresError::OptionalSchemaVsNotNullDestination {
                schema: schema_name.to_string(),
                table: table_name.to_string(),
                columns: offending,
            });
        }
        Ok(())
    }

    /// Rejects a destination whose column type cannot accept values
    /// of the declared Pathway type. Mirrors the reader's
    /// `validate_table_schema` type check; uses the shared
    /// `is_pathway_type_compatible_with_pg_udt` predicate.
    fn validate_destination_column_types(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
        value_fields: &[ValueField],
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT column_name, udt_name FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2",
            &[&schema_name, &table_name],
        )?;
        if rows.is_empty() {
            return Ok(());
        }
        let actual_udt_by_name: HashMap<String, String> = rows
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect();
        for field in value_fields {
            let Some(actual_udt) = actual_udt_by_name.get(&field.name) else {
                // Handled by validate_schema_columns_exist_in_destination.
                continue;
            };
            if !is_pathway_type_compatible_with_pg_udt(
                &field.type_,
                actual_udt,
                CompatDirection::Write,
            ) {
                return Err(PostgresError::WriterColumnTypeMismatch {
                    schema: schema_name.to_string(),
                    table: table_name.to_string(),
                    column: field.name.clone(),
                    declared: format!("{}", field.type_),
                    actual_udt: actual_udt.clone(),
                });
            }
        }
        Ok(())
    }

    /// Rejects a destination table that carries a NOT NULL column
    /// without a DEFAULT that the writer's INSERT would silently omit.
    /// `PostgreSQL` would reject every row at flush time with a NOT
    /// NULL constraint violation that surfaces only as a worker
    /// panic with an opaque `db error`. We also skip identity
    /// columns (both ALWAYS and BY DEFAULT) and generated columns —
    /// `PostgreSQL` fills those on its own.
    ///
    /// The stream-of-changes / legacy paths append `time` / `diff`
    /// metadata columns to every INSERT themselves; the caller flags
    /// that via `appends_time_diff` so those two names are not
    /// counted as offending.
    fn validate_no_extra_not_null_columns(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
        value_fields: &[ValueField],
        appends_time_diff: bool,
    ) -> Result<(), PostgresError> {
        let rows = client.query(
            "SELECT column_name
             FROM information_schema.columns
             WHERE table_schema = $1 AND table_name = $2
               AND is_nullable = 'NO'
               AND column_default IS NULL
               AND is_generated = 'NEVER'
               AND identity_generation IS NULL",
            &[&schema_name, &table_name],
        )?;
        let schema_cols: HashSet<String> = value_fields.iter().map(|f| f.name.clone()).collect();
        let offending: Vec<String> = rows
            .iter()
            .map(|r| r.get::<_, String>(0))
            .filter(|name| {
                !(schema_cols.contains(name)
                    || appends_time_diff && matches!(name.as_str(), "time" | "diff"))
            })
            .collect();
        if !offending.is_empty() {
            return Err(PostgresError::ExtraNotNullColumns {
                schema: schema_name.to_string(),
                table: table_name.to_string(),
                columns: offending,
            });
        }
        Ok(())
    }

    /// Rejects a `primary_key` that doesn't match any UNIQUE or
    /// `PRIMARY KEY` constraint on the destination table. Snapshot-mode
    /// `INSERT ... ON CONFLICT (...)` statements require such a
    /// constraint — without it, `PostgreSQL` rejects the UPSERT at
    /// flush time with an opaque driver message. This runs only in
    /// `init_mode=Default`; the Replace / `CreateIfNotExists` paths
    /// emit the `PRIMARY KEY` themselves.
    ///
    /// We compare column *sets* (order-independent) because
    /// `PostgreSQL`'s `ON CONFLICT` clause matches a constraint
    /// regardless of column order. If the table doesn't exist at
    /// all, skip the check — the downstream `INSERT` will surface the
    /// missing-table error as before.
    fn validate_matching_unique_constraint(
        client: &mut PsqlClient,
        schema_name: &str,
        table_name: &str,
        primary_key: &[String],
    ) -> Result<(), PostgresError> {
        let table_exists_rows = client.query(
            "SELECT 1 FROM information_schema.tables \
             WHERE table_schema = $1 AND table_name = $2",
            &[&schema_name, &table_name],
        )?;
        if table_exists_rows.is_empty() {
            return Ok(());
        }
        let rows = client.query(
            "SELECT tc.constraint_name, kcu.column_name
             FROM information_schema.table_constraints tc
             JOIN information_schema.key_column_usage kcu
               ON tc.constraint_name = kcu.constraint_name
              AND tc.table_schema   = kcu.table_schema
              AND tc.table_name     = kcu.table_name
             WHERE tc.table_schema = $1 AND tc.table_name = $2
               AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')",
            &[&schema_name, &table_name],
        )?;
        let expected: HashSet<String> = primary_key.iter().cloned().collect();
        let mut by_constraint: HashMap<String, HashSet<String>> = HashMap::new();
        for row in rows {
            let cname: String = row.get(0);
            let col: String = row.get(1);
            by_constraint.entry(cname).or_default().insert(col);
        }
        let matches = by_constraint.values().any(|cols| *cols == expected);
        if !matches {
            return Err(PostgresError::NoMatchingUniqueConstraint {
                schema: schema_name.to_string(),
                table: table_name.to_string(),
                primary_key: primary_key.to_vec(),
            });
        }
        Ok(())
    }

    fn postgres_data_type(type_: &Type, is_nested: bool) -> Result<String, WriteError> {
        let not_null_suffix = if is_nested { "" } else { " NOT NULL" };
        Ok(match type_ {
            Type::Bool => format!("BOOLEAN{not_null_suffix}"),
            Type::Int | Type::Duration => format!("BIGINT{not_null_suffix}"),
            Type::Float => format!("DOUBLE PRECISION{not_null_suffix}"),
            Type::Pointer | Type::String => format!("TEXT{not_null_suffix}"),
            Type::Bytes | Type::PyObjectWrapper => format!("BYTEA{not_null_suffix}"),
            Type::Json => format!("JSONB{not_null_suffix}"),
            Type::DateTimeNaive => format!("TIMESTAMP{not_null_suffix}"),
            Type::DateTimeUtc => format!("TIMESTAMPTZ{not_null_suffix}"),
            Type::Optional(wrapped) => {
                if let Type::Any = **wrapped {
                    return Err(WriteError::UnsupportedType(type_.clone()));
                }
                Self::postgres_data_type(wrapped, true)?
            }
            Type::List(wrapped) => {
                let mut nested_type = wrapped;
                while let Type::List(inner_nested_type) = &**nested_type {
                    nested_type = inner_nested_type;
                }
                let nested_type = nested_type.unoptionalize().clone();
                if matches!(nested_type, Type::Tuple(_)) || matches!(nested_type, Type::Array(_, _))
                {
                    return Err(WriteError::UnsupportedType(type_.clone()));
                }
                format!(
                    "{}[]{not_null_suffix}",
                    Self::postgres_data_type(&nested_type, true)?
                )
            }
            Type::Tuple(fields) => {
                let mut iter = fields.iter();
                if !fields.is_empty() && iter.all(|field| field == &fields[0]) {
                    let first = Self::postgres_data_type(&fields[0], true)?;
                    return Ok(format!("{first}[]{not_null_suffix}"));
                }
                return Err(WriteError::UnsupportedType(type_.clone()));
            }
            Type::Array(_, element_type) => {
                // The only supported nested types are int and float
                if !matches!(**element_type, Type::Int | Type::Float) {
                    return Err(WriteError::UnsupportedType(type_.clone()));
                }

                let base = Self::postgres_data_type(element_type, true)?;
                format!("{base}[]{not_null_suffix}")
            }
            Type::Any | Type::Future(_) => return Err(WriteError::UnsupportedType(type_.clone())),
        })
    }
}

mod from_sql {
    use std::error::Error;
    use std::sync::Arc;

    use bytes::Buf;
    use chrono::{DateTime, NaiveDateTime, Utc};
    use half::f16;
    use ndarray::ArrayD;
    use ordered_float::OrderedFloat;
    use pgvector::{HalfVector, Vector};
    use postgres::types::{FromSql, Kind, Type};

    use crate::engine::time::{DateTimeNaive, DateTimeUtc};
    use crate::engine::{Duration, Value};

    #[derive(Debug, thiserror::Error)]
    enum FromSqlError {
        #[error("cannot convert Postgres type {postgres_type} to a Pathway value")]
        UnsupportedPostgresType { postgres_type: Type },

        #[error("array ndim value {0} is out of range")]
        ArrayNdimOutOfRange(i32),

        #[error("array dimension size {0} is out of range")]
        ArrayDimSizeOutOfRange(i32),

        #[error("array element length {0} is out of range")]
        ArrayElemLengthOutOfRange(i32),
    }

    fn float_array(floats: Vec<f64>) -> Result<Value, Box<dyn Error + Sync + Send>> {
        let len = floats.len();
        let arr = ArrayD::from_shape_vec(ndarray::IxDyn(&[len]), floats)?;
        Ok(arr.into())
    }

    /// Parses a Postgres binary array while preserving its multidimensional structure.
    /// Returns `Value::Tuple`.
    fn parse_binary_array(
        elem_type: &Type,
        raw: &[u8],
    ) -> Result<Value, Box<dyn Error + Sync + Send>> {
        let mut buf = raw;

        let ndim = buf.get_i32();
        let _has_nulls = buf.get_i32();
        let _elem_oid = buf.get_u32();

        if ndim == 0 {
            // Empty array
            return Ok(Value::Tuple(Arc::new([])));
        }

        // Read shape of all dimensions
        let ndim_usize =
            usize::try_from(ndim).map_err(|_| FromSqlError::ArrayNdimOutOfRange(ndim))?;
        let mut shape: Vec<usize> = Vec::with_capacity(ndim_usize);
        for _ in 0..ndim {
            let dim_size = buf.get_i32();
            let _lower_bound = buf.get_i32();
            shape.push(
                usize::try_from(dim_size)
                    .map_err(|_| FromSqlError::ArrayDimSizeOutOfRange(dim_size))?,
            );
        }

        // Read all elements of the flat representation into a buffer
        let total_elements: usize = shape.iter().product();
        let mut flat_elements: Vec<Value> = Vec::with_capacity(total_elements);
        for _ in 0..total_elements {
            let elem_len = buf.get_i32();
            if elem_len == -1 {
                flat_elements.push(Value::None);
            } else {
                let elem_len = usize::try_from(elem_len)
                    .map_err(|_| FromSqlError::ArrayElemLengthOutOfRange(elem_len))?;
                let elem_raw = &buf[..elem_len];
                buf.advance(elem_len);
                flat_elements.push(Value::from_sql(elem_type, elem_raw)?);
            }
        }

        // Build nested `Value::Tuple` elements
        Ok(rebuild_nested(&flat_elements, &shape, &mut 0))
    }

    /// Recursively build `Value::Tuple` from flatten elements.
    /// `cursor` is the index of the next element to be read.
    fn rebuild_nested(flat: &[Value], shape: &[usize], cursor: &mut usize) -> Value {
        if shape.len() == 1 {
            // Last dimension, just take shape[0] last elements
            let start = *cursor;
            *cursor += shape[0];
            Value::Tuple(flat[start..*cursor].to_vec().into())
        } else {
            // Build shape[0] nested tuples, each with the tail shape[1..]
            let mut children: Vec<Value> = Vec::with_capacity(shape[0]);
            for _ in 0..shape[0] {
                children.push(rebuild_nested(flat, &shape[1..], cursor));
            }
            Value::Tuple(children.into())
        }
    }

    impl<'a> FromSql<'a> for Value {
        #[allow(clippy::too_many_lines)]
        fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
            // PostgreSQL ``DOMAIN`` types share the wire format of the
            // wrapped base type. rust-postgres usually reports the
            // base type to ``from_sql`` directly, but this defensive
            // unwrap covers any future protocol change or library
            // upgrade where the domain wrapper would otherwise reach
            // every ``accepts`` check (each of which compares the
            // exact ``Type``) and silently drop the row.
            if let Kind::Domain(base) = ty.kind() {
                return Self::from_sql(base, raw);
            }
            // bool
            if <bool as FromSql>::accepts(ty) {
                return Ok(Value::Bool(bool::from_sql(ty, raw)?));
            }

            // Postgres binary interval: i64 usecs + i32 days + i32 months
            if *ty == Type::INTERVAL {
                let mut buf = raw;
                let usecs = buf.get_i64();
                let days = buf.get_i32();
                let months = buf.get_i32();
                let total_usecs = usecs
                    + i64::from(days) * 86_400_000_000
                    + i64::from(months) * 30 * 86_400_000_000;
                return Ok(Value::Duration(Duration::new_with_unit(total_usecs, "us")?));
            }

            // integers from biggest to smallest
            if <i64 as FromSql>::accepts(ty) {
                return Ok(Value::Int(i64::from_sql(ty, raw)?));
            }
            if <i32 as FromSql>::accepts(ty) {
                return Ok(Value::Int(i64::from(i32::from_sql(ty, raw)?)));
            }
            if <i16 as FromSql>::accepts(ty) {
                return Ok(Value::Int(i64::from(i16::from_sql(ty, raw)?)));
            }
            if <i8 as FromSql>::accepts(ty) {
                return Ok(Value::Int(i64::from(i8::from_sql(ty, raw)?)));
            }

            // floats
            if <f64 as FromSql>::accepts(ty) {
                return Ok(Value::Float(OrderedFloat(f64::from_sql(ty, raw)?)));
            }
            if <f32 as FromSql>::accepts(ty) {
                return Ok(Value::Float(OrderedFloat(f64::from(f32::from_sql(
                    ty, raw,
                )?))));
            }

            // OID → int
            if *ty == Type::OID {
                let mut buf = raw;
                let oid = buf.get_u32();
                return Ok(Value::Int(i64::from(oid)));
            }

            if *ty == Type::NUMERIC {
                // Binary: ndigits (i16), weight (i16), sign (u16), dscale (i16), digits (i16 each, base 10000)
                let mut buf = raw;
                let ndigits = buf.get_i16();
                let weight = buf.get_i16();
                let sign = buf.get_u16();
                let _dscale = buf.get_i16();

                // Special values are encoded with ndigits=0 and a
                // distinctive `sign` byte; map them to their IEEE-754
                // counterparts rather than falling through the digit
                // loop (which would silently return 0.0).
                let special = match sign {
                    0xC000 => Some(f64::NAN),
                    0xD000 => Some(f64::INFINITY),
                    0xF000 => Some(f64::NEG_INFINITY),
                    _ => None,
                };
                if let Some(v) = special {
                    return Ok(Value::Float(OrderedFloat(v)));
                }

                let mut value: f64 = 0.0;
                for i in 0..i32::from(ndigits) {
                    let digit = f64::from(buf.get_i16());
                    value += digit * 10_000f64.powi(i32::from(weight) - i);
                }
                if sign == 0x4000 {
                    value = -value;
                }
                return Ok(Value::Float(OrderedFloat(value)));
            }

            // addresses → string
            if *ty == Type::INET || *ty == Type::CIDR {
                // Binary format: family (1 byte), prefix_len (1 byte), is_cidr (1 byte), addr_len (1 byte), addr bytes
                let family = raw[0];
                let prefix_len = raw[1];
                let addr_len = raw[3] as usize;
                let addr_bytes = &raw[4..4 + addr_len];
                let ip: std::net::IpAddr = if family == 2 {
                    // AF_INET
                    let octets: [u8; 4] = addr_bytes.try_into()?;
                    std::net::Ipv4Addr::from(octets).into()
                } else {
                    // AF_INET6
                    let octets: [u8; 16] = addr_bytes.try_into()?;
                    std::net::Ipv6Addr::from(octets).into()
                };
                let max_prefix = if family == 2 { 32 } else { 128 };
                let s = if *ty == Type::CIDR || prefix_len < max_prefix {
                    format!("{ip}/{prefix_len}")
                } else {
                    ip.to_string()
                };
                return Ok(Value::String(s.into()));
            }

            if *ty == Type::MACADDR {
                // 6 raw bytes → "xx:xx:xx:xx:xx:xx"
                let s = format!(
                    "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
                    raw[0], raw[1], raw[2], raw[3], raw[4], raw[5]
                );
                return Ok(Value::String(s.into()));
            }

            if *ty == Type::MACADDR8 {
                // 8 raw bytes → "xx:xx:xx:xx:xx:xx:xx:xx" (EUI-64)
                let s = format!(
                    "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
                    raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7]
                );
                return Ok(Value::String(s.into()));
            }

            // uuid
            if *ty == Type::UUID {
                let mut bytes = [0u8; 16];
                bytes.copy_from_slice(&raw[..16]);
                let uuid = uuid::Uuid::from_bytes(bytes);
                return Ok(Value::String(uuid.to_string().into()));
            }

            // text
            if <String as FromSql>::accepts(ty) {
                return Ok(Value::String(String::from_sql(ty, raw)?.into()));
            }

            // Enums: PostgreSQL wire format is the raw UTF-8 label bytes.
            // rust-postgres' `String::accepts` rejects enum types
            // because their kind is `Kind::Enum`, not `Kind::Simple`.
            // Without this branch, reading a row whose schema column
            // is declared as `str` over an ENUM column silently
            // dropped the row — the conversion error bubbled up as a
            // per-row `ConversionError` which most sinks discard.
            if let Kind::Enum(_) = ty.kind() {
                return Ok(Value::String(
                    std::str::from_utf8(raw)
                        .map_err(|e| Box::new(e) as Box<dyn Error + Sync + Send>)?
                        .to_string()
                        .into(),
                ));
            }

            // bytes
            if <Vec<u8> as FromSql>::accepts(ty) {
                return Ok(Value::Bytes(Vec::<u8>::from_sql(ty, raw)?.into()));
            }

            // JSON
            if <serde_json::Value as FromSql>::accepts(ty) {
                return Ok(serde_json::Value::from_sql(ty, raw)?.into());
            }

            // TIME (without timezone) — nanoseconds since midnight
            if *ty == Type::TIME {
                let mut buf = raw;
                let usecs = buf.get_i64();
                return Ok(Value::Duration(Duration::new_with_unit(usecs, "us")?));
            }

            // TIMETZ — time with timezone offset, convert to UTC
            if *ty == Type::TIMETZ {
                let mut buf = raw;
                let usecs = buf.get_i64();
                let offset_secs = buf.get_i32(); // offset from UTC in seconds, sign is inverted in PG
                let usecs_utc = usecs + i64::from(offset_secs) * 1_000_000;
                return Ok(Value::Duration(Duration::new_with_unit(usecs_utc, "us")?));
            }

            // date
            if *ty == Type::DATE {
                let mut buf = raw;
                let days = buf.get_i32();
                let pg_epoch =
                    chrono::NaiveDate::from_ymd_opt(2000, 1, 1).ok_or("invalid epoch")?;
                let naive_date = pg_epoch
                    .checked_add_signed(chrono::Duration::days(i64::from(days)))
                    .ok_or("date out of range")?;
                let naive_datetime = naive_date.and_hms_opt(0, 0, 0).ok_or("invalid time")?;
                return Ok(Value::DateTimeNaive(DateTimeNaive::try_from(
                    naive_datetime,
                )?));
            }

            // chrono timestamps
            if <DateTime<Utc> as FromSql>::accepts(ty) {
                return Ok(Value::DateTimeUtc(DateTimeUtc::try_from(
                    DateTime::<Utc>::from_sql(ty, raw)?,
                )?));
            }
            if <NaiveDateTime as FromSql>::accepts(ty) {
                return Ok(Value::DateTimeNaive(DateTimeNaive::try_from(
                    NaiveDateTime::from_sql(ty, raw)?,
                )?));
            }

            // pgvector
            if <Vector as FromSql>::accepts(ty) {
                let floats = Vec::<f32>::from(Vector::from_sql(ty, raw)?)
                    .into_iter()
                    .map(f64::from)
                    .collect();
                return float_array(floats);
            }
            if <HalfVector as FromSql>::accepts(ty) {
                let floats = Vec::<f16>::from(HalfVector::from_sql(ty, raw)?)
                    .into_iter()
                    .map(f64::from)
                    .collect();
                return float_array(floats);
            }

            // Generic array case: parse as `Value::Tuple`
            // If the desired type is ndarray, convert later
            if let Kind::Array(elem_type) = ty.kind() {
                return parse_binary_array(elem_type, raw);
            }

            // PostGIS ``geometry`` / ``geography``: the binary payload is
            // EWKB. Expose it in its canonical textual form — hex — which
            // both PostgreSQL itself and the Pathway writer accept back
            // verbatim.
            if super::is_postgis_type(ty) {
                return Ok(Value::String(hex::encode_upper(raw).into()));
            }

            Err(Box::new(FromSqlError::UnsupportedPostgresType {
                postgres_type: ty.clone(),
            }))
        }

        fn from_sql_null(_ty: &Type) -> Result<Self, Box<dyn Error + Sync + Send>> {
            Ok(Value::None)
        }

        fn accepts(_ty: &Type) -> bool {
            true
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ReplicationError {
    #[error(transparent)]
    WalReader(#[from] pg_walstream::error::ReplicationError),

    #[error("Publication '{name}' does not exist")]
    PublicationNotFound { name: String },

    #[error(
        "Publication '{publication}' does not cover {schema}.{table}; \
         add it with: ALTER PUBLICATION {publication} ADD TABLE {schema}.{table}"
    )]
    PublicationDoesNotCoverTable {
        publication: String,
        schema: String,
        table: String,
    },

    #[error(
        "Publication '{publication}' does not forward {missing:?} events \
         required by a non-append-only reader; fix it with: \
         ALTER PUBLICATION {publication} SET (publish = 'insert, update, delete, truncate')"
    )]
    PublicationMissingEventTypes {
        publication: String,
        missing: Vec<&'static str>,
    },

    #[error(
        "Table {schema}.{table} has REPLICA IDENTITY NOTHING; a \
         non-append-only streaming reader requires UPDATE / DELETE \
         events to carry the primary-key columns, so PostgreSQL would \
         forward incomplete rows (or reject the modifications \
         outright). Restore it with: \
         ALTER TABLE {schema}.{table} REPLICA IDENTITY DEFAULT \
         (or USING INDEX / FULL if you need the full row). \
         If the table is truly append-only, pass is_append_only=True."
    )]
    ReplicaIdentityNothing { schema: String, table: String },

    #[error(transparent)]
    Query(#[from] postgres::Error),

    #[error("Modification of a non-append-only table: {0:?}")]
    AppendOnlyNotRespected(Box<ChangeEvent>),

    #[error(
        "Table {schema}.{table} has no primary key; non-append-only tables without a primary key are not supported"
    )]
    NoPrimaryKey { schema: String, table: String },

    #[error("Fields not found in table {schema}.{table}: {missing_fields:?}")]
    MissingValueFields {
        schema: String,
        table: String,
        missing_fields: Vec<String>,
    },

    #[error(
        "Schema '{schema}' does not exist in the PostgreSQL database; \
         create it (CREATE SCHEMA \"{schema}\") or fix the schema_name parameter"
    )]
    ReaderSchemaDoesNotExist { schema: String },

    #[error(
        "Table {schema}.{table} does not exist in the PostgreSQL database; \
         create it or fix the table_name parameter"
    )]
    ReaderTableDoesNotExist { schema: String, table: String },

    #[error(
        "Column {schema}.{table}.{column} has PostgreSQL type '{actual_udt}' \
         which is not compatible with the declared Pathway type '{declared}'"
    )]
    ColumnTypeMismatch {
        schema: String,
        table: String,
        column: String,
        declared: String,
        actual_udt: String,
    },

    #[error(
        "Column {schema}.{table}.{column} has PostgreSQL type '{udt}', which \
         the connector cannot read; pass an explicit schema that omits this column"
    )]
    UnreadableColumnType {
        schema: String,
        table: String,
        column: String,
        udt: String,
    },

    #[error("
        Primary key mismatch for a non-append-only table {schema}.{table}: expected columns {expected:?}, got {actual:?}
    ")]
    PrimaryKeyMismatch {
        schema: String,
        table: String,
        expected: Vec<String>,
        actual: Vec<String>,
    },

    #[error(
        "Replication slot '{name}' does not exist; create it with: \
         SELECT pg_create_logical_replication_slot('{name}', 'pgoutput')"
    )]
    ReplicationSlotNotFound { name: String },

    #[error("Replication slot '{name}' cannot be used: {reason}")]
    ReplicationSlotIncompatible { name: String, reason: String },

    #[error(
        "Replication slot '{name}' has already confirmed the changes up to \
         {confirmed_flush_lsn}, past the position {start_lsn} the reader has to \
         continue from, so the changes in between can no longer be read from it. \
         This happens when another consumer used the slot or it was advanced \
         manually, or when the persisted state is older than the slot. Start \
         with an empty persistence storage, or with a new slot, to read the \
         table from scratch"
    )]
    ReplicationSlotAhead {
        name: String,
        confirmed_flush_lsn: String,
        start_lsn: String,
    },

    #[error("PostgreSQL did not export a snapshot for the initial read of the table")]
    SnapshotNotExported,

    #[error(
        "Persistence requires a replication slot managed by the user: pass \
         replication_slot_name to pw.io.postgres.read"
    )]
    PersistenceRequiresReplicationSlot,
}

/// Produces the offsets of the entries the reader emits.
///
/// Every row gets a distinct offset: the row keys of a table without a
/// primary key are derived from it. When the reader consumes a replication
/// slot it doesn't own, the offset also carries the WAL position to resume
/// from, which is what persistence saves.
#[derive(Debug, Default)]
struct OffsetTracker {
    entries_read: usize,
    wal_lsn: Option<u64>,
}

impl OffsetTracker {
    fn tracking_wal_position() -> Self {
        Self {
            entries_read: 0,
            wal_lsn: Some(0),
        }
    }

    fn tracks_wal_position(&self) -> bool {
        self.wal_lsn.is_some()
    }

    fn wal_lsn(&self) -> Option<u64> {
        self.wal_lsn
    }

    /// Moves the tracked WAL position; a no-op unless the position is tracked.
    fn set_wal_lsn(&mut self, lsn: u64) {
        if let Some(wal_lsn) = &mut self.wal_lsn {
            *wal_lsn = lsn;
        }
    }

    fn next_row(&mut self) -> Offset {
        self.entries_read += 1;
        self.current()
    }

    fn current(&self) -> Offset {
        match self.wal_lsn {
            Some(lsn) => (
                OffsetKey::Postgres,
                OffsetValue::PostgresWalPosition {
                    lsn,
                    entries_read: self.entries_read as u64,
                },
            ),
            None => (
                OffsetKey::Empty,
                OffsetValue::PostgresReadEntriesCount(self.entries_read),
            ),
        }
    }

    /// An entry without data that only moves the reader's position forward,
    /// so that the saved position doesn't depend on whether the last
    /// transaction (or the initial snapshot) had rows of the table.
    fn position_entry(&self) -> ReadResult {
        ReadResult::Data(ReaderContext::Empty, self.current())
    }
}

/// The replication slot the reader streams the changes from.
enum WalSlot {
    /// A temporary slot created by the reader and dropped by `PostgreSQL`
    /// when the connection closes. Its exported snapshot provides the initial
    /// state of the table.
    Temporary { snapshot_name: String },
    /// A slot created and managed by the user. It outlives the reader, so the
    /// reader can resume from the WAL position saved by persistence.
    External {
        name: String,
        /// The position saved by persistence, if any.
        resume_lsn: Option<u64>,
    },
}

/// How long a stopping reader waits for the rest of a transaction it has
/// started to deliver: a persisted position must never fall inside one.
const TRANSACTION_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// How often an idle reader checks whether to send its confirmed position to
/// the server. The updates themselves are throttled by the stream.
const STATUS_UPDATE_CHECK_PERIOD: Duration = Duration::from_secs(1);

#[allow(clippy::struct_excessive_bools)]
pub struct WalReader {
    runtime: TokioRuntime,
    stream: LogicalReplicationStream,
    cancel_token: CancellationToken,
    table_ctx: TableContext,
    is_append_only: bool,
    connection_string: String,
    slot: WalSlot,
    /// Whether the received changes are confirmed to `PostgreSQL` right away.
    /// With persistence, a change is confirmed only once a checkpoint covers
    /// it, see `PsqlDeferredAckWorker`.
    confirm_on_receipt: bool,
    in_transaction: bool,
    finish_after_transaction: bool,
}

#[derive(Debug)]
pub enum PgEventAfterParsing {
    SimpleChange(Box<ReadResult>),
    Truncate,
}

const MAX_SLOT_NAME_LEN: usize = 63;
const SLOT_NAME_PREFIX: &str = "pw_repl_";
const SLOT_NAME_TAG_LEN: usize = 8;

impl WalReader {
    fn new(
        settings: ReplicationSettings,
        table_ctx: TableContext,
        is_append_only: bool,
    ) -> Result<Self, ReadError> {
        let runtime = create_async_tokio_runtime()?;

        let generated_slot_name =
            Self::generate_replication_slot_name(&table_ctx.schema_name, &table_ctx.table_name);
        let is_external_slot = settings.replication_slot_name.is_some();
        let config = ReplicationStreamConfig::new(
            settings
                .replication_slot_name
                .clone()
                .unwrap_or_else(|| generated_slot_name.clone()),
            settings.publication_name.clone(),
            2,
            StreamingMode::Off,
            Duration::from_secs(10),
            Duration::from_secs(30),
            Duration::from_mins(1),
            RetryConfig::default(),
        );
        let config = if is_external_slot {
            // The slot is the user's: never create one under its name.
            config
                .with_slot_options(ReplicationSlotOptions {
                    temporary: false,
                    two_phase: false,
                    reserve_wal: false,
                    snapshot: None,
                    failover: false,
                })
                .with_existing_slot_required(true)
        } else {
            config.with_slot_options(ReplicationSlotOptions {
                temporary: true,
                two_phase: false,
                reserve_wal: false,
                snapshot: Some("export".to_string()),
                failover: false,
            })
        };
        let cancel_token = CancellationToken::new();

        let stream = runtime.block_on(async {
            let mut stream =
                LogicalReplicationStream::new(&settings.connection_string, config).await?;
            if !is_external_slot {
                stream.ensure_replication_slot().await?;
            }
            Ok::<LogicalReplicationStream, ReplicationError>(stream)
        })?;

        let slot = if let Some(name) = settings.replication_slot_name {
            warn!(
                "Streaming the changes of {}.{} from the replication slot '{name}', which is \
                 managed by the user. PostgreSQL keeps every WAL segment the slot hasn't \
                 confirmed, so a slot that is no longer consumed, for example after the \
                 pipeline is stopped for good, makes WAL accumulate on the server until its \
                 disk is full. Creating, monitoring and dropping the slot is the user's \
                 responsibility: drop it with SELECT pg_drop_replication_slot('{name}') once \
                 it is no longer needed.",
                table_ctx.schema_name, table_ctx.table_name,
            );
            WalSlot::External {
                name,
                resume_lsn: None,
            }
        } else {
            WalSlot::Temporary {
                snapshot_name: stream
                    .exported_snapshot_name()
                    .map_or(generated_slot_name, str::to_owned),
            }
        };

        Ok(Self {
            runtime,
            stream,
            cancel_token,
            table_ctx,
            is_append_only,
            connection_string: settings.connection_string,
            slot,
            confirm_on_receipt: true,
            in_transaction: false,
            finish_after_transaction: false,
        })
    }

    fn start_replication(&mut self, start_lsn: Option<u64>) -> Result<(), ReadError> {
        Ok(self.runtime.block_on(async {
            self.stream.start(start_lsn).await?;
            Ok::<(), ReplicationError>(())
        })?)
    }

    /// Exports a snapshot of the database consistent with a WAL position, for
    /// the initial read of a table whose changes come from a slot the reader
    /// doesn't own: such a slot exported no snapshot.
    ///
    /// The snapshot comes from a temporary slot created on a separate
    /// connection. It holds every transaction whose commit record lies below
    /// the slot's consistent point and none at or past it, so streaming the
    /// user's slot from that point continues it with no gap and no overlap.
    /// The snapshot stays importable while the returned connection is open;
    /// closing the connection drops the temporary slot.
    fn export_snapshot(&self) -> Result<(PgReplicationConnection, String, u64), ReplicationError> {
        let slot_name = Self::generate_replication_slot_name(
            &self.table_ctx.schema_name,
            &self.table_ctx.table_name,
        );
        self.runtime.block_on(async {
            let mut connection =
                PgReplicationConnection::connect_async(&self.connection_string).await?;
            let result = connection
                .create_replication_slot_with_options_async(
                    &slot_name,
                    SlotType::Logical,
                    Some("pgoutput"),
                    &ReplicationSlotOptions {
                        temporary: true,
                        two_phase: false,
                        reserve_wal: false,
                        snapshot: Some("export".to_string()),
                        failover: false,
                    },
                )
                .await?;
            // CREATE_REPLICATION_SLOT returns: slot_name, consistent_point,
            // snapshot_name, output_plugin.
            let consistent_point = result
                .get_value(0, 1)
                .map(|lsn| parse_lsn(&lsn))
                .transpose()?
                .ok_or(ReplicationError::SnapshotNotExported)?;
            let snapshot_name = result
                .get_value(0, 2)
                .filter(|name| !name.is_empty())
                .ok_or(ReplicationError::SnapshotNotExported)?;
            Ok((connection, snapshot_name, consistent_point))
        })
    }

    /// Fails if the user's slot has confirmed changes past `start_lsn`:
    /// `PostgreSQL` would then silently skip the changes in between.
    fn check_external_slot_position(&mut self, start_lsn: u64) -> Result<(), ReplicationError> {
        let WalSlot::External { name, .. } = &self.slot else {
            return Ok(());
        };
        let confirmed_flush_lsn = self
            .runtime
            .block_on(self.stream.slot_confirmed_flush_lsn())?;
        match confirmed_flush_lsn {
            None => Err(ReplicationError::ReplicationSlotNotFound { name: name.clone() }),
            Some(confirmed_flush_lsn) if confirmed_flush_lsn.value() > start_lsn => {
                Err(ReplicationError::ReplicationSlotAhead {
                    name: name.clone(),
                    confirmed_flush_lsn: format_lsn(confirmed_flush_lsn.value()),
                    start_lsn: format_lsn(start_lsn),
                })
            }
            Some(_) => Ok(()),
        }
    }

    fn generate_replication_slot_name(schema_name: &str, table_name: &str) -> String {
        let tag = Uuid::new_v4()
            .simple()
            .to_string()
            .chars()
            .take(SLOT_NAME_TAG_LEN)
            .collect::<String>();

        // PostgreSQL rejects replication slot names that contain
        // anything other than lower-case ASCII letters, digits, and
        // underscores (per the docs and the libpq error message:
        // ``replication slot names may only contain lower case
        // letters, numbers, and the underscore character``). Without
        // this sanitization a perfectly valid quoted table name like
        // ``"MyTable"`` or ``"my-table"`` — both accepted on every
        // other code path because identifiers are quoted — would
        // crash slot creation at pipeline start with that opaque
        // server-side message. We lowercase ASCII letters and replace
        // every other byte with ``_``; the trailing 8-char UUID tag
        // still guarantees uniqueness across collisions caused by
        // sanitization.
        let sanitize = |s: &str| {
            s.chars()
                .map(|c| match c {
                    'a'..='z' | '0'..='9' | '_' => c,
                    'A'..='Z' => c.to_ascii_lowercase(),
                    _ => '_',
                })
                .collect::<String>()
        };
        let mut base = format!("{}_{}", sanitize(schema_name), sanitize(table_name));

        let reserved = SLOT_NAME_PREFIX.len() + 1 + SLOT_NAME_TAG_LEN;
        let max_base_len = MAX_SLOT_NAME_LEN - reserved;

        // ``base`` is now ASCII-only (every char is a single byte),
        // so ``truncate`` is safe — it cannot split a UTF-8
        // codepoint. Without the sanitization above, a multi-byte
        // table_name (``テーブル``) would panic ``String::truncate``
        // on the char-boundary check whenever the byte length
        // overflowed ``max_base_len``.
        if base.len() > max_base_len {
            base.truncate(max_base_len);
        }

        format!("{SLOT_NAME_PREFIX}{base}_{tag}")
    }

    fn parse_pg_array_string(
        s: &str,
        element_type: &Type,
        field_name: &str,
    ) -> Result<Value, String> {
        let s = s.trim();
        if !s.starts_with('{') || !s.ends_with('}') {
            return Err(format!("Array not in {{...}} format: {s}"));
        }
        let inner = &s[1..s.len() - 1];

        if inner.is_empty() {
            return Ok(Value::Tuple(Arc::new([])));
        }

        let is_nested = inner.trim_start().starts_with('{');

        if is_nested {
            let inner_element_type = match element_type {
                Type::List(t) => t.as_ref(),
                other => other,
            };
            let parts = Self::split_top_level(inner);
            let items: Result<Vec<Value>, String> = parts
                .iter()
                .map(|p| Self::parse_pg_array_string(p.trim(), inner_element_type, field_name))
                .collect();
            Ok(Value::Tuple(items?.into()))
        } else {
            let parts = Self::split_top_level(inner);
            let items: Result<Vec<Value>, String> = parts
                .iter()
                .map(|p| {
                    let trimmed = p.trim();
                    if trimmed.eq_ignore_ascii_case("null") {
                        return Ok(Value::None);
                    }
                    let unquoted = if trimmed.starts_with('"') && trimmed.ends_with('"') {
                        Self::unescape_pg_string(&trimmed[1..trimmed.len() - 1])
                    } else {
                        trimmed.to_string()
                    };

                    // Bytes need special handling: parse \xdeadbeef directly
                    // without going through JsonValue::String which mangles backslashes
                    if matches!(element_type, Type::Bytes) {
                        let hex = unquoted
                            .strip_prefix("\\x")
                            .ok_or_else(|| format!("Bytes not in \\x format: {unquoted}"))?;
                        let bytes = hex::decode(hex)
                            .map_err(|e| format!("Cannot decode hex bytes '{hex}': {e}"))?;
                        return Ok(Value::Bytes(bytes.into()));
                    }

                    let json_val = JsonValue::String(unquoted);
                    Self::parse_value_from_postgres(&json_val, element_type, field_name)
                        .map_err(|e| e.to_string())
                })
                .collect();
            Ok(Value::Tuple(items?.into()))
        }
    }

    /// Unescapes a Postgres-quoted string content (after outer quotes are stripped).
    /// Handles both double-quote escaping ("") and backslash escaping (\).
    fn unescape_pg_string(s: &str) -> String {
        let mut result = String::with_capacity(s.len());
        let mut chars = s.chars().peekable();
        while let Some(ch) = chars.next() {
            match ch {
                '\\' => {
                    if let Some(next) = chars.next() {
                        result.push(next);
                    } else {
                        result.push('\\');
                    }
                }
                '"' => {
                    if chars.peek() == Some(&'"') {
                        chars.next();
                    }
                    result.push('"');
                }
                _ => result.push(ch),
            }
        }
        result
    }

    /// Splits a string by top-level commas (not inside `{}` and not inside `""`).
    fn split_top_level(s: &str) -> Vec<String> {
        let mut parts = Vec::new();
        let mut depth = 0i32;
        let mut current = String::new();
        let mut in_quotes = false;
        let mut chars = s.chars().peekable();

        while let Some(ch) = chars.next() {
            match ch {
                '"' if !in_quotes => {
                    in_quotes = true;
                    current.push(ch);
                }
                '"' if in_quotes => {
                    // Check for escaped quote: "" inside quoted string
                    if chars.peek() == Some(&'"') {
                        chars.next();
                        current.push('"');
                        current.push('"');
                    } else {
                        in_quotes = false;
                        current.push(ch);
                    }
                }
                '\\' if in_quotes => {
                    // Backslash escape — keep both the backslash and the next char as-is
                    current.push(ch);
                    if let Some(next) = chars.next() {
                        current.push(next);
                    }
                }
                '{' if !in_quotes => {
                    depth += 1;
                    current.push(ch);
                }
                '}' if !in_quotes => {
                    depth -= 1;
                    current.push(ch);
                }
                ',' if !in_quotes && depth == 0 => {
                    parts.push(current.trim().to_string());
                    current = String::new();
                }
                _ => {
                    current.push(ch);
                }
            }
        }
        if !current.trim().is_empty() {
            parts.push(current.trim().to_string());
        }
        parts
    }

    fn parse_value_from_postgres(
        json_val: &JsonValue,
        type_: &Type,
        field_name: &str,
    ) -> Result<Value, Box<ConversionError>> {
        if json_val.is_null() {
            return Ok(Value::None);
        }

        let err = |msg: String| {
            Box::new(ConversionError {
                value_repr: format!("{json_val}"),
                field_name: field_name.to_string(),
                type_: type_.clone(),
                original_error_message: msg,
            })
        };

        let s = match json_val {
            JsonValue::String(s) => s.as_str(),
            JsonValue::Bool(b) => return Ok(Value::Bool(*b)),
            JsonValue::Number(n) => return Self::parse_number(n, type_, &err),
            _other => return Err(err("Unexpected value type".to_string())),
        };

        Self::parse_value_from_str(s, type_, field_name, &err)
    }

    fn parse_number<E>(
        n: &serde_json::Number,
        type_: &Type,
        err: &E,
    ) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        if let Some(i) = n.as_i64() {
            if matches!(type_, Type::Duration) {
                return Ok(Value::Duration(
                    EngineDuration::new_with_unit(i, "us").map_err(|e| {
                        err(format!("Cannot create duration from an integer field: {e}"))
                    })?,
                ));
            }
            return Ok(Value::Int(i));
        }
        if let Some(f) = n.as_f64() {
            return Ok(Value::Float(OrderedFloat(f)));
        }
        Err(err("Failed to parse number".to_string()))
    }

    fn parse_value_from_str<E>(
        s: &str,
        type_: &Type,
        field_name: &str,
        err: &E,
    ) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        let value = match type_ {
            Type::Bool => Self::parse_bool_from_str(s, err)?,
            Type::Int => {
                let i: i64 = s
                    .parse()
                    .map_err(|e| err(format!("Cannot parse int '{s}': {e}")))?;
                Value::Int(i)
            }
            Type::Float => {
                let f: f64 = s
                    .parse()
                    .map_err(|e| err(format!("Cannot parse float '{s}': {e}")))?;
                Value::Float(OrderedFloat(f))
            }
            Type::String | Type::Any => Value::String(s.into()),
            Type::Bytes => Self::parse_bytes_from_str(s, err)?,
            Type::Pointer => parse_pathway_pointer(s)
                .map_err(|e| err(format!("Cannot parse Pointer '{s}': {e}")))?,
            Type::DateTimeNaive => Self::parse_datetime_naive(s, err)?,
            Type::DateTimeUtc => Self::parse_datetime_utc(s, err)?,
            Type::Duration => Self::parse_duration_from_str(s, err)?,
            Type::Json => {
                let json: JsonValue = serde_json::from_str(s)
                    .map_err(|e| err(format!("Cannot parse JSON '{s}': {e}")))?;
                json.into()
            }
            Type::List(element_type) => {
                return Self::parse_pg_array_string(s, element_type, field_name)
                    .map_err(|e| err(format!("Cannot parse list '{s}': {e}")));
            }
            Type::Array(_, element_type) => Self::parse_pg_array(s, element_type, field_name, err)?,
            Type::Tuple(element_types) => Self::parse_pg_tuple(s, element_types, field_name, err)?,
            Type::Optional(inner_type) => {
                let json_val = JsonValue::String(s.to_string());
                Self::parse_value_from_postgres(&json_val, inner_type, field_name)?
            }
            Type::PyObjectWrapper => Self::parse_py_object_wrapper(s, err)?,
            other @ Type::Future(_) => {
                return Err(err(format!("Unsupported type for parsing: {other}")))
            }
        };

        Ok(value)
    }

    fn parse_bool_from_str<E>(s: &str, err: &E) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        match s {
            "t" | "true" | "TRUE" | "1" => Ok(Value::Bool(true)),
            "f" | "false" | "FALSE" | "0" => Ok(Value::Bool(false)),
            _ => Err(err(format!("Cannot parse bool: {s}"))),
        }
    }

    fn parse_bytes_from_str<E>(s: &str, err: &E) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        let hex = s
            .strip_prefix("\\x")
            .ok_or_else(|| err(format!("Bytes not in \\x format: {s}")))?;
        let bytes =
            hex::decode(hex).map_err(|e| err(format!("Cannot decode hex bytes '{hex}': {e}")))?;
        Ok(Value::Bytes(bytes.into()))
    }

    fn parse_datetime_naive<E>(s: &str, err: &E) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        // Full timestamp
        if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
            return DateTimeNaive::try_from(dt)
                .map(Value::DateTimeNaive)
                .map_err(|e| err(format!("DateTime out of range '{s}': {e}")));
        }
        // Date-only (e.g. from DATE column in WAL streaming)
        if let Ok(d) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
            let dt = d
                .and_hms_opt(0, 0, 0)
                .ok_or_else(|| err("invalid time".to_string()))?;
            return DateTimeNaive::try_from(dt)
                .map(Value::DateTimeNaive)
                .map_err(|e| err(format!("DateTime out of range '{s}': {e}")));
        }
        Err(err(format!(
            "Cannot parse DateTimeNaive '{s}': premature end of input"
        )))
    }

    fn parse_datetime_utc<E>(s: &str, err: &E) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        let dt = chrono::DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z")
            .map_err(|e| err(format!("Cannot parse DateTimeUtc '{s}': {e}")))?;
        DateTimeUtc::try_from(dt.to_utc())
            .map(Value::DateTimeUtc)
            .map_err(|e| err(format!("DateTime out of range '{s}': {e}")))
    }

    fn parse_duration_from_str<E>(s: &str, err: &E) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        let d = s
            .parse::<i64>()
            .map_err(|e| format!("{e}"))
            .and_then(|us| EngineDuration::new_with_unit(us, "us").map_err(|e| format!("{e}")))
            .or_else(|_| Self::parse_postgres_interval(s))
            .map_err(|e| err(format!("Cannot parse Duration '{s}': {e}")))?;
        Ok(Value::Duration(d))
    }

    fn parse_py_object_wrapper<E>(s: &str, err: &E) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        let hex_str = s
            .strip_prefix("\\x")
            .ok_or_else(|| err(format!("PyObjectWrapper (Bytea) not in \\x format: {s}")))?;
        let raw_bytes = hex::decode(hex_str)
            .map_err(|e| err(format!("Cannot decode hex for PyObjectWrapper: {e}")))?;
        Self::py_object_wrapper_from_bincode(&raw_bytes, err)
    }

    fn py_object_wrapper_from_bincode<E>(
        raw_bytes: &[u8],
        err: &E,
    ) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        let value: Value = bincode::deserialize(raw_bytes)
            .map_err(|e| err(format!("Bincode deserialization failed: {e}")))?;
        match value {
            Value::PyObjectWrapper(wrapper) => Ok(Value::PyObjectWrapper(wrapper)),
            other => Err(err(format!(
                "Expected PyObjectWrapper after bincode, got: {other:?}"
            ))),
        }
    }

    fn parse_pg_array<E>(
        s: &str,
        element_type: &Type,
        field_name: &str,
        err: &E,
    ) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        let inner = s
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .ok_or_else(|| err(format!("Array not in {{...}} format: {s}")))?;

        if inner.is_empty() {
            return match element_type {
                Type::Int => Ok(ArrayD::from_elem(ndarray::IxDyn(&[0]), 0i64).into()),
                Type::Float => Ok(ArrayD::from_elem(ndarray::IxDyn(&[0]), 0f64).into()),
                _ => Ok(Value::Tuple(Arc::new([]))),
            };
        }

        match element_type {
            Type::Int => {
                let (elems, shape) = Self::parse_nested_array(s, &|p| {
                    p.trim().parse::<i64>().map_err(|e| format!("{e}"))
                })
                .map_err(|e| err(format!("Cannot parse int array '{s}': {e}")))?;
                let arr = ArrayD::from_shape_vec(ndarray::IxDyn(&shape), elems)
                    .map_err(|e| err(format!("Cannot build int array: {e}")))?;
                Ok(arr.into())
            }
            Type::Float => {
                let (elems, shape) = Self::parse_nested_array(s, &|p| {
                    p.trim().parse::<f64>().map_err(|e| format!("{e}"))
                })
                .map_err(|e| err(format!("Cannot parse float array '{s}': {e}")))?;
                let arr = ArrayD::from_shape_vec(ndarray::IxDyn(&shape), elems)
                    .map_err(|e| err(format!("Cannot build float array: {e}")))?;
                Ok(arr.into())
            }
            other_type => {
                let parts = Self::split_top_level(inner);
                let items = parts
                    .iter()
                    .map(|p| {
                        let trimmed = p.trim();
                        if trimmed.eq_ignore_ascii_case("null") {
                            return Ok(Value::None);
                        }
                        let unquoted = if trimmed.starts_with('"') && trimmed.ends_with('"') {
                            &trimmed[1..trimmed.len() - 1]
                        } else {
                            trimmed
                        };
                        let element_json = JsonValue::String(unquoted.to_string());
                        Self::parse_value_from_postgres(&element_json, other_type, field_name)
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| {
                        err(format!(
                            "Cannot parse array of '{other_type}' from '{s}': {e}"
                        ))
                    })?;
                Ok(Value::Tuple(items.into()))
            }
        }
    }

    fn parse_nested_array<T, F>(s: &str, parse_elem: &F) -> Result<(Vec<T>, Vec<usize>), String>
    where
        F: Fn(&str) -> Result<T, String>,
    {
        if s.starts_with('{') {
            let inner = s
                .strip_prefix('{')
                .and_then(|s| s.strip_suffix('}'))
                .ok_or_else(|| format!("Expected {{...}}, got: {s}"))?;

            if inner.is_empty() {
                return Ok((vec![], vec![0]));
            }

            let parts = Self::split_top_level(inner);
            let mut all_elems = vec![];
            let mut inner_shape: Option<Vec<usize>> = None;

            for part in &parts {
                let (elems, shape) = Self::parse_nested_array(part.trim(), parse_elem)?;
                if let Some(ref expected) = inner_shape {
                    if *expected != shape {
                        return Err("Inconsistent sub-array shapes".to_string());
                    }
                } else {
                    inner_shape = Some(shape);
                }
                all_elems.extend(elems);
            }

            let mut full_shape = vec![parts.len()];
            if let Some(ref sub) = inner_shape {
                full_shape.extend_from_slice(sub);
            }

            Ok((all_elems, full_shape))
        } else {
            let v = parse_elem(s.trim())?;
            Ok((vec![v], vec![]))
        }
    }

    fn parse_pg_tuple<E>(
        s: &str,
        element_types: &[Type],
        field_name: &str,
        err: &E,
    ) -> Result<Value, Box<ConversionError>>
    where
        E: Fn(String) -> Box<ConversionError>,
    {
        let s_trimmed = s.trim();
        if !(s_trimmed.len() >= 2 && s_trimmed.starts_with('{') && s_trimmed.ends_with('}')) {
            return Err(err(format!(
                "Invalid Postgres tuple format (expected {{...}}): {s}"
            )));
        }

        let inner = &s_trimmed[1..s_trimmed.len() - 1];
        if inner.is_empty() && element_types.is_empty() {
            return Ok(Value::Tuple(Arc::new([])));
        }

        let parts = Self::split_top_level(inner);
        if parts.len() != element_types.len() {
            return Err(err(format!(
                "Tuple length mismatch: expected {}, got {}",
                element_types.len(),
                parts.len()
            )));
        }

        let items = parts
            .iter()
            .zip(element_types.iter())
            .map(|(p, t)| {
                let item_trimmed = p.trim();
                if item_trimmed.eq_ignore_ascii_case("null") {
                    return Ok(Value::None);
                }
                let unquoted = if item_trimmed.starts_with('"') && item_trimmed.ends_with('"') {
                    Self::unescape_pg_string(&item_trimmed[1..item_trimmed.len() - 1])
                } else {
                    item_trimmed.to_string()
                };
                let element_json = JsonValue::String(unquoted);
                Self::parse_value_from_postgres(&element_json, t, field_name)
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Value::Tuple(items.into()))
    }

    fn parse_postgres_interval(s: &str) -> Result<EngineDuration, String> {
        let mut total_nanos: i64 = 0;
        let mut remaining = s;

        while !remaining.is_empty() {
            remaining = remaining.trim();
            if remaining.is_empty() {
                break;
            }

            if remaining.contains(':') {
                let time_part = remaining.split_whitespace().next().unwrap_or(remaining);

                // Strip timezone offset if present: "12:30:00+02:00" or "12:30:00-05:30"
                let (time_part_no_tz, offset_nanos) = if let Some(sign_pos) =
                    time_part.find(['+', '-']).filter(|&i| i > 0)
                // skip leading minus for negative times
                {
                    let (t, tz) = time_part.split_at(sign_pos);
                    let sign: i64 = if tz.starts_with('+') { -1 } else { 1 };
                    let tz_parts: Vec<&str> = tz[1..].split(':').collect();
                    let tz_hours: i64 = tz_parts.first().and_then(|s| s.parse().ok()).unwrap_or(0);
                    let tz_mins: i64 = tz_parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(0);
                    let offset = sign * (tz_hours * 3_600 + tz_mins * 60) * 1_000_000_000;
                    (t, offset)
                } else {
                    (time_part, 0)
                };

                let parts: Vec<&str> = time_part_no_tz.split(':').collect();
                if parts.len() == 3 {
                    // PostgreSQL's default ``intervalstyle = 'postgres'``
                    // output attaches a leading ``-`` to the *hours*
                    // field alone when the whole time-of-day component
                    // is negative — e.g. ``-1.5 hours`` is printed as
                    // ``-01:30:00``, not ``-01:-30:-00``. A naive parse
                    // (hours = -1, minutes = 30, seconds = 0) would
                    // wrongly yield -30 minutes; propagate the sign
                    // across all three fields instead.
                    let is_negative = parts[0].trim_start().starts_with('-');
                    let hours_abs_str = if is_negative {
                        parts[0].trim_start().trim_start_matches('-')
                    } else {
                        parts[0]
                    };
                    let hours: i64 = hours_abs_str
                        .parse()
                        .map_err(|e| format!("Cannot parse hours in '{s}': {e}"))?;
                    let minutes: i64 = parts[1]
                        .parse()
                        .map_err(|e| format!("Cannot parse minutes in '{s}': {e}"))?;
                    let (secs, nanos) = if let Some((sec_str, frac_str)) = parts[2].split_once('.')
                    {
                        let secs: i64 = sec_str
                            .parse()
                            .map_err(|e| format!("Cannot parse seconds in '{s}': {e}"))?;
                        let frac_padded = format!("{frac_str:0<9}");
                        let nanos: i64 = frac_padded[..9]
                            .parse()
                            .map_err(|e| format!("Cannot parse nanoseconds in '{s}': {e}"))?;
                        (secs, nanos)
                    } else {
                        let secs: i64 = parts[2]
                            .parse()
                            .map_err(|e| format!("Cannot parse seconds in '{s}': {e}"))?;
                        (secs, 0)
                    };
                    let sign: i64 = if is_negative { -1 } else { 1 };
                    total_nanos += sign
                        * ((hours * 3_600 + minutes * 60 + secs) * 1_000_000_000 + nanos)
                        + offset_nanos;
                    remaining = &remaining[time_part.len()..];
                    continue;
                }
            }

            let mut parts = remaining.splitn(2, char::is_whitespace);
            let number_str = parts.next().unwrap_or("");
            remaining = parts.next().unwrap_or("").trim();

            let number: i64 = number_str.parse().map_err(|e| {
                format!("Cannot parse number '{number_str}' in interval '{s}': {e}")
            })?;

            let mut unit_parts = remaining.splitn(2, char::is_whitespace);
            let unit = unit_parts.next().unwrap_or("");
            remaining = unit_parts.next().unwrap_or("");

            let nanos_per_unit: i64 = match unit {
                "year" | "years" => 365 * 24 * 3_600 * 1_000_000_000,
                "mon" | "mons" | "month" | "months" => 30 * 24 * 3_600 * 1_000_000_000,
                "week" | "weeks" => 7 * 24 * 3_600 * 1_000_000_000,
                "day" | "days" => 24 * 3_600 * 1_000_000_000,
                "hour" | "hours" => 3_600 * 1_000_000_000,
                "minute" | "minutes" | "min" | "mins" => 60 * 1_000_000_000,
                "second" | "seconds" | "sec" | "secs" => 1_000_000_000,
                "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" => 1_000_000,
                "microsecond" | "microseconds" | "us" | "usec" | "usecs" => 1_000,
                other => return Err(format!("Unknown interval unit '{other}' in '{s}'")),
            };
            total_nanos += number * nanos_per_unit;
        }

        Ok(EngineDuration::new(total_nanos))
    }

    fn parse_value_from_column_value(
        column_value: &ColumnValue,
        type_: &Type,
        field_name: &str,
    ) -> Result<Value, Box<ConversionError>> {
        match column_value {
            ColumnValue::Null => Ok(Value::None),
            ColumnValue::Text(_) => {
                let s = column_value.as_str().unwrap_or_default();
                let err = |msg: String| {
                    Box::new(ConversionError {
                        value_repr: s.to_string(),
                        field_name: field_name.to_string(),
                        type_: type_.clone(),
                        original_error_message: msg,
                    })
                };
                Self::parse_value_from_str(s, type_, field_name, &err)
            }
            ColumnValue::Binary(bytes) => {
                let err = |msg: String| {
                    Box::new(ConversionError {
                        value_repr: format!("<{} binary bytes>", bytes.len()),
                        field_name: field_name.to_string(),
                        type_: type_.clone(),
                        original_error_message: msg,
                    })
                };
                match type_ {
                    Type::Bytes => Ok(Value::Bytes(bytes.as_ref().into())),
                    Type::PyObjectWrapper => {
                        Self::py_object_wrapper_from_bincode(bytes.as_ref(), &err)
                    }
                    other => Err(err(format!(
                        "Cannot convert binary column data into type: {other}"
                    ))),
                }
            }
        }
    }

    fn parse_values_from_event(
        event_type: DataEventType,
        raw: &RowData,
        table_ctx: &TableContext,
    ) -> ReaderContext {
        let values_map: ValuesMap = table_ctx
            .value_fields
            .iter()
            .map(|field| {
                let result = match raw.get(&field.name) {
                    Some(cv) => Self::parse_value_from_column_value(cv, &field.type_, &field.name),
                    None => Ok(Value::None),
                };
                (field.name.clone(), result)
            })
            .collect::<HashMap<_, _>>()
            .into();

        let key = table_ctx.key_field_names.as_deref().map(|key_names| {
            key_names
                .iter()
                .map(|name| {
                    values_map
                        .get(name)
                        .and_then(|r| r.as_ref().ok())
                        .cloned()
                        .unwrap_or(Value::None)
                })
                .collect::<Vec<Value>>()
        });

        ReaderContext::Diff((event_type, key, values_map))
    }

    /// Closes the data delivered so far and, when the position is tracked,
    /// saves `lsn` as the one to resume from.
    fn advance_to(lsn: u64, offsets: &mut OffsetTracker) -> Vec<PgEventAfterParsing> {
        let mut result = Vec::with_capacity(2);
        if offsets.tracks_wal_position() {
            offsets.set_wal_lsn(lsn);
            result.push(PgEventAfterParsing::SimpleChange(Box::new(
                offsets.position_entry(),
            )));
        }
        result.push(PgEventAfterParsing::SimpleChange(Box::new(
            ReadResult::FinishedSource {
                commit_possibility: CommitPossibility::Possible,
            },
        )));
        result
    }

    /// Moves the position forward while the table is idle and the rest of
    /// the database is written. Since `PostgreSQL` 15, transactions that don't
    /// touch the published tables aren't sent at all, so without this the
    /// slot would stay at the last change of the table and keep the WAL from
    /// being recycled.
    ///
    /// The position the server reports between transactions is safe to
    /// confirm: every transaction committed below it has already been
    /// delivered, and one still open across it commits above it.
    fn on_idle(
        stream: &LogicalReplicationStream,
        in_transaction: bool,
        confirm_on_receipt: bool,
        offsets: &mut OffsetTracker,
    ) -> Option<Vec<PgEventAfterParsing>> {
        if in_transaction {
            return None;
        }
        let server_lsn = stream.current_lsn();
        if confirm_on_receipt {
            stream.shared_lsn_feedback.update_applied_lsn(server_lsn);
        }
        // With the position tracked, it is confirmed only once a checkpoint
        // covers it: pass it on as an entry without data.
        if offsets.wal_lsn().is_some_and(|lsn| server_lsn > lsn) {
            return Some(Self::advance_to(server_lsn, offsets));
        }
        None
    }

    fn parse_incoming_event(
        table_ctx: &TableContext,
        is_append_only: bool,
        event: ChangeEvent,
        offsets: &mut OffsetTracker,
    ) -> Result<Vec<PgEventAfterParsing>, ReplicationError> {
        let event_type = if matches!(event.event_type, EventType::Delete { .. }) {
            DataEventType::Delete
        } else {
            DataEventType::Insert
        };

        if is_append_only
            && matches!(
                event.event_type,
                EventType::Truncate { .. } | EventType::Update { .. } | EventType::Delete { .. }
            )
        {
            return Err(ReplicationError::AppendOnlyNotRespected(Box::new(event)));
        }

        Ok(match event.event_type {
            EventType::Begin {
                transaction_id,
                final_lsn,
                ..
            } => {
                // The rows of the transaction carry the position of its commit
                // record: resuming from there delivers the transaction again,
                // so a position saved in the middle of it loses nothing.
                offsets.set_wal_lsn(final_lsn.value());
                vec![PgEventAfterParsing::SimpleChange(Box::new(
                    ReadResult::NewSource(PostgresMetadata::new(Some(transaction_id)).into()),
                ))]
            }
            // Past the commit record: resuming from there skips the
            // transaction, which has been delivered in full.
            EventType::Commit { end_lsn, .. } => Self::advance_to(end_lsn.value(), offsets),
            EventType::Truncate {
                tables: tables_from_event,
                ..
            } => {
                let expected_full_name =
                    format!("{}.{}", table_ctx.schema_name, table_ctx.table_name);
                let has_target_table = tables_from_event.iter().any(|t| **t == *expected_full_name);
                if !has_target_table {
                    return Ok(Vec::new());
                }
                vec![PgEventAfterParsing::Truncate]
            }
            EventType::Update {
                schema: schema_from_event,
                table: table_from_event,
                old_data,
                new_data,
                ..
            } => {
                if *table_from_event != *table_ctx.table_name
                    || *schema_from_event != *table_ctx.schema_name
                {
                    return Ok(Vec::new());
                }
                let mut result = Vec::with_capacity(2);
                if let Some(old_data) = old_data {
                    result.push(PgEventAfterParsing::SimpleChange(Box::new(
                        ReadResult::Data(
                            Self::parse_values_from_event(
                                DataEventType::Delete,
                                &old_data,
                                table_ctx,
                            ),
                            offsets.next_row(),
                        ),
                    )));
                }
                result.push(PgEventAfterParsing::SimpleChange(Box::new(
                    ReadResult::Data(
                        Self::parse_values_from_event(DataEventType::Insert, &new_data, table_ctx),
                        offsets.next_row(),
                    ),
                )));
                result
            }
            EventType::Insert {
                table: table_from_event,
                data,
                schema: schema_from_event,
                ..
            }
            | EventType::Delete {
                table: table_from_event,
                old_data: data,
                schema: schema_from_event,
                ..
            } => {
                if *table_from_event != *table_ctx.table_name
                    || *schema_from_event != *table_ctx.schema_name
                {
                    return Ok(Vec::new());
                }
                let ctx = Self::parse_values_from_event(event_type, &data, table_ctx);
                vec![PgEventAfterParsing::SimpleChange(Box::new(
                    ReadResult::Data(ctx, offsets.next_row()),
                ))]
            }
            _ => Vec::new(),
        })
    }

    fn get_next_records(
        &mut self,
        offsets: &mut OffsetTracker,
    ) -> Result<Vec<PgEventAfterParsing>, ReadError> {
        let finished = || {
            Ok(vec![PgEventAfterParsing::SimpleChange(Box::new(
                ReadResult::Finished,
            ))])
        };
        if self.finish_after_transaction && !self.in_transaction {
            return finished();
        }
        let table_ctx = &self.table_ctx;
        let is_append_only = self.is_append_only;
        // Never cancelled: reads the rest of a started transaction on stop.
        let drain_token = CancellationToken::new();
        self.runtime.block_on(async {
            loop {
                // A disconnected session isn't reconnected here: a temporary
                // slot is lost with its retained WAL, and the SDK's automatic
                // reconnect could recreate it at a newer LSN, silently skipping
                // changes. Surface the failure so a restart takes a fresh
                // consistent snapshot, or, with a slot managed by the user,
                // continues from the persisted position.
                let next_event = if self.finish_after_transaction {
                    if let Ok(next_event) = tokio::time::timeout(
                        TRANSACTION_DRAIN_TIMEOUT,
                        self.stream.next_event(&drain_token),
                    )
                    .await
                    {
                        next_event
                    } else {
                        warn!(
                            "The rest of the transaction didn't arrive within {} s, \
                             stopping in the middle of it",
                            TRANSACTION_DRAIN_TIMEOUT.as_secs()
                        );
                        return finished();
                    }
                } else {
                    // The replication stream sends the confirmed position to
                    // the server only while it is read, and then only now and
                    // then: wake up regularly to send it, so that positions
                    // confirmed by checkpoints reach the server even when the
                    // table is idle. Dropping a pending read is safe.
                    self.stream.maybe_send_feedback().await;
                    if let Ok(next_event) = tokio::time::timeout(
                        STATUS_UPDATE_CHECK_PERIOD,
                        self.stream.next_event(&self.cancel_token),
                    )
                    .await
                    {
                        next_event
                    } else {
                        if let Some(events) = Self::on_idle(
                            &self.stream,
                            self.in_transaction,
                            self.confirm_on_receipt,
                            offsets,
                        ) {
                            return Ok(events);
                        }
                        continue;
                    }
                };
                match next_event {
                    Ok(event) => {
                        if self.confirm_on_receipt {
                            self.stream
                                .shared_lsn_feedback
                                .update_applied_lsn(event.lsn.value());
                        }
                        match event.event_type {
                            EventType::Begin { .. } => self.in_transaction = true,
                            EventType::Commit { .. } => self.in_transaction = false,
                            _ => {}
                        }
                        let parsed_events =
                            Self::parse_incoming_event(table_ctx, is_append_only, event, offsets)?;
                        if !parsed_events.is_empty() {
                            return Ok(parsed_events);
                        }
                    }
                    Err(e @ pg_walstream::ReplicationError::Cancelled(_)) => {
                        // Only explicit cancellation is a graceful end of stream.
                        if self.cancel_token.is_cancelled() {
                            if self.in_transaction && offsets.tracks_wal_position() {
                                // The position saved on stop must not fall
                                // inside a transaction: deliver the rest of it
                                // first. It is already decoded, so it follows
                                // right away.
                                self.finish_after_transaction = true;
                                continue;
                            }
                            info!("Cancelled, shutting down gracefully");
                            return finished();
                        }
                        return Err(PostgresError::Replication(ReplicationError::from(e)).into());
                    }
                    Err(e) => {
                        return Err(PostgresError::Replication(ReplicationError::from(e)).into())
                    }
                }
            }
        })
    }
}

pub struct ReplicationSettings {
    pub connection_string: String,
    pub publication_name: String,
    /// A logical replication slot created and managed by the user. Without
    /// it, the reader creates a temporary slot of its own.
    pub replication_slot_name: Option<String>,
}

pub struct PsqlReader {
    client: PsqlClient,
    table_ctx: TableContext,
    prepared_records: Vec<ReadResult>,
    wal_reader: Option<WalReader>,
    collection_keys: HashSet<Option<Vec<Value>>>,
    is_initialized: bool,
    offsets: OffsetTracker,
    stop: StopSignal,
}

/// `PostgreSQL` built-in scalar types that neither the reader's
/// ``FromSql`` nor the writer's ``ToSql`` has a dedicated branch for.
/// These would otherwise pass the permissive "custom or array" fallback
/// of ``is_pathway_type_compatible_with_pg_udt`` (because the
/// ``udt_name`` is not in the known-supported list), then fail
/// silently at runtime: the reader drops the row with a logged
/// warning and the writer panics the worker with
/// ``error serializing parameter N``. Listing them here turns the
/// failure into a clean preflight ``ColumnTypeMismatch``.
///
/// Extend this list conservatively — a genuinely user-defined type
/// (enum, domain, composite) also surfaces with an unfamiliar
/// ``udt_name``, so we must *not* reject every unknown name.
const KNOWN_UNSUPPORTED_PG_UDTS: &[&str] = &[
    // currency & bit strings
    "money",
    "bit",
    "varbit",
    // full-text search
    "tsvector",
    "tsquery",
    // XML
    "xml",
    // geometric
    "point",
    "line",
    "lseg",
    "box",
    "path",
    "polygon",
    "circle",
    // range / multirange
    "int4range",
    "int8range",
    "numrange",
    "tsrange",
    "tstzrange",
    "daterange",
    "int4multirange",
    "int8multirange",
    "nummultirange",
    "tsmultirange",
    "tstzmultirange",
    "datemultirange",
    // miscellaneous built-ins without a Pathway mapping
    "jsonpath",
    "pg_lsn",
    "txid_snapshot",
    "xid",
    "xid8",
    "cid",
    "tid",
    "aclitem",
    "refcursor",
    // object identifier aliases
    "regproc",
    "regprocedure",
    "regoper",
    "regoperator",
    "regclass",
    "regcollation",
    "regtype",
    "regrole",
    "regnamespace",
    "regconfig",
    "regdictionary",
];

/// Direction of the data flow. Some Pathway↔Postgres type pairings
/// are legal only on one side — e.g. the reader has a dedicated
/// NUMERIC→f64 branch but the writer has no f64→NUMERIC serializer,
/// so the *same* ``(pw.Float, numeric)`` pair must be accepted when
/// reading and rejected when writing.
#[derive(Clone, Copy, Debug)]
pub enum CompatDirection {
    Read,
    Write,
}

/// Tests whether the `PostgreSQL` column with `udt_name = actual_udt`
/// can legitimately be parsed into the Pathway `declared` type.
/// Used by both the reader preflight (to reject a Pathway schema
/// that lies about column types) and the writer preflight (to
/// reject an `INSERT` whose serialization would fail at flush
/// because the destination column is of an incompatible type).
///
/// Mirror of the read-side mapping described in `370.postgres.rst`.
/// This is a scalar-only check — container types (ARRAY, custom
/// DOMAIN / ENUM / extensions like `pgvector`) fall through to
/// `permissive = true` because the runtime `ToSql` / `FromSql`
/// impls validate them and enumerating every element shape here
/// would be brittle.
fn is_pathway_type_compatible_with_pg_udt(
    declared: &Type,
    actual_udt: &str,
    direction: CompatDirection,
) -> bool {
    // Explicitly reject known-unsupported built-ins. Without this
    // early return, the permissive fallback below would let them
    // pass preflight because their udt_name is not in the
    // known-supported list, and the runtime parser would then drop
    // rows silently (reader) or panic the worker (writer).
    if KNOWN_UNSUPPORTED_PG_UDTS.contains(&actual_udt) {
        return false;
    }
    // When the destination is a PostgreSQL array (``_int4`` →
    // ``int4[]``), validate that the *leaf* element types line up.
    // Without this, a ``list[str]`` against a ``BIGINT[]`` passes
    // preflight and fails at flush with a bare "cannot convert
    // value of type 'string' to Postgres type int8" per element.
    // PG keeps a single ``_T`` udt regardless of nesting depth, so
    // peel off every List/Array/homogeneous-Tuple layer on the
    // declared side and compare the leaf to ``T``.
    if let Some(elem_udt) = actual_udt.strip_prefix('_') {
        let mut leaf = declared.unoptionalize().clone();
        let mut is_container = false;
        loop {
            let next = match &leaf {
                Type::List(inner) | Type::Array(_, inner) => {
                    is_container = true;
                    inner.as_ref().clone()
                }
                Type::Tuple(fields)
                    if !fields.is_empty() && fields.iter().all(|f| f == &fields[0]) =>
                {
                    is_container = true;
                    fields[0].clone()
                }
                _ => break,
            };
            leaf = next.unoptionalize().clone();
        }
        if is_container {
            // Rely on the scalar matcher (below, after the
            // custom/array gate) to decide whether ``leaf`` is
            // serializable into ``elem_udt``.
            return is_pathway_type_compatible_with_pg_udt(&leaf, elem_udt, direction);
        }
        // Declared is a scalar against an array column: fall through
        // to the scalar match, which rejects any scalar pathway type
        // against an underscore-prefixed UDT via the default arm.
    }
    // Arrays (both built-in like `_int4` and pgvector's `vector`/`halfvec`)
    // and any non-standard udt_name (custom domains / enums) are
    // permitted unconditionally — the runtime parser validates them.
    // PostGIS ``geometry`` / ``geography`` are the exception among the
    // extension types: only ``str`` can be serialized into them, so they
    // go through the per-type match below like the built-ins.
    let looks_like_custom_or_array = actual_udt.starts_with('_')
        || matches!(actual_udt, "vector" | "halfvec")
        || !matches!(
            actual_udt,
            "geometry"
                | "geography"
                | "bool"
                | "int2"
                | "int4"
                | "int8"
                | "oid"
                | "float4"
                | "float8"
                | "numeric"
                | "text"
                | "varchar"
                | "bpchar"
                | "name"
                | "uuid"
                | "inet"
                | "cidr"
                | "macaddr"
                | "macaddr8"
                | "bytea"
                | "json"
                | "jsonb"
                | "timestamp"
                | "timestamptz"
                | "date"
                | "time"
                | "timetz"
                | "interval"
        );
    if looks_like_custom_or_array {
        return true;
    }
    let is_read = matches!(direction, CompatDirection::Read);
    match declared.unoptionalize() {
        Type::Bool => actual_udt == "bool",
        // `oid` reads cleanly into an i64 (we widen 32-bit OID → 64-bit
        // signed), but no ``try_forward`` arm on the write side
        // accepts ``Type::OID`` for ``i64``/``i32``/``i16``/``i8``
        // (rust-postgres routes OID exclusively through ``u32``).
        // Allow it on read only.
        Type::Int => {
            let base = matches!(actual_udt, "int2" | "int4" | "int8");
            base || (is_read && actual_udt == "oid")
        }
        // Reader decodes NUMERIC into f64 via our own digit-array
        // parser; rust-postgres' ``<f64 as ToSql>::accepts`` rejects
        // NUMERIC, and we have no f64→NUMERIC serializer, so writing
        // silently corrupted messages. Reject the write preflight.
        Type::Float => {
            let base = matches!(actual_udt, "float4" | "float8");
            base || (is_read && actual_udt == "numeric")
        }
        Type::String => matches!(
            actual_udt,
            "text"
                | "varchar"
                | "bpchar"
                | "name"
                | "uuid"
                | "inet"
                | "cidr"
                | "macaddr"
                | "macaddr8"
                | "geometry"
                | "geography"
        ),
        Type::Pointer => actual_udt == "text",
        Type::Bytes | Type::PyObjectWrapper => actual_udt == "bytea",
        Type::Json => matches!(actual_udt, "json" | "jsonb"),
        Type::DateTimeNaive => matches!(actual_udt, "timestamp" | "date"),
        Type::DateTimeUtc => actual_udt == "timestamptz",
        // ``time`` / ``timetz`` both reach the reader via a dedicated
        // binary branch. The writer only encodes INTERVAL and TIME —
        // TIMETZ would need a session-offset parameter we don't carry
        // on ``Value::Duration``, so reject it on writes.
        Type::Duration => {
            let base = matches!(actual_udt, "int2" | "int4" | "int8" | "interval" | "time");
            base || (is_read && matches!(actual_udt, "oid" | "timetz"))
        }
        Type::List(_) | Type::Tuple(_) | Type::Array(_, _) => false,
        // `unoptionalize()` strips the outer Optional; Pathway
        // doesn't allow nested Optional, so the Optional arm is
        // never reached in practice but must be covered
        // exhaustively.
        Type::Any | Type::Future(_) | Type::Optional(_) => true,
    }
}

fn ensure_schema_exists(client: &mut PsqlClient, schema: &str) -> Result<(), ReplicationError> {
    let schema_rows = client.query("SELECT 1 FROM pg_namespace WHERE nspname = $1", &[&schema])?;
    if schema_rows.is_empty() {
        return Err(ReplicationError::ReaderSchemaDoesNotExist {
            schema: schema.to_string(),
        });
    }
    Ok(())
}

/// The columns of the table's primary key, in the key's order; empty when
/// the table has none.
fn select_primary_key(
    client: &mut PsqlClient,
    schema: &str,
    table: &str,
) -> Result<Vec<String>, ReplicationError> {
    let pk_query = "
        SELECT kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
        AND tc.table_schema    = kcu.table_schema
        AND tc.table_name      = kcu.table_name
        WHERE tc.constraint_type = 'PRIMARY KEY'
        AND tc.table_schema = $1
        AND tc.table_name   = $2
        ORDER BY kcu.ordinal_position
    ";
    let pk_rows = client.query(pk_query, &[&schema, &table])?;
    Ok(pk_rows.iter().map(|r| r.get::<_, String>(0)).collect())
}

/// A PostgreSQL type as the schema deduction sees it: its name and its
/// `pg_type.typtype` kind (`b` for base types, `e` for enums, ...), with
/// any `DOMAIN` already resolved to its base type.
#[derive(Debug, Clone, Copy)]
struct CatalogType<'a> {
    name: &'a str,
    kind: &'a str,
}

/// The Pathway type the reader produces for a scalar PostgreSQL type, as
/// documented in the read-side type conversion table. `None` when the reader
/// has no mapping for it.
fn deduced_scalar_type(column_type: CatalogType) -> Option<Type> {
    if column_type.kind == "e" {
        // ENUM labels are read as their raw strings.
        return Some(Type::String);
    }
    let type_ = match column_type.name {
        "bool" => Type::Bool,
        "int2" | "int4" | "int8" | "oid" => Type::Int,
        "float4" | "float8" | "numeric" => Type::Float,
        "text" | "varchar" | "bpchar" | "name" | "uuid" | "inet" | "cidr" | "macaddr"
        | "macaddr8" | "geometry" | "geography" | "citext" | "ltree" | "lquery" | "ltxtquery" => {
            Type::String
        }
        "bytea" => Type::Bytes,
        "json" | "jsonb" => Type::Json,
        "timestamp" | "date" => Type::DateTimeNaive,
        "timestamptz" => Type::DateTimeUtc,
        "time" | "timetz" | "interval" => Type::Duration,
        "vector" | "halfvec" => Type::Array(Some(1), Type::Float.into()),
        _ => return None,
    };
    Some(type_)
}

/// The Pathway type deduced for a column. `element` is the element type when
/// the column is an array, and `ndims` the number of dimensions the column
/// was declared with. PostgreSQL doesn't enforce the declared dimensions, but
/// they are the best available guess: a multidimensional array is read as
/// nested lists. Array elements may always be `NULL`.
///
/// A type the reader is known to reject is an error. Any other type without
/// a mapping (e.g. one coming from an extension) is deduced as `Any`, so
/// that a single exotic column doesn't prevent the deduction.
fn deduced_column_type(
    column_type: CatalogType,
    element: Option<CatalogType>,
    ndims: i32,
    nullable: bool,
) -> Result<Type, ()> {
    let deduced = if let Some(element) = element {
        if KNOWN_UNSUPPORTED_PG_UDTS.contains(&element.name) {
            return Err(());
        }
        deduced_scalar_type(element).map(|element_type| {
            let mut type_ = Type::List(Type::Optional(element_type.into()).into());
            for _ in 1..ndims.max(1) {
                type_ = Type::List(type_.into());
            }
            type_
        })
    } else {
        if KNOWN_UNSUPPORTED_PG_UDTS.contains(&column_type.name) {
            return Err(());
        }
        deduced_scalar_type(column_type)
    };
    Ok(match deduced {
        Some(type_) if nullable => Type::Optional(type_.into()),
        Some(type_) => type_,
        None => Type::Any,
    })
}

/// Deduces the columns of a table from the PostgreSQL catalog: the
/// PostgreSQL half of `schema=None` in `pw.io.postgres.read`. The types
/// follow the reader's own type conversion, so the deduced schema is exactly
/// what the reader can parse; the columns of the table's primary key are
/// marked as such.
pub fn explore_schema(
    client: &mut PsqlClient,
    schema_name: &str,
    table_name: &str,
) -> Result<Vec<ExploredField>, ReplicationError> {
    ensure_schema_exists(client, schema_name)?;
    // `pg_catalog` rather than `information_schema`: the latter has neither
    // the type kinds (needed for enums), nor the element types of arrays,
    // nor the declared array dimensions. A DOMAIN is replaced by its base
    // type, which is what the reader receives on the wire. Every column is
    // cast to a fixed type: the catalog column types differ between the
    // PostgreSQL versions (e.g. `attndims` is `int2` since PostgreSQL 16).
    let columns_query = "
        SELECT
            a.attname::text,
            t.typname::text,
            t.typtype::text,
            e.typname::text,
            e.typtype::text,
            NOT (a.attnotnull OR (d.typtype = 'd' AND d.typnotnull)),
            a.attndims::int4
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_type d ON d.oid = a.atttypid
        JOIN pg_catalog.pg_type t
            ON t.oid = CASE WHEN d.typtype = 'd' THEN d.typbasetype ELSE d.oid END
        LEFT JOIN pg_catalog.pg_type e ON t.typcategory = 'A' AND e.oid = t.typelem
        WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
    ";
    let rows = client.query(columns_query, &[&schema_name, &table_name])?;
    if rows.is_empty() {
        return Err(ReplicationError::ReaderTableDoesNotExist {
            schema: schema_name.to_string(),
            table: table_name.to_string(),
        });
    }
    let primary_key: HashSet<String> = select_primary_key(client, schema_name, table_name)?
        .into_iter()
        .collect();
    if primary_key.is_empty() {
        warn!(
            "Table {schema_name}.{table_name} has no primary key, so the rows read from it \
             get autogenerated ids"
        );
    }

    let mut fields = Vec::with_capacity(rows.len());
    let mut untyped_columns = Vec::new();
    for row in &rows {
        let name: String = row.get(0);
        let column_type = CatalogType {
            name: row.get(1),
            kind: row.get(2),
        };
        let element = row
            .get::<_, Option<&str>>(3)
            .zip(row.get::<_, Option<&str>>(4))
            .map(|(name, kind)| CatalogType { name, kind });
        let type_ =
            deduced_column_type(column_type, element, row.get(6), row.get(5)).map_err(|()| {
                ReplicationError::UnreadableColumnType {
                    schema: schema_name.to_string(),
                    table: table_name.to_string(),
                    column: name.clone(),
                    udt: column_type.name.to_string(),
                }
            })?;
        if type_ == Type::Any {
            untyped_columns.push(format!("{name} ({})", column_type.name));
        }
        let mut field = ExploredField::new(name, type_);
        field.primary_key = primary_key.contains(&field.name);
        fields.push(field);
    }
    if !untyped_columns.is_empty() {
        warn!(
            "The PostgreSQL types of the columns {} of {schema_name}.{table_name} have no \
             Pathway counterpart, so these columns are deduced as Any",
            untyped_columns.join(", ")
        );
    }
    Ok(fields)
}

impl PsqlReader {
    #[allow(clippy::too_many_lines)]
    pub fn new(
        mut client: PsqlClient,
        replication_settings: Option<ReplicationSettings>,
        table_ctx: TableContext,
        is_append_only: bool,
    ) -> Result<Self, ReadError> {
        Self::validate_table_schema(&mut client, &table_ctx, is_append_only)?;

        let wal_reader = if let Some(replication_settings) = replication_settings {
            let rows = client
                .query(
                    "SELECT 1 FROM pg_publication WHERE pubname = $1",
                    &[&replication_settings.publication_name],
                )
                .map_err(ReplicationError::Query)?;
            if rows.is_empty() {
                return Err(ReplicationError::PublicationNotFound {
                    name: replication_settings.publication_name.clone(),
                }
                .into());
            }
            // Ensure the publication actually forwards events for the
            // target table. Without this check a publication that
            // exists but was created for a different table lets
            // `PsqlReader::new` succeed, the snapshot SELECT runs
            // normally, and the streaming loop then sits idle forever
            // because pgoutput has nothing to forward for this table.
            // `pg_publication_tables` is a catalog view that expands
            // both explicit `FOR TABLE` and `FOR ALL TABLES`
            // publications, so a single membership query covers both.
            let coverage_rows = client
                .query(
                    "SELECT 1 FROM pg_publication_tables \
                     WHERE pubname = $1 AND schemaname = $2 AND tablename = $3",
                    &[
                        &replication_settings.publication_name,
                        &table_ctx.schema_name,
                        &table_ctx.table_name,
                    ],
                )
                .map_err(ReplicationError::Query)?;
            if coverage_rows.is_empty() {
                return Err(ReplicationError::PublicationDoesNotCoverTable {
                    publication: replication_settings.publication_name.clone(),
                    schema: table_ctx.schema_name.clone(),
                    table: table_ctx.table_name.clone(),
                }
                .into());
            }
            // Publication's `publish` option filters event types
            // *inside* PostgreSQL, so a subset like `publish='insert'`
            // silently drops UPDATE/DELETE/TRUNCATE before they reach
            // the reader. For a non-append-only reader this is data
            // drift without any signal; for an append-only reader we
            // only need INSERT events forwarded (unexpected UPDATE/DELETEs
            // are caught later by the `AppendOnlyNotRespected` check
            // if the publication does forward them). Require
            // `pubinsert` unconditionally; the other three only when
            // `is_append_only = false`.
            let publish_rows = client
                .query(
                    "SELECT pubinsert, pubupdate, pubdelete, pubtruncate \
                     FROM pg_publication WHERE pubname = $1",
                    &[&replication_settings.publication_name],
                )
                .map_err(ReplicationError::Query)?;
            // pg_publication existence was verified above — a missing
            // row here would indicate a concurrent DROP, which we
            // surface the same way.
            let publish_row =
                publish_rows
                    .first()
                    .ok_or_else(|| ReplicationError::PublicationNotFound {
                        name: replication_settings.publication_name.clone(),
                    })?;
            let pubinsert: bool = publish_row.get(0);
            let pubupdate: bool = publish_row.get(1);
            let pubdelete: bool = publish_row.get(2);
            let pubtruncate: bool = publish_row.get(3);
            let mut missing: Vec<&'static str> = Vec::new();
            if !pubinsert {
                missing.push("insert");
            }
            if !is_append_only {
                if !pubupdate {
                    missing.push("update");
                }
                if !pubdelete {
                    missing.push("delete");
                }
                if !pubtruncate {
                    missing.push("truncate");
                }
            }
            if !missing.is_empty() {
                return Err(ReplicationError::PublicationMissingEventTypes {
                    publication: replication_settings.publication_name.clone(),
                    missing,
                }
                .into());
            }
            // ``REPLICA IDENTITY NOTHING`` strips the primary-key
            // columns from WAL UPDATE/DELETE events, so a
            // non-append-only Pathway reader can never match the
            // retraction to the right snapshot row. PostgreSQL
            // itself also rejects UPDATE/DELETE on such a table
            // when it's part of a publication that forwards those
            // event types — but the error only surfaces at INSERT
            // time, not at pipeline start. Catch it up front.
            if !is_append_only {
                let rid_rows = client
                    .query(
                        "SELECT c.relreplident \
                         FROM pg_class c \
                         JOIN pg_namespace n ON c.relnamespace = n.oid \
                         WHERE n.nspname = $1 AND c.relname = $2",
                        &[&table_ctx.schema_name, &table_ctx.table_name],
                    )
                    .map_err(ReplicationError::Query)?;
                if let Some(row) = rid_rows.first() {
                    let relreplident: i8 = row.get(0);
                    if relreplident.cast_unsigned() as char == 'n' {
                        return Err(ReplicationError::ReplicaIdentityNothing {
                            schema: table_ctx.schema_name.clone(),
                            table: table_ctx.table_name.clone(),
                        }
                        .into());
                    }
                }
            }
            if let Some(slot_name) = &replication_settings.replication_slot_name {
                Self::validate_external_slot(&mut client, slot_name)?;
            }
            Some(WalReader::new(
                replication_settings,
                table_ctx.clone(),
                is_append_only,
            )?)
        } else {
            None
        };
        let offsets = match &wal_reader {
            Some(WalReader {
                slot: WalSlot::External { .. },
                ..
            }) => OffsetTracker::tracking_wal_position(),
            _ => OffsetTracker::default(),
        };

        let stop = StopSignal::new();
        if let Some(wal_reader) = &wal_reader {
            // A cancelled replication stream ends its read with `Finished`.
            let cancel_token = wal_reader.cancel_token.clone();
            stop.on_stop(move || cancel_token.cancel());
        }

        Ok(Self {
            client,
            table_ctx,
            prepared_records: Vec::new(),
            wal_reader,
            collection_keys: HashSet::new(),
            is_initialized: false,
            offsets,
            stop,
        })
    }

    /// Checks that the replication slot given by the user can stream the
    /// changes of a table in the database the reader is connected to.
    fn validate_external_slot(
        client: &mut PsqlClient,
        slot_name: &str,
    ) -> Result<(), ReplicationError> {
        let rows = client.query(
            "SELECT slot_type, plugin, database, current_database() \
             FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )?;
        let Some(row) = rows.first() else {
            return Err(ReplicationError::ReplicationSlotNotFound {
                name: slot_name.to_string(),
            });
        };
        let slot_type: Option<String> = row.get(0);
        let plugin: Option<String> = row.get(1);
        let database: Option<String> = row.get(2);
        let current_database: String = row.get(3);
        let incompatible = |reason: String| ReplicationError::ReplicationSlotIncompatible {
            name: slot_name.to_string(),
            reason,
        };
        if slot_type.as_deref() != Some("logical") {
            return Err(incompatible(
                "it is a physical slot, while reading the changes of a table \
                 requires a logical one"
                    .to_string(),
            ));
        }
        if plugin.as_deref() != Some("pgoutput") {
            return Err(incompatible(format!(
                "it uses the output plugin '{}', while the connector requires 'pgoutput'",
                plugin.unwrap_or_default()
            )));
        }
        if database.as_deref() != Some(current_database.as_str()) {
            return Err(incompatible(format!(
                "it belongs to the database '{}', while the table is in '{current_database}'",
                database.unwrap_or_default()
            )));
        }
        Ok(())
    }

    fn validate_table_schema(
        client: &mut PsqlClient,
        table_ctx: &TableContext,
        is_append_only: bool,
    ) -> Result<(), ReplicationError> {
        // Schema existence first — a missing schema_name otherwise
        // surfaces as a misleading "Fields not found" (the columns
        // query returns an empty set regardless of whether the table
        // exists or the schema does).
        ensure_schema_exists(client, &table_ctx.schema_name)?;
        let columns_query = "
            SELECT column_name, udt_name
            FROM information_schema.columns
            WHERE table_schema = $1 AND table_name = $2
        ";
        let column_rows = client.query(
            columns_query,
            &[&table_ctx.schema_name, &table_ctx.table_name],
        )?;
        if column_rows.is_empty() {
            // Schema exists (checked above), so no columns means the
            // table itself doesn't exist. Surface that directly
            // rather than the misleading "Fields not found".
            return Err(ReplicationError::ReaderTableDoesNotExist {
                schema: table_ctx.schema_name.clone(),
                table: table_ctx.table_name.clone(),
            });
        }
        let actual_udt_by_name: HashMap<String, String> = column_rows
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect();

        let missing: Vec<String> = table_ctx
            .value_fields
            .iter()
            .map(|f| f.name.clone())
            .filter(|name| !actual_udt_by_name.contains_key(name))
            .collect();
        if !missing.is_empty() {
            return Err(ReplicationError::MissingValueFields {
                schema: table_ctx.schema_name.clone(),
                table: table_ctx.table_name.clone(),
                missing_fields: missing,
            });
        }

        // Upfront type compatibility check. The reader's runtime
        // `FromSql` only tests whether it *can* produce some Value for
        // the column, not whether that Value's type matches what the
        // user declared — so a pw.Schema that lies about the column
        // type used to silently deliver wrong-typed rows downstream
        // (surfacing only when a later operator type-checked and
        // panicked). Catch it here with a clear message.
        for field in &table_ctx.value_fields {
            let actual_udt = &actual_udt_by_name[&field.name];
            if !is_pathway_type_compatible_with_pg_udt(
                &field.type_,
                actual_udt,
                CompatDirection::Read,
            ) {
                return Err(ReplicationError::ColumnTypeMismatch {
                    schema: table_ctx.schema_name.clone(),
                    table: table_ctx.table_name.clone(),
                    column: field.name.clone(),
                    declared: format!("{}", field.type_),
                    actual_udt: actual_udt.clone(),
                });
            }
        }

        if !is_append_only {
            let actual_pk =
                select_primary_key(client, &table_ctx.schema_name, &table_ctx.table_name)?;

            if actual_pk.is_empty() {
                return Err(ReplicationError::NoPrimaryKey {
                    schema: table_ctx.schema_name.clone(),
                    table: table_ctx.table_name.clone(),
                });
            }

            if let Some(ref given_keys) = table_ctx.key_field_names {
                let mut given_sorted = given_keys.clone();
                let mut actual_sorted = actual_pk.clone();
                given_sorted.sort();
                actual_sorted.sort();

                if given_sorted != actual_sorted {
                    return Err(ReplicationError::PrimaryKeyMismatch {
                        schema: table_ctx.schema_name.clone(),
                        table: table_ctx.table_name.clone(),
                        expected: given_keys.clone(),
                        actual: actual_pk,
                    });
                }
            }
        }
        Ok(())
    }

    fn initialize_prepared_records(&mut self) -> Result<(), ReadError> {
        let Some(wal_reader) = self.wal_reader.as_mut() else {
            // Static mode: a one-time read of the current table contents.
            self.prepared_records = Self::read_prepared_records(
                &mut self.client,
                &self.table_ctx,
                None,
                &mut self.offsets,
            )?;
            self.is_initialized = true;
            return Ok(());
        };

        match &wal_reader.slot {
            WalSlot::Temporary { snapshot_name } => {
                // The snapshot exported by the slot holds the table as of the
                // position streaming starts from.
                self.prepared_records = Self::read_prepared_records(
                    &mut self.client,
                    &self.table_ctx,
                    Some(snapshot_name.clone()),
                    &mut self.offsets,
                )?;
                wal_reader.start_replication(None)?;
            }
            WalSlot::External {
                name,
                resume_lsn: Some(resume_lsn),
            } => {
                // The table state up to `resume_lsn` is restored by
                // persistence: only the changes after it are streamed.
                let resume_lsn = *resume_lsn;
                info!(
                    "Resuming the replication slot '{name}' from the persisted position {}",
                    format_lsn(resume_lsn)
                );
                wal_reader.check_external_slot_position(resume_lsn)?;
                if !wal_reader.is_append_only {
                    self.collection_keys =
                        Self::select_collection_keys(&mut self.client, &self.table_ctx)?;
                }
                self.offsets.set_wal_lsn(resume_lsn);
                wal_reader.start_replication(Some(resume_lsn))?;
            }
            WalSlot::External {
                resume_lsn: None, ..
            } => {
                let (snapshot_connection, snapshot_name, consistent_point) =
                    wal_reader.export_snapshot()?;
                self.offsets.set_wal_lsn(consistent_point);
                let prepared_records = Self::read_prepared_records(
                    &mut self.client,
                    &self.table_ctx,
                    Some(snapshot_name),
                    &mut self.offsets,
                );
                {
                    // The snapshot has been read (or failed to); closing the
                    // connection drops its temporary slot.
                    let _guard = wal_reader.runtime.enter();
                    drop(snapshot_connection);
                }
                self.prepared_records = prepared_records?;
                wal_reader.check_external_slot_position(consistent_point)?;
                wal_reader.start_replication(Some(consistent_point))?;
            }
        }

        self.is_initialized = true;

        Ok(())
    }

    /// The primary keys of the rows currently in the table.
    ///
    /// A resumed reader needs them to handle a `TRUNCATE`, which carries no
    /// rows: the keys it emitted before the restart are gone with the previous
    /// run. Streaming continues from an earlier position than the one read
    /// here, but the changes in between keep the set right: the inserts it
    /// already holds are added again and the deletions remove their keys. The
    /// rows removed by a `TRUNCATE` while the reader was stopped are the
    /// exception: they are neither here nor deleted later.
    fn select_collection_keys(
        client: &mut PsqlClient,
        table_ctx: &TableContext,
    ) -> Result<HashSet<Option<Vec<Value>>>, ReadError> {
        let Some(key_field_names) = table_ctx.key_field_names.as_deref() else {
            return Ok(HashSet::new());
        };
        let mut keys_ctx = table_ctx.clone();
        keys_ctx
            .value_fields
            .retain(|field| key_field_names.contains(&field.name));
        let rows = Self::select_prepared_records(client, &keys_ctx, &mut OffsetTracker::default())?;
        Ok(rows
            .into_iter()
            .filter_map(|row| match row {
                ReadResult::Data(ReaderContext::Diff((_, key, _)), _) => Some(key),
                _ => None,
            })
            .collect())
    }

    fn quote_literal(value: &str) -> String {
        format!("'{}'", value.replace('\'', "''"))
    }

    fn read_prepared_records(
        client: &mut PsqlClient,
        table_ctx: &TableContext,
        snapshot_name: Option<String>,
        offsets: &mut OffsetTracker,
    ) -> Result<Vec<ReadResult>, ReadError> {
        let has_txn = snapshot_name.is_some();
        if let Some(snapshot_name) = snapshot_name {
            client.execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ;", &[])?;
            if let Err(e) = client.execute(
                &format!(
                    "SET TRANSACTION SNAPSHOT {};",
                    Self::quote_literal(&snapshot_name)
                ),
                &[],
            ) {
                error!("The specified snapshot is no longer available");
                return Err(e.into());
            }
        }
        let prepared_records = Self::select_prepared_records(client, table_ctx, offsets)?;
        if has_txn {
            client.execute("COMMIT;", &[])?;
        }
        Ok(prepared_records)
    }

    fn precise_parsed_value(
        value_field: &ValueField,
        parsed_value: Result<Value, Box<ConversionError>>,
    ) -> Result<Value, Box<ConversionError>> {
        let parsed_value = parsed_value?;

        let make_error = |value: &Value, message: &str| {
            Box::new(ConversionError {
                value_repr: format!("{value:?}"),
                field_name: value_field.name.clone(),
                type_: value_field.type_.clone(),
                original_error_message: message.to_string(),
            })
        };

        if parsed_value == Value::None {
            return value_field
                .type_
                .is_optional()
                .then_some(parsed_value)
                .ok_or_else(|| make_error(&Value::None, "non-optional value is undefined"));
        }

        Self::precise_value_by_type(parsed_value.clone(), &value_field.type_)
            .map_err(|e| make_error(&parsed_value, &e))
    }

    /// Converts a parsed value to the precise type required by the schema, recursing into
    /// `List` and `Tuple` containers. Handles `Duration` (stored as microseconds integer),
    /// `Pointer` (stored as string), and `PyObjectWrapper` (stored as serialized bytes).
    fn precise_value_by_type(value: Value, type_: &Type) -> Result<Value, String> {
        if value == Value::None {
            return if type_.is_optional() {
                Ok(Value::None)
            } else {
                Err("non-optional value is undefined".to_string())
            };
        }

        match type_.unoptionalize() {
            Type::PyObjectWrapper => Self::precise_py_object_wrapper(&value),
            Type::Duration => Self::precise_duration(value),
            Type::Pointer => Self::precise_pointer(&value),
            Type::List(element_type) => Self::precise_list(value, element_type),
            Type::Tuple(element_types) => Self::precise_tuple(value, element_types),
            Type::Array(ndim, element_type) => {
                Self::precise_array(value, ndim.as_ref(), element_type)
            }
            _ => Ok(value),
        }
    }

    fn precise_py_object_wrapper(value: &Value) -> Result<Value, String> {
        let Value::Bytes(bytes) = value else {
            return Err(format!("unexpected type for PyObjectWrapper: {value:?}"));
        };
        bincode::deserialize::<Value>(bytes).map_err(|e| e.to_string())
    }

    fn precise_duration(value: Value) -> Result<Value, String> {
        if matches!(value, Value::Duration(_)) {
            return Ok(value);
        }
        let Value::Int(i) = value else {
            return Err(format!("unexpected type for Duration: {value:?}"));
        };
        EngineDuration::new_with_unit(i, "us")
            .map(Value::Duration)
            .map_err(|e| e.to_string())
    }

    fn precise_pointer(value: &Value) -> Result<Value, String> {
        let Value::String(s) = value else {
            return Err(format!("unexpected type for Pointer: {value:?}"));
        };
        parse_pathway_pointer(s).map_err(|e| e.to_string())
    }

    fn precise_list(value: Value, element_type: &Type) -> Result<Value, String> {
        let Value::Tuple(elements) = value else {
            return Err(format!("expected Tuple for List type, got {value:?}"));
        };
        let converted: Result<Vec<Value>, _> = elements
            .iter()
            .map(|v| Self::precise_value_by_type(v.clone(), element_type))
            .collect();
        converted.map(Value::from)
    }

    fn precise_tuple(value: Value, element_types: &[Type]) -> Result<Value, String> {
        let Value::Tuple(elements) = value else {
            return Err(format!("expected Tuple for Tuple type, got {value:?}"));
        };
        if elements.len() != element_types.len() {
            return Err(format!(
                "tuple length mismatch: expected {}, got {}",
                element_types.len(),
                elements.len()
            ));
        }
        let converted: Result<Vec<Value>, _> = elements
            .iter()
            .zip(element_types.iter())
            .map(|(v, t)| Self::precise_value_by_type(v.clone(), t))
            .collect();
        converted.map(Value::from)
    }

    fn precise_array(
        value: Value,
        ndim: Option<&usize>,
        element_type: &Type,
    ) -> Result<Value, String> {
        // from_sql does not know the target type and returns `Value::Tuple`.
        // Convert it to `Value::IntArray` or `Value::FloatArray` with the correct shape.
        let Value::Tuple(_) = &value else {
            // Verify that the value is already the expected array type (e.g. pgvector returned
            // `Value::FloatArray`). Any other value — a scalar float, date, etc. — is an error.
            let is_expected = match element_type {
                Type::Int => matches!(value, Value::IntArray(_)),
                Type::Float => matches!(value, Value::FloatArray(_)),
                _ => false,
            };
            if is_expected {
                return Ok(value);
            }
            return Err(format!(
                "expected an array value for element type {element_type}, got {value:?}"
            ));
        };

        let (shape, flat) = Self::flatten_tuple_with_shape(&value)?;

        // None leaves the rank unrestricted; Some(0) means a scalar ndarray.
        if ndim.is_some_and(|expected| *expected != shape.len()) {
            return Err(format!(
                "expected array with {:?} dimensions, got {}",
                ndim,
                shape.len()
            ));
        }

        match element_type {
            Type::Int => {
                let ints: Result<Vec<i64>, _> = flat
                    .iter()
                    .map(|v| match v {
                        Value::Int(i) => Ok(*i),
                        Value::None => Err("unexpected NULL in non-optional int array"),
                        _ => Err("unexpected non-int element in int array"),
                    })
                    .collect();
                let ints = ints.map_err(std::string::ToString::to_string)?;
                ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&shape), ints)
                    .map(Value::from)
                    .map_err(|e| e.to_string())
            }
            Type::Float => {
                let floats: Result<Vec<f64>, _> = flat
                    .iter()
                    .map(|v| match v {
                        Value::Float(OrderedFloat(f)) => Ok(*f),
                        #[allow(clippy::cast_precision_loss)]
                        Value::Int(i) => Ok(*i as f64),
                        Value::None => Err("unexpected NULL in non-optional float array"),
                        _ => Err("unexpected non-float element in float array"),
                    })
                    .collect();
                let floats = floats.map_err(std::string::ToString::to_string)?;
                ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&shape), floats)
                    .map(Value::from)
                    .map_err(|e| e.to_string())
            }
            other => Err(format!("unsupported element type for Array: {other}")),
        }
    }

    /// Recursively traverses nested `Value::Tuple`, returning the shape and flat leaf elements.
    /// Validates that the array is rectangular (all rows have equal length).
    fn flatten_tuple_with_shape(value: &Value) -> Result<(Vec<usize>, Vec<Value>), String> {
        let mut flat = Vec::new();
        let shape = Self::collect_shape(value, &mut flat, 0)?;
        Ok((shape, flat))
    }

    /// Recursively collects the elements of nested `Value::Tuple` into `flat`.
    /// Returns the shape as a Vec<usize> where each element is the size of that dimension.
    fn collect_shape(
        value: &Value,
        flat: &mut Vec<Value>,
        depth: usize,
    ) -> Result<Vec<usize>, String> {
        match value {
            Value::Tuple(elements) => {
                let len = elements.len();
                if len == 0 {
                    return Ok(vec![0]);
                }

                let mut first_inner_shape: Option<Vec<usize>> = None;
                for elem in elements.iter() {
                    match elem {
                        Value::Tuple(_) => {
                            let inner_shape = Self::collect_shape(elem, flat, depth + 1)?;
                            if let Some(ref expected) = first_inner_shape {
                                if *expected != inner_shape {
                                    return Err(format!(
                                    "jagged array at depth {depth}: expected inner shape {expected:?}, got {inner_shape:?}"
                                ));
                                }
                            } else {
                                first_inner_shape = Some(inner_shape);
                            }
                        }
                        leaf => {
                            if first_inner_shape.is_some() {
                                return Err(format!(
                                "mixed nesting at depth {depth}: expected nested Tuple, got scalar"
                            ));
                            }
                            flat.push(leaf.clone());
                        }
                    }
                }

                let mut shape = vec![len];
                if let Some(inner) = first_inner_shape {
                    shape.extend(inner);
                }
                Ok(shape)
            }
            // Scalar leaf reached at the top level — should not normally occur.
            leaf => {
                flat.push(leaf.clone());
                Ok(vec![])
            }
        }
    }

    fn select_prepared_records(
        client: &mut PsqlClient,
        table_ctx: &TableContext,
        offsets: &mut OffsetTracker,
    ) -> Result<Vec<ReadResult>, ReadError> {
        let select_all_query = format!(
            "SELECT {} FROM {}.{}",
            table_ctx
                .value_fields
                .iter()
                .map(|vf| quote_identifier(&vf.name))
                .join(","),
            quote_identifier(&table_ctx.schema_name),
            quote_identifier(&table_ctx.table_name),
        );
        let snapshot = client.query(&select_all_query, &[])?;

        let mut prepared_records = Vec::with_capacity(snapshot.len() + 2);
        prepared_records.push(ReadResult::NewSource(PostgresMetadata::new(None).into()));
        for row in snapshot {
            let mut parsed_row_value = HashMap::with_capacity(row.len());
            for (index, value_field) in table_ctx.value_fields.iter().enumerate().take(row.len()) {
                let parsed_value: Result<Value, Box<ConversionError>> =
                    row.try_get(index).map_err(|err| {
                        Box::new(ConversionError {
                            value_repr: format!("{row:?}"),
                            field_name: value_field.name.clone(),
                            type_: value_field.type_.clone(),
                            original_error_message: format!("{err}"),
                        })
                    });
                let parsed_value = Self::precise_parsed_value(value_field, parsed_value);
                parsed_row_value.insert(value_field.name.clone(), parsed_value);
            }

            let (key_parts, is_correct) =
                if let Some(key_field_names) = table_ctx.key_field_names.as_deref() {
                    let mut key_parts = Vec::with_capacity(key_field_names.len());
                    let mut is_correct = true;
                    for name in key_field_names {
                        if let Some(Ok(value)) = parsed_row_value.get(name) {
                            key_parts.push(value.clone());
                        } else {
                            is_correct = false;
                            break;
                        }
                    }
                    (Some(key_parts), is_correct)
                } else {
                    (None, true)
                };
            if !is_correct {
                warn!("Failed to parse the primary key part from the row: {parsed_row_value:?}");
                continue;
            }

            let reader_context =
                ReaderContext::from_diff(DataEventType::Insert, key_parts, parsed_row_value.into());
            prepared_records.push(ReadResult::Data(reader_context, offsets.next_row()));
        }
        if offsets.tracks_wal_position() {
            // Save the position even when the table is empty.
            prepared_records.push(offsets.position_entry());
        }
        prepared_records.push(ReadResult::FinishedSource {
            commit_possibility: CommitPossibility::Possible,
        });
        prepared_records.reverse();

        Ok(prepared_records)
    }
}

impl Reader for PsqlReader {
    fn stop_signal(&self) -> Option<StopSignal> {
        Some(self.stop.clone())
    }

    fn seek(&mut self, frontier: &OffsetAntichain) -> Result<(), ReadError> {
        let Some(wal_reader) = self.wal_reader.as_mut() else {
            return Err(ReadError::PersistenceNotSupported(StorageType::Postgres));
        };
        let WalSlot::External { resume_lsn, .. } = &mut wal_reader.slot else {
            return Err(ReplicationError::PersistenceRequiresReplicationSlot.into());
        };
        match frontier.get_offset(&OffsetKey::Postgres) {
            Some(OffsetValue::PostgresWalPosition { lsn, entries_read }) => {
                *resume_lsn = Some(*lsn);
                self.offsets.set_wal_lsn(*lsn);
                self.offsets.entries_read =
                    usize::try_from(*entries_read).expect("entries count must fit into usize");
            }
            Some(other) => {
                error!("Unexpected offset type for the PostgreSQL reader: {other:?}");
            }
            None => {}
        }
        Ok(())
    }

    fn take_deferred_ack_worker(&mut self) -> Option<Box<dyn DeferredAckWorker>> {
        let wal_reader = self.wal_reader.as_mut()?;
        if !matches!(wal_reader.slot, WalSlot::External { .. }) {
            return None;
        }
        wal_reader.confirm_on_receipt = false;
        Some(Box::new(PsqlDeferredAckWorker {
            lsn_feedback: wal_reader.stream.shared_lsn_feedback.clone(),
        }))
    }

    fn read(&mut self) -> Result<ReadResult, ReadError> {
        if !self.is_initialized {
            self.initialize_prepared_records()?;
        }

        if let Some(prepared_record) = self.prepared_records.pop() {
            if let ReadResult::Data(ReaderContext::Diff((event_type, ref key, _)), (_, _)) =
                prepared_record
            {
                match event_type {
                    DataEventType::Insert => self.collection_keys.insert(key.clone()),
                    DataEventType::Delete => self.collection_keys.remove(key),
                };
            }
            return Ok(prepared_record);
        }

        if let Some(ref mut wal_reader) = self.wal_reader {
            while self.prepared_records.is_empty() {
                let mut parsed_pg_events = Vec::new();
                while parsed_pg_events.is_empty() {
                    parsed_pg_events = wal_reader.get_next_records(&mut self.offsets)?;
                }
                // `prepared_records` is a stack: push in reverse to emit the
                // events in their original order.
                for event in parsed_pg_events.into_iter().rev() {
                    // TODO: have a clearer invariant here (truncate can only be the single item)
                    if let PgEventAfterParsing::SimpleChange(prepared_record) = event {
                        self.prepared_records.push(*prepared_record);
                    } else {
                        for key in &self.collection_keys {
                            self.prepared_records.push(ReadResult::Data(
                                ReaderContext::Diff((
                                    DataEventType::Delete,
                                    key.clone(),
                                    HashMap::new().into(),
                                )),
                                self.offsets.next_row(),
                            ));
                        }
                    }
                }
            }
            Ok(self.prepared_records.pop().unwrap())
        } else {
            Ok(ReadResult::Finished)
        }
    }

    fn storage_type(&self) -> StorageType {
        StorageType::Postgres
    }
}

/// Confirms the WAL positions covered by a durable checkpoint to the
/// replication slot managed by the user, so that `PostgreSQL` can recycle the
/// WAL before them. A position is never confirmed earlier: a restart resumes
/// from the checkpoint, and `PostgreSQL` can't stream from before the
/// confirmed position anymore.
pub struct PsqlDeferredAckWorker {
    lsn_feedback: Arc<SharedLsnFeedback>,
}

impl DeferredAckWorker for PsqlDeferredAckWorker {
    fn ack_up_to(&mut self, frontier: &OffsetAntichain) {
        match frontier.get_offset(&OffsetKey::Postgres) {
            // Only an atomic store: the replication stream sends it to the
            // server with its next status update.
            Some(OffsetValue::PostgresWalPosition { lsn, .. }) => {
                self.lsn_feedback.update_applied_lsn(*lsn);
            }
            Some(other) => {
                error!("Unexpected offset type in the PostgreSQL ack frontier: {other:?}");
            }
            None => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PsqlReader, Type, Value};
    use ndarray::{ArrayD, IxDyn};

    fn tuple_array(shape: &[usize], floats: bool) -> Value {
        match shape.split_first() {
            Some((&length, rest)) => Value::from(
                (0..length)
                    .map(|_| tuple_array(rest, floats))
                    .collect::<Vec<_>>(),
            ),
            None if floats => Value::from(7.5),
            None => Value::Int(7),
        }
    }

    #[test]
    fn postgres_arrays_with_unspecified_rank_preserve_empty_and_nested_shapes() {
        for shape in [vec![0], vec![3], vec![2, 2, 2], vec![2; 6]] {
            for floats in [false, true] {
                let (element_type, expected) = if floats {
                    (
                        Type::Float,
                        Value::from(ArrayD::from_elem(IxDyn(&shape), 7.5)),
                    )
                } else {
                    (
                        Type::Int,
                        Value::from(ArrayD::from_elem(IxDyn(&shape), 7_i64)),
                    )
                };
                let actual =
                    PsqlReader::precise_array(tuple_array(&shape, floats), None, &element_type)
                        .unwrap();
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn postgres_arrays_enforce_explicit_rank_including_zero() {
        let value = tuple_array(&[2, 2], false);
        assert!(PsqlReader::precise_array(value.clone(), Some(&2), &Type::Int).is_ok());
        for rank in [0, 1, 3] {
            assert!(PsqlReader::precise_array(value.clone(), Some(&rank), &Type::Int).is_err());
        }
    }

    mod schema_deduction {
        use super::super::{deduced_column_type, CatalogType};
        use super::Type;

        fn base(name: &str) -> CatalogType<'_> {
            CatalogType { name, kind: "b" }
        }

        fn deduce(name: &str, nullable: bool) -> Result<Type, ()> {
            deduced_column_type(base(name), None, 0, nullable)
        }

        #[test]
        fn scalar_types_follow_the_reader_conversion() {
            let cases = [
                ("bool", Type::Bool),
                ("int2", Type::Int),
                ("int4", Type::Int),
                ("int8", Type::Int),
                ("oid", Type::Int),
                ("float4", Type::Float),
                ("float8", Type::Float),
                ("numeric", Type::Float),
                ("text", Type::String),
                ("varchar", Type::String),
                ("bpchar", Type::String),
                ("uuid", Type::String),
                ("inet", Type::String),
                ("macaddr8", Type::String),
                ("geometry", Type::String),
                ("bytea", Type::Bytes),
                ("jsonb", Type::Json),
                ("timestamp", Type::DateTimeNaive),
                ("date", Type::DateTimeNaive),
                ("timestamptz", Type::DateTimeUtc),
                ("time", Type::Duration),
                ("timetz", Type::Duration),
                ("interval", Type::Duration),
                ("vector", Type::Array(Some(1), Type::Float.into())),
            ];
            for (name, expected) in cases {
                assert_eq!(deduce(name, false), Ok(expected.clone()), "{name}");
                assert_eq!(
                    deduce(name, true),
                    Ok(Type::Optional(expected.into())),
                    "nullable {name}"
                );
            }
        }

        #[test]
        fn enums_are_deduced_as_strings() {
            let mood = CatalogType {
                name: "mood",
                kind: "e",
            };
            assert_eq!(deduced_column_type(mood, None, 0, false), Ok(Type::String));
            assert_eq!(
                deduced_column_type(base("_mood"), Some(mood), 1, false),
                Ok(Type::List(Type::Optional(Type::String.into()).into()))
            );
        }

        #[test]
        fn arrays_nest_lists_by_the_declared_dimensions() {
            let elements = Type::Optional(Type::Int.into());
            let one_dim = Type::List(elements.into());
            // Arrays created e.g. by CREATE TABLE AS have no declared
            // dimensions: they are read as one-dimensional.
            for ndims in [0, 1] {
                assert_eq!(
                    deduced_column_type(base("_int4"), Some(base("int4")), ndims, false),
                    Ok(one_dim.clone())
                );
            }
            assert_eq!(
                deduced_column_type(base("_int4"), Some(base("int4")), 2, true),
                Ok(Type::Optional(Type::List(one_dim.into()).into()))
            );
        }

        #[test]
        fn types_the_reader_rejects_fail_the_deduction() {
            assert_eq!(deduce("money", true), Err(()));
            assert_eq!(
                deduced_column_type(base("_money"), Some(base("money")), 1, true),
                Err(())
            );
        }

        #[test]
        fn types_without_a_mapping_are_deduced_as_any() {
            // Not wrapped in Optional even when nullable: Any covers None.
            assert_eq!(deduce("hstore", true), Ok(Type::Any));
            assert_eq!(
                deduced_column_type(base("_hstore"), Some(base("hstore")), 1, false),
                Ok(Type::Any)
            );
        }
    }
}
