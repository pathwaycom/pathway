// Copyright © 2026 Pathway

#![allow(clippy::result_large_err)]

mod helpers;
mod operator_test_utils;

mod test_arrow;
mod test_async_runtime;
mod test_bson;
mod test_bytes;
mod test_cached_object_storage;
mod test_clickhouse;
mod test_connector_batching;
mod test_connector_field_defaults;
mod test_connector_sync;
mod test_dd_distinct_total;
mod test_debezium;
mod test_deferred_acks;
mod test_deltalake;
mod test_dsv;
mod test_dsv_dir;
mod test_dsv_output;
mod test_file_kv;
mod test_filesystem_clock_probe;
mod test_filesystem_recovery;
mod test_filesystem_verification;
mod test_formatter_context_reuse;
mod test_gradual_broadcast;
mod test_input_snapshot_recovery;
mod test_json_output;
mod test_jsonlines;
mod test_key;
mod test_license_cache;
mod test_message_headers;
mod test_metadata;
mod test_nested_bson;
mod test_null_writer;
mod test_offsets_storage;
mod test_operator_persistence;
mod test_parser;
mod test_parser_errors;
mod test_polling;
mod test_posix_consistent_read;
mod test_prev_next;
mod test_seek;
mod test_sqlite;
mod test_stream_snapshot;
mod test_time;
mod test_time_column;
mod test_types;
mod test_value_cmp;
mod test_value_to_sql;
