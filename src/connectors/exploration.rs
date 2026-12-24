// Copyright © 2026 Pathway

//! The storage-agnostic side of schema exploration (`schema=None` in the
//! input connectors): the shape of what a storage-specific `explore_schema`
//! routine returns.
//!
//! The responsibilities are split in three layers, and adding the deduction
//! to a new storage only touches the first one:
//!
//! 1. The storage module (`postgres.rs`, `pulsar.rs`, ...) queries the
//!    source's catalog and maps the source's own type system to the engine
//!    [`Type`], returning a list of [`ExploredField`]. It knows nothing about
//!    Python, and nothing outside it knows the storage's type names.
//! 2. `explore_schema` in `python_api.rs` dispatches on the `DataStorage` to
//!    the right storage module, and turns the fields into a `pw.Schema` class:
//!    it converts the engine types into Pathway dtypes and runs the preflight
//!    checks shared by all the storages (column names usable in Pathway, a
//!    non-empty schema).
//! 3. The Python connector calls it when its `schema` parameter is omitted
//!    and proceeds as if the schema had been passed explicitly.

use crate::connectors::data_format::json_schema::JsonSchema;
use crate::engine::{Type, Value};

/// One column of a deduced schema.
#[derive(Debug, Clone)]
pub struct ExploredField {
    pub name: String,
    pub type_: Type,
    /// Whether the column is a part of the source's primary key. The row
    /// keys of the resulting table are derived from such columns.
    pub primary_key: bool,
    /// The default value of the column, when the source schema defines one
    /// representable by the engine.
    pub default: Option<Value>,
    /// The documentation string of the field, when the source schema carries
    /// one.
    pub doc: Option<String>,
    pub json_schema: Option<JsonSchema>,
}

impl ExploredField {
    /// A column with no primary-key flag, default value or documentation:
    /// the starting point for sources that describe only names and types.
    pub fn new(name: impl Into<String>, type_: Type) -> Self {
        Self {
            name: name.into(),
            type_,
            primary_key: false,
            default: None,
            doc: None,
            json_schema: None,
        }
    }
}
