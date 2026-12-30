// Copyright © 2026 Pathway

#![warn(clippy::pedantic)]
#![warn(clippy::cargo)]
#![allow(clippy::must_use_candidate)] // too noisy
// FIXME:
#![allow(clippy::result_large_err)] // Too noisy, around 250 warnings across the codebase. Fix gradually.
#![allow(clippy::missing_errors_doc)]
#![allow(clippy::missing_panics_doc)]

// These dependencies keep shared features unified across dependent crates.
use ed25519_dalek_nats as _;
use syn as _;

pub mod connectors;
pub mod deepcopy;
pub mod engine;
pub mod external_integration;
pub mod persistence;
pub mod python_api;

pub mod async_runtime;
mod env;
mod fs_helpers;
mod mat_mul;
mod pipe;
mod retry;
mod s3_runtime;
mod timestamp;

#[cfg(not(feature = "standard-allocator"))]
mod jemalloc {
    use jemallocator::Jemalloc;

    #[global_allocator]
    static GLOBAL_ALLOCATOR: Jemalloc = Jemalloc;
}
