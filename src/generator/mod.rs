//! Code generator that produces a complete Rust project from a `Stratum`.

mod args;
mod build;
mod helpers;
mod ingest;
mod recursion;
mod static_flows;

pub use build::{generate_main, generate_project_at};
