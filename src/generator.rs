//! Generator module root: re-exports the public API and wires submodules.

#[path = "generator/args.rs"]
mod args;
#[path = "generator/build.rs"]
mod build;
#[path = "generator/helpers.rs"]
mod helpers;
#[path = "generator/ingest.rs"]
mod ingest;
#[path = "generator/recursion.rs"]
mod recursion;
#[path = "generator/static_flows.rs"]
mod static_flows;

pub use build::{generate_main, generate_project_at};
