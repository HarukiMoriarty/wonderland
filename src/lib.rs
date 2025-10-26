pub mod flow;
#[path = "generator.rs"]
pub mod generator;
pub mod io_utils;
pub mod scaffold;

pub use flow::{Flow, InputType, Stratum, TransformationArgument};
pub use generator::generate_project_at;
