use std::path::Path;

use wonderland::Stratum;
use wonderland::TransformationArgument;
use wonderland::generate_project_at;
use wonderland::{Flow, InputType};

fn main() -> std::io::Result<()> {
    // IDs you choose; keep them consistent across flows
    // in: arc=1, seed=2
    // temps: arc_by_src=3, seed_kv=4
    // out: reachable=5

    let stratum = Stratum::new()
        // Inputs (set both to Text to test string support)
        .with_input_typed("arc", 3, 1, InputType::Text) // arc.csv lines: "src,dst,test"
        .with_input_typed("reach", 1, 2, InputType::Text) // seed.csv lines: "y"
        // Arc(src,dst,test) -> KV keyed by src, value (dst,test)
        .with_flow(Flow::RowToKv {
            input: 1,
            input_arity: 3,
            output: 3,
            key: vec![TransformationArgument::kv(false, 0)], // src
            value: vec![
                TransformationArgument::kv(false, 1),
                TransformationArgument::kv(false, 2),
            ], // (dst,test)
        })
        // Seed(y) -> KV (y, ())
        .with_flow(Flow::RowToKv {
            input: 2,
            input_arity: 1,
            output: 4,
            key: vec![TransformationArgument::kv(false, 0)],
            value: vec![], // ()
        })
        // Non-recursive join: arc_by_src(src -> dst) joined with seed(y)
        // Left = arc_by_src (key src, value (dst,test))
        // Right = seed_kv (key y, value ())
        // Output: key = left.value.0 (dst), value = ()
        .with_flow(Flow::JoinKvKv {
            left: 3,
            left_key_arity: 1,
            left_value_arity: 2,
            right: 4,
            right_key_arity: 1,
            right_value_arity: 0,
            output: 5,
            key: vec![TransformationArgument::jn(true, false, 0)],
            value: vec![],
        })
        // Expose result
        .with_output("reachable", 5)
        .with_recursive(false);

    // Generate the project at ./flow_demo
    generate_project_at(Path::new("."), "flow_demo", &stratum)
}
