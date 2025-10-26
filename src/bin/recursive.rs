use std::path::Path;

use wonderland::Stratum;
use wonderland::TransformationArgument;
use wonderland::generate_project_at;
use wonderland::{Flow, InputType};

fn main() -> std::io::Result<()> {
    // IDs you choose; just keep them consistent:
    // in: arc=1, reach_seed=2
    // temps: arc_by_src=3, seed_kv=4, step=5, step2=6
    // idb: reach=7
    let reach_idb = 7;

    let stratum = Stratum::new()
        // Inputs (set both to Text to test string support end-to-end)
        .with_input_typed("arc", 3, 1, InputType::Text) // arc.csv lines: "src,dst,test"
        .with_input_typed("reach", 1, 2, InputType::Text) // reach.csv lines: "y"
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
            value: vec![], // unit ()
        })
        // Recursive steps: reach(y) ⋈ arc_by_src(y -> x) => reach(x)
        .with_flow(Flow::JoinKvKv {
            left: reach_idb, // IDB here
            left_key_arity: 1,
            left_value_arity: 0,
            right: 3,
            right_key_arity: 1,
            right_value_arity: 2,
            output: 5,
            key: vec![TransformationArgument::jn(false, false, 0)], // right value idx 0 (x)
            value: vec![],                                          // ()
        })
        .with_flow(Flow::JoinKvKv {
            left: reach_idb, // IDB here
            left_key_arity: 1,
            left_value_arity: 0,
            right: 3,
            right_key_arity: 1,
            right_value_arity: 2,
            output: 6,
            key: vec![TransformationArgument::jn(false, false, 1)], // right value idx 1
            value: vec![],
        })
        // IDB wiring: seed and recursive steps contribute to reach
        .with_idb(4, reach_idb)
        .with_idb(5, reach_idb)
        .with_idb(6, reach_idb)
        // Expose final reach as output
        .with_output("reach_out", reach_idb)
        .with_recursive(true);

    // Generate the project at ./flow_demo
    generate_project_at(Path::new("."), "flow_demo", &stratum)
}
