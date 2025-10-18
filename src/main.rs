use std::path::Path;

use wonderland::Flow;
use wonderland::Stratum;
use wonderland::TransformationArgument;
use wonderland::generate_project_at;

fn main() -> std::io::Result<()> {
    // IDs you choose; just keep them consistent:
    // in: arc=1, seed=2
    // temps: arc_by_src=3, seed_kv=4, step=5
    // idb: reach=6
    let reach_idb = 6;

    let stratum = Stratum::new()
        // Inputs
        .with_input("arc", 2, 1) // arc.csv lines: "src,dst"
        .with_input("reach", 1, 2) // reach.csv lines: "y"
        // Arc(src,dst) -> KV keyed by src, value (dst,)
        .with_flow(Flow::KvToKv {
            input: 1,
            input_key_arity: 0,
            input_value_arity: 2,
            output: 3,
            key: vec![TransformationArgument::kv(false, 0)], // src
            value: vec![TransformationArgument::kv(false, 1)], // (dst,)
        })
        // Seed(y) -> KV (y, ())
        .with_flow(Flow::KvToKv {
            input: 2,
            input_key_arity: 0,
            input_value_arity: 1,
            output: 4,
            key: vec![TransformationArgument::kv(false, 0)],
            value: vec![], // unit ()
        })
        // Recursive step: reach(y) ⋈ arc_by_src(y -> x) => reach(x)
        // left  = reach IDB (key y, value ())
        // right = arc_by_src (key y, value (x,))
        // output key = right.value.0 = x ; value = ()
        .with_flow(Flow::JoinKvKv {
            left: reach_idb, // <-- IMPORTANT: refer to the IDB here
            left_key_arity: 1,
            left_value_arity: 0,
            right: 3,
            right_key_arity: 1,
            right_value_arity: 1,
            output: 5,
            key: vec![TransformationArgument::jn(false, false, 0)], // take right value idx 0 (x)
            value: vec![],                                          // ()
        })
        // IDB wiring: seed and recursive step both contribute to "reach" (id=6)
        .with_idb(4, reach_idb) // seed -> reach
        .with_idb(5, reach_idb) // step -> reach
        // (optional) expose the final reach as an output name:
        .with_output("reach_out", reach_idb)
        // enable recursion
        .with_recursive(true);

    // Generate the project at ./flow_demo
    generate_project_at(Path::new("."), "flow_demo", &stratum)
}
