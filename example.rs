use std::fs::File;
use std::io::{BufRead, BufReader};

use timely::dataflow::Scope;
use timely::order::Product;

use differential_dataflow::input::Input;
use differential_dataflow::operators::iterate::Variable;
use differential_dataflow::operators::*;

type Iter = u64;
type Diff = i64;

fn main() {
    use std::time::Instant;
    timely::execute_from_args(std::env::args(), move |worker| {
        // --- Runtime setup -------------------------------------------------
        let start = Instant::now();
        let peers = worker.peers();
        let index = worker.index();

        // --- Build dataflow graph -----------------------------------------
        let (mut arc, mut source) = worker.dataflow::<(), _, _>(|scope| {
            // Inputs
            let (arc_handle, arc) = scope.new_collection::<_, Diff>();
            let (source_handle, source) = scope.new_collection::<_, Diff>();

            // Rule 1 (R1): reach(x) :- source(x).
            // Compute the R1 seed collection OUTSIDE of the iterative scope.
            // This yields one unit value per unique x in `source`.
            let reach_seed = source.reduce(|_key, _input, output| {
                output.push(((), 1));
            });

            // Rule 2 (R2): reach(x) :- reach(y), arc(y, x).
            // Bring the needed collections INTO the scope when required.
            let reach = scope.iterative::<Iter, _, _>(|scope| {
                let arc_in = arc.enter(scope);
                let seed_in = reach_seed.enter(scope);

                let reach = Variable::new(scope, Product::new(Default::default(), 1));

                let reach_next = reach
                    .join_map(&arc_in, |_y, &(), &x| (x, ()))
                    .concat(&seed_in)
                    // keep at most one () per key (x)
                    .reduce(|_key, _input, output| {
                        output.push(((), 1));
                    });

                reach.set(&reach_next);
                reach_next.leave()
            });

            // Materialize final reach to drive the computation.
            reach.consolidate();

            // Return input handles to the outer scope for data ingestion.
            (arc_handle, source_handle)
        });

        if index == 0 {
            println!("{:?}:\tDataflow assembled", start.elapsed());
        }
        // --- Input data paths ---------------------------------------------
        // Defaults to ./arc.csv and ./reach.csv if not provided.
        let farc = std::env::args()
            .nth(1)
            .unwrap_or_else(|| "arc.csv".to_string());
        let fsource = std::env::args()
            .nth(2)
            .unwrap_or_else(|| "reach.csv".to_string());
        let read_arc = BufReader::new(
            File::open(&farc).unwrap_or_else(|e| panic!("failed to open {}: {}", farc, e)),
        );
        let read_source = BufReader::new(
            File::open(&fsource).unwrap_or_else(|e| panic!("failed to open {}: {}", fsource, e)),
        );

        // --- Ingest arcs(x, y) -------------------------------------------
        for line in read_arc.lines() {
            let line = line.ok().expect("read error");
            let mut tuple = line.split(',');
            let src: u32 = tuple.next().unwrap().parse().ok().expect("bad src");
            let dest: u32 = tuple.next().unwrap().parse().ok().expect("bad dst");

            if (src as usize) % peers == index {
                arc.update((src, dest), 1); // directed graph
            }
        }

        // --- Ingest sources(x) -------------------------------------------
        for line in read_source.lines() {
            let line = line.ok().expect("read error");
            let src: u32 = line.parse().ok().expect("bad src");
            if (src as usize) % peers == index {
                source.update((src, ()), 1);
            }
        }

        if index == 0 {
            // only one worker should load the data
            println!("{:?}:\tData loaded", start.elapsed());
        }

        // --- Seal inputs & execute to fixpoint ----------------------------
        arc.close();
        source.close();

        while worker.step() {}

        if index == 0 {
            println!("{:?}:\tFixpoint reached", start.elapsed());
        }
    })
    .unwrap();
}

// Example:
// cargo run --release -- arc.csv reach.csv -w 2
