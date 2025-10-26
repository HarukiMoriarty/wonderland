use crate::flow::Stratum;
use crate::scaffold::write_project;

use proc_macro2::TokenStream;
use quote::quote;
use std::path::Path;
use syn::{File, parse2};

use super::helpers::{make_ident_map, ordered_input_names};
use super::ingest::{build_handle_binding, gen_close_stmts, gen_ingest_stmts, gen_input_decls};
use super::recursion::gen_iterative_block;
use super::static_flows::gen_static_flows;

/// Generate the `use` imports for the generated `main.rs`.
/// - Always imports: std IO, differential Input, and operators::*.
/// - Imports iterate::Variable only when the stratum is recursive.
fn gen_imports(stratum: &Stratum) -> TokenStream {
    let rec_imports = if stratum.recursive() {
        quote! {
            use differential_dataflow::operators::iterate::Variable;
            use timely::dataflow::Scope;
        }
    } else {
        quote! {}
    };

    quote! {
        use std::fs::File;
        use std::io::{BufRead, BufReader};
        use std::time::Instant;

        use differential_dataflow::input::Input;
        use differential_dataflow::operators::*;
        use differential_dataflow::operators::arrange::ArrangeByKey;
        #rec_imports
    }
}

/// Generate the text for a standalone `main.rs` program that executes the given `Stratum`.
pub fn generate_main(stratum: &Stratum) -> String {
    let id2ident = make_ident_map(stratum);
    let input_order = ordered_input_names(stratum);

    // static pieces
    let input_decls = gen_input_decls(&id2ident, &input_order, stratum);
    let static_flow_stmts = if stratum.recursive() {
        Vec::<TokenStream>::new()
    } else {
        gen_static_flows(&id2ident, stratum)
    };
    let (lhs_binding, ret_expr) = build_handle_binding(&input_order);
    let ingest_stmts = gen_ingest_stmts(&input_order, stratum);
    let close_stmts = gen_close_stmts(&input_order);

    // recursive block if we have IDBs and the stratum says recursive
    let recursive_block = if stratum.recursive() {
        gen_iterative_block(&id2ident, stratum)
    } else {
        quote! {}
    };

    // Imports block (conditional on recursion for Variable).
    let imports = gen_imports(stratum);

    let file_ts: TokenStream = quote! {
        #imports

        type Diff = i64;

        fn main() {
            timely::execute_from_args(std::env::args(), |worker| {
                // --- Runtime setup -------------------------------------------------
                let start = Instant::now();
                let peers = worker.peers();
                let index = worker.index();

                // --- Build dataflow graph -----------------------------------------
                #lhs_binding =
                    worker.dataflow::<(), _, _>(|scope| {
                        #(#input_decls)*

                        // === Static (non-recursive) flows ===
                        #(#static_flow_stmts)*

                        // === Recursive block (if any) ===
                        #recursive_block

                        #ret_expr
                    });

                if index == 0 {
                    println!("{:?}:\tDataflow assembled", start.elapsed());
                }

                // --- Data ingestion -----------------------------------------------
                #(#ingest_stmts)*
                #(#close_stmts)*

                if index == 0 {
                    println!("{:?}:\tData loaded", start.elapsed());
                }

                // --- Execute to fixpoint -------------------------------------------
                while worker.step() {}

                if index == 0 {
                    println!("{:?}:\tFixpoint reached", start.elapsed());
                }
            }).unwrap();
        }
    };

    let ast: File = parse2(file_ts).expect("valid token stream");
    prettyplease::unparse(&ast)
}

/// Create a project directory and write Cargo.toml + src/main.rs generated from the `Stratum`.
pub fn generate_project_at(
    out_parent: &Path,
    package_name: &str,
    stratum: &Stratum,
) -> std::io::Result<()> {
    let out_dir = out_parent.join(package_name);
    let main = generate_main(stratum);
    write_project(&out_dir, package_name, &main)
}
