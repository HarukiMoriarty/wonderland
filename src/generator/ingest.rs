//! Codegen for input ingestion inside a timely scope.
//!
//! Responsibilities:
//! - Declare per-input (handle, collection) pairs.
//! - Provide a mutable binding for handles.
//! - Generate per-input CSV readers based on configured paths.
//! - Close all handles at the end of ingestion.

use crate::flow::Stratum;
use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};
use std::collections::HashMap;

use super::helpers::sanitize;

/// Declare inputs as `(handle, collection)` pairs:
/// `let (h_<name>, c_<name>) = scope.new_collection::<_, Diff>();`
pub fn gen_input_decls(
    id2ident: &HashMap<u64, Ident>,
    input_order: &[String],
    s: &Stratum,
) -> Vec<TokenStream> {
    input_order
        .iter()
        .map(|name| {
            let (_arity, id, _path) = &s.inputs()[name];
            let id = *id;
            let coll = id2ident[&id].clone();
            let handle = format_ident!("h_{}", sanitize(name));
            quote! { let (#handle, #coll) = scope.new_collection::<_, Diff>(); }
        })
        .collect()
}

/// Create a single binding for one or more handles, returning:
/// - the `let` binding TokenStream used in code,
/// - an expression TokenStream referencing the handle(s).
pub fn build_handle_binding(input_order: &[String]) -> (TokenStream, TokenStream) {
    match input_order.len() {
        0 => (quote! { let _ret }, quote! { () }),
        1 => {
            let h = format_ident!("h_{}", sanitize(&input_order[0]));
            (quote! { let mut #h }, quote! { #h })
        }
        _ => {
            let hs: Vec<_> = input_order
                .iter()
                .map(|n| format_ident!("h_{}", sanitize(n)))
                .collect();
            let muts: Vec<_> = hs.iter().map(|h| quote! { mut #h }).collect();
            (quote! { let ( #(#muts),* ) }, quote! { ( #(#hs),* ) })
        }
    }
}

/// Generate CSV ingestion loops per input, using the configured file paths.
///
/// Each input is sharded on its first field to distribute records across workers.
pub fn gen_ingest_stmts(input_order: &[String], s: &Stratum) -> Vec<TokenStream> {
    input_order
        .iter()
        .map(|name| {
            let (arity, _id, path) = &s.inputs()[name];
            let arity = *arity;
            let handle = format_ident!("h_{}", sanitize(name));
            let path_lit = path.clone();

            let field_idents: Vec<Ident> = (0..arity).map(|i| format_ident!("f{}", i)).collect();

            let parse_stmts: Vec<TokenStream> = field_idents
                .iter()
                .enumerate()
                .map(|(i, ident)| {
                    let miss = format!("missing field {}", i);
                    let bad = format!("bad field {}", i);
                    quote! {
                        let #ident: u64 = tuple.next().expect(#miss).parse().expect(#bad);
                    }
                })
                .collect();

            let shard_key = field_idents[0].clone();

            let elem_expr = if arity == 1 {
                quote! { #shard_key }
            } else {
                quote! { ( #(#field_idents),* ) }
            };

            quote! {
                {
                    let reader = BufReader::new(
                        File::open(#path_lit)
                            .unwrap_or_else(|e| panic!("failed to open {}: {}", #path_lit, e))
                    );
                    for line in reader.lines() {
                        let line = line.expect("read error");
                        let mut tuple = line.split(',');
                        #(#parse_stmts)*

                        if (#shard_key as usize) % peers == index {
                            #handle.update(#elem_expr, 1i64);
                        }
                    }
                }
            }
        })
        .collect()
}

/// Close all input handles (end of ingestion).
pub fn gen_close_stmts(input_order: &[String]) -> Vec<TokenStream> {
    input_order
        .iter()
        .map(|name| {
            let handle = format_ident!("h_{}", sanitize(name));
            quote! { #handle.close(); }
        })
        .collect()
}
