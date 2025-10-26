use crate::flow::{Flow, InputType, Stratum};
use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};
use std::collections::HashMap;

use super::args::{
    build_key_val_from_join_args, build_key_val_from_kv_args, build_key_val_from_row_args,
};
use super::helpers::{row_pattern_and_fields, row_type_tokens};

// With Stratum providing idb -> [rule_outputs], we can use it directly. Given the
// user guarantees flow order (producers before consumers), we can generate code
// in a single forward pass without recursive ensure logic.

/// Generate the iterative block for recursive rules (IDBs).
pub fn gen_iterative_block(id2ident: &HashMap<u64, Ident>, s: &Stratum) -> TokenStream {
    // Deterministic IDB groups from Stratum
    let idb_groups_sorted = s.idb_groups_sorted();
    if idb_groups_sorted.is_empty() {
        return quote! {};
    }

    let idb_list: Vec<u64> = idb_groups_sorted.iter().map(|(idb, _)| *idb).collect();

    let v_names: Vec<_> = idb_list
        .iter()
        .map(|idb| format_ident!("v_{}", idb))
        .collect();
    let n_names: Vec<_> = idb_list
        .iter()
        .map(|idb| format_ident!("n_{}", idb))
        .collect();

    // Enter EDBs once
    let enter_stmts: Vec<TokenStream> = s
        .inputs()
        .iter()
        .map(|(_name, (_arity, id, _path, _itype))| {
            let id = *id;
            let coll = id2ident[&id].clone();
            let entered = format_ident!("{}_in", coll);
            quote! { let #entered = #coll.enter(inner); }
        })
        .collect();

    // Single-pass flow generation with simple caches
    let mut arranged_map: HashMap<u64, Ident> = HashMap::new();
    let mut current: HashMap<u64, Ident> = HashMap::new();

    // Seed current with EDBs and IDBs
    for (_name, (_arity, id, _path, _itype)) in s.inputs() {
        current.insert(*id, format_ident!("{}_in", id2ident[id]));
    }
    for idb in &idb_list {
        current.insert(*idb, format_ident!("v_{}", idb));
    }

    // Emit all flow pipelines in order; joins arrange just-in-time.
    let mut flow_stmts: Vec<TokenStream> = Vec::new();
    for f in s.flows() {
        match f {
            Flow::RowToKv {
                input,
                input_arity,
                output,
                key,
                value,
            } => {
                let inp = current[input].clone();
                let bind = format_ident!("t_{}", output);
                let (row_pat, row_fields) = row_pattern_and_fields(*input_arity);
                let itype = s
                    .inputs()
                    .values()
                    .find_map(|t| if t.1 == *input { Some(t.3) } else { None })
                    .unwrap_or(InputType::Numeric);
                let row_ty = row_type_tokens(itype, *input_arity);
                let out_key = build_key_val_from_row_args(key, &row_fields);
                let out_val = build_key_val_from_row_args(value, &row_fields);

                flow_stmts.push(quote! {
                    let #bind = #inp
                        .flat_map(|#row_pat: #row_ty| std::iter::once(( #out_key, #out_val )))
                        .inspect(|_| { static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0); 
                                      let count = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                                      if count % 1000 == 0 { eprintln!("[op][RowToKv/inner->{}] {} records", stringify!(#bind), count); } });
                });

                current.insert(*output, bind);
            }
            Flow::KvToKv {
                input,
                input_key_arity: _,
                input_value_arity: _,
                output,
                key,
                value,
            } => {
                let inp = current[input].clone();
                let bind = format_ident!("t_{}", output);
                let out_key = build_key_val_from_kv_args(key);
                let out_val = build_key_val_from_kv_args(value);
                flow_stmts.push(quote! {
                    let #bind = #inp
                        .flat_map(|(k, v)| std::iter::once( ( #out_key, #out_val ) ))
                        .inspect(|_| { static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0); 
                                      let count = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                                      if count % 1000 == 0 { eprintln!("[op][KvToKv/inner KV->KV->{}] {} records", stringify!(#bind), count); } });
                });
                current.insert(*output, bind);
            }
            Flow::JoinKvKv {
                left,
                left_key_arity: _,
                left_value_arity: _,
                right,
                right_key_arity: _,
                right_value_arity: _,
                output,
                key,
                value,
            } => {
                let l = current[left].clone();
                let r = current[right].clone();
                let bind = format_ident!("t_{}", output);

                // Arrange just-in-time (once per id)
                let l_arr = if let Some(arr) = arranged_map.get(left).cloned() {
                    arr
                } else {
                    let arr = format_ident!("{}_arr", l);
                    flow_stmts.push(quote! { let #arr = #l.arrange_by_key(); });
                    arranged_map.insert(*left, arr.clone());
                    arr
                };
                let r_arr = if let Some(arr) = arranged_map.get(right).cloned() {
                    arr
                } else {
                    let arr = format_ident!("{}_arr", r);
                    flow_stmts.push(quote! { let #arr = #r.arrange_by_key(); });
                    arranged_map.insert(*right, arr.clone());
                    arr
                };

                let out_key = build_key_val_from_join_args(key);
                let out_val = build_key_val_from_join_args(value);

                flow_stmts.push(quote! {
                    let #bind =
                        #l_arr
                            .join_core(&#r_arr, |k, lv, rv| {
                                let out_key = #out_key;
                                let out_val = #out_val;
                                Some((out_key, out_val))
                            })
                            .inspect(|_| { static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0); 
                                          let count = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                                          if count % 1000 == 0 { eprintln!("[op][JoinKvKv/inner->{}] {} records", stringify!(#bind), count); } });
                });

                current.insert(*output, bind);
            }
        }
    }

    // Per-IDB: union all rules and reduce to set semantics
    let mut union_stmts: Vec<TokenStream> = Vec::new();
    for (idb_idx, (_idb, rs)) in idb_groups_sorted.iter().enumerate() {
        let next_name = &n_names[idb_idx];
        let mut outs: Vec<Ident> = Vec::new();
        for rid in rs {
            outs.push(format_ident!("t_{}", rid));
        }
        let concat_expr = if outs.is_empty() {
            quote! {
                differential_dataflow::collection::Collection::<_, (u64, ()), Diff>::empty(inner)
            }
        } else {
            let head = outs[0].clone();
            let tail = &outs[1..];
            let mut expr: TokenStream = quote! { #head };
            for t in tail {
                expr = quote! { #expr.concat(&#t) };
            }
            expr
        };

        union_stmts.push(quote! {
            let #next_name = #concat_expr
                .reduce(|_k, _in, out| out.push(((), 1))) // set semantics
                .inspect(|_| { static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0); 
                              let count = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                              if count % 1000 == 0 { eprintln!("[idb][{}] {} records", stringify!(#next_name), count); } });
        });
    }

    let set_stmts: Vec<TokenStream> = v_names
        .iter()
        .zip(n_names.iter())
        .map(|(v, n)| quote! { #v.set(&#n); })
        .collect();

    let vars_new: Vec<TokenStream> = v_names
        .iter()
        .map(|v| quote! { let #v = Variable::new(inner, timely::order::Product::new(Default::default(), 1)); })
        .collect();

    let leaves: Vec<TokenStream> = n_names.iter().map(|n| quote! { #n.leave() }).collect();

    quote! {
        let _rec_outputs = scope.iterative::<u64, _, _>(|inner| {
            #(#enter_stmts)*

            #(#vars_new)*

            // all flow pipelines
            #(#flow_stmts)*

            // unions per IDB
            #(#union_stmts)*

            // feedback
            #(#set_stmts)*

            ( #(#leaves),* )
        });
    }
}
