use crate::flow::{Flow, Stratum, TransformationArgument};

use prettyplease;
use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};
use std::collections::{HashMap, HashSet};
use std::{fs, path::Path};
use syn::{File, parse2};

// ===================== Public API =====================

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

    let file_ts: TokenStream = quote! {
        use std::fs::File;
        use std::io::{BufRead, BufReader};

        use differential_dataflow::input::Input;
        use differential_dataflow::operators::*;
        use differential_dataflow::operators::iterate::Variable;

        use timely::dataflow::Scope;
        use timely::order::Product;

        type Diff = i64;

        fn main() {
            timely::execute_from_args(std::env::args(), |worker| {
                let peers = worker.peers();
                let index = worker.index();

                #lhs_binding =
                    worker.dataflow::<(), _, _>(|scope| {
                        #(#input_decls)*

                        // === Static (non-recursive) flows ===
                        #(#static_flow_stmts)*

                        // === Recursive block (if any) ===
                        #recursive_block

                        #ret_expr
                    });

                #(#ingest_stmts)*
                #(#close_stmts)*

                while worker.step() {}
            }).unwrap();
        }
    };

    let ast: File = parse2(file_ts).expect("valid token stream");
    prettyplease::unparse(&ast)
}

pub fn write_project(out_dir: &Path, package_name: &str, main_rs: &str) -> std::io::Result<()> {
    fs::create_dir_all(out_dir.join("src"))?;

    let cargo = format!(
        r#"
[package]
name = "{pkg}"
version = "0.1.0"
edition = "2021"

[dependencies]
timely = "0.24"
differential-dataflow = "0.17"
"#,
        pkg = package_name
    );

    fs::write(out_dir.join("Cargo.toml"), cargo.trim_start())?;
    fs::write(out_dir.join("src/main.rs"), main_rs)?;
    Ok(())
}

pub fn generate_project_at(
    out_parent: &Path,
    package_name: &str,
    stratum: &Stratum,
) -> std::io::Result<()> {
    let out_dir = out_parent.join(package_name);
    let main = generate_main(stratum);
    write_project(&out_dir, package_name, &main)
}

// ===================== Helpers (shared) =====================

/// Map input and output ids -> collection identifiers (inputs: c_<name>, outputs: o_<name>)
fn make_ident_map(s: &Stratum) -> HashMap<u64, Ident> {
    let mut m = HashMap::new();
    for (name, &(_arity, id)) in s.inputs() {
        m.entry(id)
            .or_insert_with(|| format_ident!("c_{}", sanitize(name)));
    }
    for (name, &id) in s.outputs() {
        m.entry(id)
            .or_insert_with(|| format_ident!("o_{}", sanitize(name)));
    }
    m
}

fn ordered_input_names(s: &Stratum) -> Vec<String> {
    let mut names: Vec<String> = s.inputs().keys().cloned().collect();
    names.sort_unstable();
    names
}

fn sanitize(raw: &str) -> String {
    raw.chars()
        .map(|c| if c.is_alphanumeric() { c } else { '_' })
        .collect()
}

fn id_to_var(id2ident: &HashMap<u64, Ident>, s: &Stratum, id: u64) -> Ident {
    if let Some(ident) = id2ident.get(&id) {
        return ident.clone();
    }
    format_ident!("t_{}", id)
}

/// Inside the scope: `let (h_<name>, c_<name>) = scope.new_collection::<_, Diff>();`
fn gen_input_decls(
    id2ident: &HashMap<u64, Ident>,
    input_order: &[String],
    s: &Stratum,
) -> Vec<TokenStream> {
    input_order
        .iter()
        .map(|name| {
            let (_arity, id) = s.inputs()[name];
            let coll = id2ident[&id].clone();
            let handle = format_ident!("h_{}", sanitize(name));
            quote! { let (#handle, #coll) = scope.new_collection::<_, Diff>(); }
        })
        .collect()
}

/// Handle binding (mutable) for ingestion updates.
fn build_handle_binding(input_order: &[String]) -> (TokenStream, TokenStream) {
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

/// Generate ingestion per input (arity columns, comma-separated)
fn gen_ingest_stmts(input_order: &[String], s: &Stratum) -> Vec<TokenStream> {
    input_order
        .iter()
        .map(|name| {
            let (arity, _id) = s.inputs()[name];
            let handle = format_ident!("h_{}", sanitize(name));
            let filelit = format!("{}.csv", name);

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
                        File::open(#filelit)
                            .unwrap_or_else(|e| panic!("failed to open {}: {}", #filelit, e))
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

fn gen_close_stmts(input_order: &[String]) -> Vec<TokenStream> {
    input_order
        .iter()
        .map(|name| {
            let handle = format_ident!("h_{}", sanitize(name));
            quote! { #handle.close(); }
        })
        .collect()
}

/// Row type from arity: 1 => u64, n>=2 => (u64, u64, ...)
fn row_type_tokens(arity: usize) -> TokenStream {
    if arity == 1 {
        quote! { u64 }
    } else {
        let tys = std::iter::repeat(quote! { u64 }).take(arity);
        quote! { ( #(#tys),* ) }
    }
}

/// Value type for KV value (tuple-ified):
/// 0 => (), 1 => (u64,), n>=2 => (u64, u64, ...)
fn val_type_tokens(arity: usize) -> TokenStream {
    match arity {
        0 => quote! { () },
        1 => quote! { (u64,) },
        n => {
            let tys = std::iter::repeat(quote! { u64 }).take(n);
            quote! { ( #(#tys),* ) }
        }
    }
}

/// Build row pattern + identifiers: 1 => `x0`; n>=2 => `(x0, x1, ...)`
fn row_pattern_and_fields(arity: usize) -> (TokenStream, Vec<Ident>) {
    let fields: Vec<_> = (0..arity).map(|i| format_ident!("x{}", i)).collect();
    let pat = if arity == 1 {
        let x0 = fields[0].clone();
        quote! { #x0 }
    } else {
        quote! { ( #(#fields),* ) }
    };
    (pat, fields)
}

/// Is the id an EDB row source (present in inputs)?
fn arity_of_id(s: &Stratum, id: u64) -> Option<usize> {
    s.inputs()
        .values()
        .find_map(|&(arity, this_id)| if this_id == id { Some(arity) } else { None })
}

// ===================== Arg builders =====================
//
// Row -> KV: keys become scalar when single field; values are tuples.

fn build_row_key_from_idxs(args: &[TransformationArgument], fields: &[Ident]) -> TokenStream {
    use TransformationArgument::*;
    let mut parts: Vec<TokenStream> = Vec::new();
    for a in args {
        match a {
            KV((_, idx)) => {
                let ident = fields.get(*idx).unwrap_or(&fields[0]);
                parts.push(quote! { #ident });
            }
            _ => {
                let x0 = &fields[0];
                parts.push(quote! { #x0 });
            }
        }
    }
    match parts.len() {
        0 => quote! { () },
        1 => parts.remove(0), // <-- scalar key
        _ => quote! { ( #(#parts),* ) },
    }
}

fn build_row_val_from_idxs(args: &[TransformationArgument], fields: &[Ident]) -> TokenStream {
    use TransformationArgument::*;
    let mut parts: Vec<TokenStream> = Vec::new();
    for a in args {
        match a {
            KV((_, idx)) => {
                let ident = fields.get(*idx).unwrap_or(&fields[0]);
                parts.push(quote! { #ident });
            }
            _ => {
                let x0 = &fields[0];
                parts.push(quote! { #x0 });
            }
        }
    }
    match parts.len() {
        0 => quote! { () },
        1 => {
            let p = parts.remove(0);
            quote! { ( #p, ) } // one-tuple for single value
        }
        _ => quote! { ( #(#parts),* ) },
    }
}

/// KV -> KV: keys may be scalar; values always tuples.
fn build_key_from_kv_args(args: &[TransformationArgument]) -> TokenStream {
    use TransformationArgument::*;
    let mut parts: Vec<TokenStream> = Vec::new();
    for a in args {
        match *a {
            KV((is_key, idx)) => {
                if is_key {
                    parts.push(quote! { k });
                } else {
                    let i = syn::Index::from(idx);
                    parts.push(quote! { v.#i });
                }
            }
            _ => parts.push(quote! { k }),
        }
    }
    match parts.len() {
        0 => quote! { () },
        1 => parts.remove(0), // scalar if 1-part
        _ => quote! { ( #(#parts),* ) },
    }
}

fn build_val_from_kv_args(args: &[TransformationArgument]) -> TokenStream {
    use TransformationArgument::*;
    let mut parts: Vec<TokenStream> = Vec::new();
    for a in args {
        match *a {
            KV((is_key, idx)) => {
                if is_key {
                    parts.push(quote! { k });
                } else {
                    let i = syn::Index::from(idx);
                    parts.push(quote! { v.#i });
                }
            }
            _ => parts.push(quote! { k }),
        }
    }
    match parts.len() {
        0 => quote! { () },
        1 => {
            let p = parts.remove(0);
            quote! { ( #p, ) }
        }
        _ => quote! { ( #(#parts),* ) },
    }
}

/// Join -> KV: use k, lv.#, rv.# as requested.
fn build_from_join_args_key(args: &[TransformationArgument]) -> TokenStream {
    build_from_join_args_common(args)
}
fn build_from_join_args_val(args: &[TransformationArgument]) -> TokenStream {
    build_from_join_args_common(args)
}
fn build_from_join_args_common(args: &[TransformationArgument]) -> TokenStream {
    use TransformationArgument::*;
    let mut parts: Vec<TokenStream> = Vec::new();
    for a in args {
        let ts = match *a {
            Jn((is_left, is_key, idx)) => {
                if is_key {
                    quote! { k }
                } else if is_left {
                    proj_tuple_field("lv", idx)
                } else {
                    proj_tuple_field("rv", idx)
                }
            }
            KV((is_key, idx)) => {
                if is_key {
                    quote! { k }
                } else {
                    proj_tuple_field("lv", idx) // default left
                }
            }
        };
        parts.push(ts);
    }
    match parts.len() {
        0 => quote! { () },
        1 => parts.remove(0),
        _ => quote! { ( #(#parts),* ) },
    }
}

fn proj_tuple_field(base: &str, idx: usize) -> TokenStream {
    let i = syn::Index::from(idx);
    let ident = Ident::new(base, proc_macro2::Span::call_site());
    quote! { #ident.#i }
}

// ===================== Static (non-recursive) flows =====================

fn gen_static_flows(id2ident: &HashMap<u64, Ident>, s: &Stratum) -> Vec<TokenStream> {
    let mut v = Vec::new();

    for f in s.flows() {
        let out_id = match f {
            Flow::KvToKv { output, .. } => *output,
            Flow::JoinKvKv { output, .. } => *output,
        };
        if is_rule_output(s, out_id) {
            continue; // handled in recursion
        }

        match f {
            // Row -> KV  OR  KV -> KV
            Flow::KvToKv {
                input,
                input_key_arity: _,
                input_value_arity: _,
                output,
                key,
                value,
            } => {
                let inp = id_to_var(id2ident, s, *input);
                let out = id_to_var(id2ident, s, *output);

                if let Some(arity) = arity_of_id(s, *input) {
                    let (row_pat, row_fields) = row_pattern_and_fields(arity);
                    let row_ty = row_type_tokens(arity);
                    let out_key = build_row_key_from_idxs(key, &row_fields);
                    let out_val = build_row_val_from_idxs(value, &row_fields);

                    v.push(quote! {
                        let #out = #inp
                            .flat_map(|#row_pat: #row_ty| std::iter::once( ( #out_key, #out_val ) ))
                            .inspect(|rec| eprintln!("[op][KvToKv->{}] {:?}", stringify!(#out), rec));
                    });
                } else {
                    let out_key = build_key_from_kv_args(key);
                    let out_val = build_val_from_kv_args(value);
                    v.push(quote! {
                        let #out = #inp
                            .map(|(k, v)| ( #out_key, #out_val ))
                            .inspect(|rec| eprintln!("[op][KvToKv->{}] {:?}", stringify!(#out), rec));
                    });
                }
            }

            // KV ⋈ KV on keys (annotate lv/rv value types)
            Flow::JoinKvKv {
                left,
                left_key_arity: _,
                left_value_arity,
                right,
                right_key_arity: _,
                right_value_arity,
                output,
                key,
                value,
            } => {
                let l = id_to_var(id2ident, s, *left);
                let r = id_to_var(id2ident, s, *right);
                let out = id_to_var(id2ident, s, *output);

                let l_val_ty = val_type_tokens(*left_value_arity);
                let r_val_ty = val_type_tokens(*right_value_arity);

                let out_key = build_from_join_args_key(key);
                let out_val = build_from_join_args_val(value);

                v.push(quote! {
                    let #out =
                        #l
                            .join_map(&#r, |k, lv: &#l_val_ty, rv: &#r_val_ty| {
                                let out_key = #out_key;
                                let out_val = #out_val;
                                (out_key, out_val)
                            })
                            .inspect(|rec| eprintln!("[op][JoinKvKv->{}] {:?}", stringify!(#out), rec));
                });
            }
        }
    }

    v
}

// ===================== Recursion support =====================

/// Map: idb_id -> [rule_output_id,...]
fn group_idb_contribs(s: &Stratum) -> HashMap<u64, Vec<u64>> {
    let mut g: HashMap<u64, Vec<u64>> = HashMap::new();
    for (&rule_out, &idb) in s.idbs() {
        g.entry(idb).or_default().push(rule_out);
    }
    for v in g.values_mut() {
        v.sort_unstable();
    }
    g
}

fn idb_ids(s: &Stratum) -> HashSet<u64> {
    s.idbs().values().copied().collect()
}

fn is_rule_output(s: &Stratum, out_id: u64) -> bool {
    s.idbs().contains_key(&out_id)
}

fn gen_iterative_block(id2ident: &HashMap<u64, Ident>, s: &Stratum) -> TokenStream {
    let idb_groups = group_idb_contribs(s);
    if idb_groups.is_empty() {
        return quote! {};
    }

    let mut idb_list: Vec<u64> = idb_groups.keys().copied().collect();
    idb_list.sort_unstable();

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
        .map(|(name, &(_arity, id))| {
            let coll = id2ident[&id].clone();
            let entered = format_ident!("{}_in", coll);
            quote! { let #entered = #coll.enter(inner); }
        })
        .collect();

    // EDB id -> entered name
    let idbs_set: HashSet<u64> = idb_ids(s);
    let mut entered_map: HashMap<u64, Ident> = HashMap::new();
    for (_name, &(_arity, id)) in s.inputs() {
        entered_map.insert(id, format_ident!("{}_in", id2ident[&id]));
    }

    // Build map from output id -> producing flow
    let mut flow_by_output: HashMap<u64, &Flow> = HashMap::new();
    for flow in s.flows() {
        let out_id = match flow {
            Flow::KvToKv { output, .. } | Flow::JoinKvKv { output, .. } => *output,
        };
        flow_by_output.insert(out_id, flow);
    }

    // Cache and defs for inner temps (created in `inner`)
    let mut inner_temp_cache: HashMap<u64, Ident> = HashMap::new();
    let mut inner_defs: Vec<TokenStream> = Vec::new();

    fn ensure_inner_rec(
        tid: u64,
        s: &Stratum,
        id2ident: &HashMap<u64, Ident>,
        idbs_set: &HashSet<u64>,
        entered_map: &HashMap<u64, Ident>,
        flow_by_output: &HashMap<u64, &Flow>,
        cache: &mut HashMap<u64, Ident>,
        defs: &mut Vec<TokenStream>,
    ) -> Ident {
        // IDB? return its Variable binding name.
        if idbs_set.contains(&tid) {
            return format_ident!("v_{}", tid);
        }
        // EDB? return entered collection name.
        if s.inputs().values().any(|&(_a, i)| i == tid) {
            return format_ident!("{}_in", id2ident[&tid]);
        }
        // Already built?
        if let Some(id) = cache.get(&tid) {
            return id.clone();
        }

        // Produce from its flow
        let produced_by = flow_by_output
            .get(&tid)
            .expect("temp used in recursion must be produced by some flow");
        let bind = format_ident!("t_{}", tid);

        match **produced_by {
            Flow::KvToKv {
                input,
                input_key_arity: _,
                input_value_arity: _,
                output: _,
                ref key,
                ref value,
            } => {
                let inp = ensure_inner_rec(
                    input,
                    s,
                    id2ident,
                    idbs_set,
                    entered_map,
                    flow_by_output,
                    cache,
                    defs,
                );

                if let Some(arity) = arity_of_id(s, input) {
                    let (row_pat, row_fields) = row_pattern_and_fields(arity);
                    let row_ty = row_type_tokens(arity);
                    let out_key = build_row_key_from_idxs(key, &row_fields);
                    let out_val = build_row_val_from_idxs(value, &row_fields);

                    defs.push(quote! {
                    let #bind = #inp
                        .flat_map(|#row_pat: #row_ty| std::iter::once(( #out_key, #out_val )))
                        .inspect(|rec| eprintln!("[op][KvToKv/inner ROW->KV->{}] {:?}", stringify!(#bind), rec));
                });
                } else {
                    let out_key = build_key_from_kv_args(key);
                    let out_val = build_val_from_kv_args(value);

                    defs.push(quote! {
                    let #bind = #inp
                        .map(|(k, v)| ( #out_key, #out_val ))
                        .inspect(|rec| eprintln!("[op][KvToKv/inner KV->KV->{}] {:?}", stringify!(#bind), rec));
                });
                }
            }

            Flow::JoinKvKv {
                left,
                left_key_arity: _,
                left_value_arity,
                right,
                right_key_arity: _,
                right_value_arity,
                output: _,
                ref key,
                ref value,
            } => {
                let l = ensure_inner_rec(
                    left,
                    s,
                    id2ident,
                    idbs_set,
                    entered_map,
                    flow_by_output,
                    cache,
                    defs,
                );
                let r = ensure_inner_rec(
                    right,
                    s,
                    id2ident,
                    idbs_set,
                    entered_map,
                    flow_by_output,
                    cache,
                    defs,
                );

                let l_val_ty = val_type_tokens(left_value_arity);
                let r_val_ty = val_type_tokens(right_value_arity);

                let out_key = build_from_join_args_key(key);
                let out_val = build_from_join_args_val(value);

                defs.push(quote! {
                let #bind =
                    #l
                        .join_map(&#r, |k, lv: &#l_val_ty, rv: &#r_val_ty| {
                            let out_key = #out_key;
                            let out_val = #out_val;
                            (out_key, out_val)
                        })
                        .inspect(|rec| eprintln!("[op][JoinKvKv/inner->{}] {:?}", stringify!(#bind), rec));
            });
            }
        }

        cache.insert(tid, bind.clone());
        bind
    }

    // Build the per-rule statements (consuming ensure_inner so dependencies exist first)
    let mut rule_stmts: Vec<TokenStream> = Vec::new();
    for f in s.flows() {
        let out_id = match f {
            Flow::KvToKv { output, .. } | Flow::JoinKvKv { output, .. } => *output,
        };
        if !is_rule_output(s, out_id) {
            continue;
        }

        match f {
            Flow::KvToKv {
                input,
                input_key_arity: _,
                input_value_arity: _,
                output,
                key,
                value,
            } => {
                let inp = ensure_inner_rec(
                    *input,
                    s,
                    id2ident,
                    &idbs_set,
                    &entered_map,
                    &flow_by_output,
                    &mut inner_temp_cache,
                    &mut inner_defs,
                );

                let bind = format_ident!("t_{}", output);

                if let Some(arity) = arity_of_id(s, *input) {
                    let (row_pat, row_fields) = row_pattern_and_fields(arity);
                    let row_ty = row_type_tokens(arity);
                    let out_key = build_row_key_from_idxs(key, &row_fields);
                    let out_val = build_row_val_from_idxs(value, &row_fields);

                    rule_stmts.push(quote! {
                        let #bind = #inp
                            .flat_map(|#row_pat: #row_ty| std::iter::once( ( #out_key, #out_val ) ))
                            .inspect(|rec| eprintln!("[op][KvToKv/inner ROW->KV->{}] {:?}", stringify!(#bind), rec));
                    });
                } else {
                    let out_key = build_key_from_kv_args(key);
                    let out_val = build_val_from_kv_args(value);

                    rule_stmts.push(quote! {
                        let #bind = #inp
                            .map(|(k, v)| ( #out_key, #out_val ))
                            .inspect(|rec| eprintln!("[op][KvToKv/inner KV->KV->{}] {:?}", stringify!(#bind), rec));
                    });
                }
            }

            Flow::JoinKvKv {
                left,
                left_key_arity: _,
                left_value_arity,
                right,
                right_key_arity: _,
                right_value_arity,
                output,
                key,
                value,
            } => {
                let l = ensure_inner_rec(
                    *left,
                    s,
                    id2ident,
                    &idbs_set,
                    &entered_map,
                    &flow_by_output,
                    &mut inner_temp_cache,
                    &mut inner_defs,
                );
                let r = ensure_inner_rec(
                    *right,
                    s,
                    id2ident,
                    &idbs_set,
                    &entered_map,
                    &flow_by_output,
                    &mut inner_temp_cache,
                    &mut inner_defs,
                );

                let bind = format_ident!("t_{}", output);

                let l_val_ty = val_type_tokens(*left_value_arity);
                let r_val_ty = val_type_tokens(*right_value_arity);

                let out_key = build_from_join_args_key(key);
                let out_val = build_from_join_args_val(value);

                rule_stmts.push(quote! {
                    let #bind =
                        #l
                            .join_map(&#r, |k, lv: &#l_val_ty, rv: &#r_val_ty| {
                                let out_key = #out_key;
                                let out_val = #out_val;
                                (out_key, out_val)
                            })
                            .inspect(|rec| eprintln!("[op][JoinKvKv/inner->{}] {:?}", stringify!(#bind), rec));
                });
            }
        }
    }

    // Per-IDB: union all rules and reduce to set semantics
    let mut union_stmts: Vec<TokenStream> = Vec::new();
    for (idb_idx, idb) in idb_list.iter().enumerate() {
        let next_name = &n_names[idb_idx];
        let mut outs: Vec<Ident> = Vec::new();
        if let Some(rs) = idb_groups.get(idb) {
            for rid in rs {
                outs.push(format_ident!("t_{}", rid));
            }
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
                .inspect(|rec| eprintln!("[idb][{}] {:?}", stringify!(#next_name), rec));
        });
    }

    let set_stmts: Vec<TokenStream> = v_names
        .iter()
        .zip(n_names.iter())
        .map(|(v, n)| quote! { #v.set(&#n); })
        .collect();

    let vars_new: Vec<TokenStream> = v_names
        .iter()
        .map(|v| quote! { let #v = Variable::new(inner, Product::new(Default::default(), 1)); })
        .collect();

    let leaves: Vec<TokenStream> = n_names.iter().map(|n| quote! { #n.leave() }).collect();

    quote! {
        let _rec_outputs = scope.iterative::<u64, _, _>(|inner| {
            #(#enter_stmts)*

            #(#vars_new)*

            // make sure all inner temps exist before rules
            #(#inner_defs)*

            // per-rule pipelines
            #(#rule_stmts)*

            // unions per IDB
            #(#union_stmts)*

            // feedback
            #(#set_stmts)*

            ( #(#leaves),* )
        });
    }
}
