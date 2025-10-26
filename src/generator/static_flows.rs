use crate::flow::{Flow, InputType, Stratum};
use proc_macro2::{Ident, TokenStream};
use quote::quote;
use std::collections::HashMap;

use super::args::{
    build_key_val_from_join_args, build_key_val_from_kv_args, build_key_val_from_row_args,
};
use super::helpers::{id_to_var, row_pattern_and_fields, row_type_tokens};
/// Generate the non-recursive (static) differential dataflow pipelines.
pub fn gen_static_flows(id2ident: &HashMap<u64, Ident>, s: &Stratum) -> Vec<TokenStream> {
    let mut v = Vec::new();
    // Stratum-scoped cache of arrangements; emit arrange_by_key just before first use.
    let mut arranged_map: HashMap<u64, Ident> = HashMap::new();

    for f in s.flows() {
        match f {
            // Row -> KV
            Flow::RowToKv {
                input,
                input_arity,
                output,
                key,
                value,
            } => {
                let inp = id_to_var(id2ident, s, *input);
                let out = id_to_var(id2ident, s, *output);

                let (row_pat, row_fields) = row_pattern_and_fields(*input_arity);
                let itype = s
                    .inputs()
                    .values()
                    .find_map(|t| if t.1 == *input { Some(t.3) } else { None })
                    .unwrap_or(InputType::Numeric);
                let row_ty = row_type_tokens(itype, *input_arity);
                let out_key = build_key_val_from_row_args(key, &row_fields);
                let out_val = build_key_val_from_row_args(value, &row_fields);

                v.push(quote! {
                    let #out = #inp
                        .flat_map(|#row_pat: #row_ty| std::iter::once( ( #out_key, #out_val ) ))
                        .inspect(|rec| eprintln!("[op][RowToKv->{}] {:?}", stringify!(#out), rec));
                });
            }

            // KV -> KV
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

                let out_key = build_key_val_from_kv_args(key);
                let out_val = build_key_val_from_kv_args(value);
                v.push(quote! {
                    let #out = #inp
                        .flat_map(|(k, v)| std::iter::once( ( #out_key, #out_val ) ))
                        .inspect(|rec| eprintln!("[op][KvToKv->{}] {:?}", stringify!(#out), rec));
                });
            }

            // KV ⋈ KV on keys (annotate lv/rv value types)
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
                // Arrange inputs on first use, then reuse the arranged names.
                let l_base = id_to_var(id2ident, s, *left);
                let r_base = id_to_var(id2ident, s, *right);

                let l = if let Some(arr) = arranged_map.get(left).cloned() {
                    arr
                } else {
                    let arr = quote::format_ident!("{}_arr", l_base);
                    v.push(quote! { let #arr = #l_base.arrange_by_key(); });
                    arranged_map.insert(*left, arr.clone());
                    arr
                };

                let r = if let Some(arr) = arranged_map.get(right).cloned() {
                    arr
                } else {
                    let arr = quote::format_ident!("{}_arr", r_base);
                    v.push(quote! { let #arr = #r_base.arrange_by_key(); });
                    arranged_map.insert(*right, arr.clone());
                    arr
                };
                let out = id_to_var(id2ident, s, *output);

                let out_key = build_key_val_from_join_args(key);
                let out_val = build_key_val_from_join_args(value);

                v.push(quote! {
                    let #out =
                        #l
                            .join_core(&#r, |k, lv, rv| {
                                let out_key = #out_key;
                                let out_val = #out_val;
                                Some((out_key, out_val))
                            })
                            .inspect(|rec| eprintln!("[op][JoinKvKv/core->{}] {:?}", stringify!(#out), rec));
                });
            }
        }
    }

    print!("Generated static flows:\n{}\n", quote! { #(#v)* });
    v
}
