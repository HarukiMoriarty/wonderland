use crate::flow::InputType;
use crate::flow::Stratum;
use proc_macro2::Ident;
use quote::{format_ident, quote};
use std::collections::HashMap;

/// Map input and output ids -> collection identifiers (inputs: `c_<name>`, outputs: `o_<name>`).
///
/// Used to give stable, readable names to collections while generating code.
pub fn make_ident_map(s: &Stratum) -> HashMap<u64, Ident> {
    let mut m = HashMap::new();
    for (name, (_arity, id, _path, _itype)) in s.inputs() {
        let id = *id;
        m.entry(id)
            .or_insert_with(|| format_ident!("c_{}", sanitize(name)));
    }
    for (name, (id, _path)) in s.outputs() {
        let id = *id;
        m.entry(id)
            .or_insert_with(|| format_ident!("o_{}", sanitize(name)));
    }
    m
}

/// Return input names in a stable (alphabetical) order.
pub fn ordered_input_names(s: &Stratum) -> Vec<String> {
    let mut names: Vec<String> = s.inputs().keys().cloned().collect();
    names.sort_unstable();
    names
}

/// Replace non-alphanumeric characters with `_` to form a valid identifier segment.
pub fn sanitize(raw: &str) -> String {
    raw.chars()
        .map(|c| if c.is_alphanumeric() { c } else { '_' })
        .collect()
}

/// Lookup the variable name for a given collection id, or fall back to `t_<id>`.
pub fn id_to_var(id2ident: &HashMap<u64, Ident>, _s: &Stratum, id: u64) -> Ident {
    id2ident
        .get(&id)
        .cloned()
        .unwrap_or_else(|| format_ident!("t_{}", id))
}

/// Key-Value Type (tuple-ified) used for KV values and join annotations:
/// - Numeric: () | (u64,) | (u64, u64, ...)
/// - Text:    () | (String,) | (String, String, ...)
pub fn key_value_type_tokens(input_type: InputType, arity: usize) -> proc_macro2::TokenStream {
    match input_type {
        InputType::Numeric => match arity {
            0 => quote! { () },
            1 => quote! { (u64,) },
            n => {
                let tys = std::iter::repeat(quote! { u64 }).take(n);
                quote! { ( #(#tys),* ) }
            }
        },
        InputType::Text => match arity {
            0 => quote! { () },
            1 => quote! { (String,) },
            n => {
                let tys = std::iter::repeat(quote! { String }).take(n);
                quote! { ( #(#tys),* ) }
            }
        },
    }
}

/// EDB Row type tokens based on the configured InputType:
/// - Numeric: () | u64 | (u64, u64, ...)
/// - Text:    () | String | (String, String, ...)
pub fn row_type_tokens(input_type: InputType, arity: usize) -> proc_macro2::TokenStream {
    match input_type {
        InputType::Numeric => match arity {
            0 => quote! { () },
            1 => quote! { u64 },
            n => {
                let tys = std::iter::repeat(quote! { u64 }).take(n);
                quote! { ( #(#tys),* ) }
            }
        },
        InputType::Text => match arity {
            0 => quote! { () },
            1 => quote! { String },
            n => {
                let tys = std::iter::repeat(quote! { String }).take(n);
                quote! { ( #(#tys),* ) }
            }
        },
    }
}

/// Build row pattern + identifiers from an arity.
/// - 1 => `x0`
/// - n≥2 => `(x0, x1, ...)`
pub fn row_pattern_and_fields(arity: usize) -> (proc_macro2::TokenStream, Vec<Ident>) {
    let fields: Vec<_> = (0..arity).map(|i| format_ident!("x{}", i)).collect();
    let pat = if arity == 1 {
        let x0 = fields[0].clone();
        quote! { #x0 }
    } else {
        quote! { ( #(#fields),* ) }
    };
    (pat, fields)
}
