use std::{
    collections::{HashMap, HashSet},
    hash::Hash,
};

#[derive(Debug, Copy, Clone, Hash, PartialEq, Eq)]
pub enum TransformationArgument {
    /// Key-Value transformation from input stream (key/value, index)
    KV((bool, usize)),

    /// Join transformation from input streams (left/right, key/value, index)
    Jn((bool, bool, usize)),
}

// Helper functions for creating transformation arguments
impl TransformationArgument {
    /// Create a KV transformation argument directly
    pub fn kv(is_key: bool, index: usize) -> Self {
        Self::KV((is_key, index))
    }

    /// Create a Jn transformation argument directly
    pub fn jn(is_left: bool, is_key: bool, index: usize) -> Self {
        Self::Jn((is_left, is_key, index))
    }
}

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub enum Flow {
    /// Join two key-value streams
    JoinKvKv {
        left: u64,
        left_key_arity: usize,
        left_value_arity: usize,
        right: u64,
        right_key_arity: usize,
        right_value_arity: usize,
        output: u64,
        key: Vec<TransformationArgument>,
        value: Vec<TransformationArgument>,
    },

    /// Map
    KvToKv {
        input: u64,
        input_key_arity: usize,
        input_value_arity: usize,
        output: u64,
        key: Vec<TransformationArgument>,
        value: Vec<TransformationArgument>,
    },

    RowToKv {
        input: u64,
        input_arity: usize,
        output: u64,
        key: Vec<TransformationArgument>,
        value: Vec<TransformationArgument>,
    },
}

impl Flow {
    /// Create a new JoinKvKv flow
    pub fn join_kv_kv(
        left: u64,
        left_key_arity: usize,
        left_value_arity: usize,
        right: u64,
        right_key_arity: usize,
        right_value_arity: usize,
        output: u64,
        key: Vec<TransformationArgument>,
        value: Vec<TransformationArgument>,
    ) -> Self {
        Self::JoinKvKv {
            left,
            left_key_arity,
            left_value_arity,
            right,
            right_key_arity,
            right_value_arity,
            output,
            key,
            value,
        }
    }

    pub fn kv_to_kv(
        input: u64,
        input_key_arity: usize,
        input_value_arity: usize,
        output: u64,
        key: Vec<TransformationArgument>,
        value: Vec<TransformationArgument>,
    ) -> Self {
        Self::KvToKv {
            input,
            input_key_arity,
            input_value_arity,
            output,
            key,
            value,
        }
    }

    /// Convenience: the output id produced by this flow
    pub fn output(&self) -> u64 {
        match self {
            Self::RowToKv { output, .. }
            | Self::KvToKv { output, .. }
            | Self::JoinKvKv { output, .. } => *output,
        }
    }
}

/// How to parse input CSV fields for an input relation.
#[derive(Debug, Copy, Clone, Hash, Eq, PartialEq)]
pub enum InputType {
    /// Parse each field as u64 (default)
    Numeric,
    /// Parse each field as owned String
    Text,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Stratum {
    // inputs: name -> (arity, id, read_path, parse_type)
    inputs: HashMap<String, (usize, u64, String, InputType)>,
    // outputs: name -> (id, write_path)
    outputs: HashMap<String, (u64, String)>,
    flows: Vec<Flow>,
    recursive: bool,
    // IDB wiring: idb_id -> list of contributing rule output ids
    idbs: HashMap<u64, Vec<u64>>,
}

impl Stratum {
    /// Create a new empty stratum
    pub fn new() -> Self {
        Self {
            inputs: HashMap::new(),
            outputs: HashMap::new(),
            flows: Vec::new(),
            recursive: false,
            idbs: HashMap::new(),
        }
    }

    /// Chainable builder: add input
    pub fn with_input(mut self, name: impl Into<String>, size: usize, id: u64) -> Self {
        let n = name.into();
        let default_path = format!("../{}.csv", n);
        self.inputs
            .insert(n, (size, id, default_path, InputType::Numeric));
        self
    }

    /// Add an input with an explicit parse type (Numeric or Text).
    pub fn with_input_typed(
        mut self,
        name: impl Into<String>,
        size: usize,
        id: u64,
        input_type: InputType,
    ) -> Self {
        let n = name.into();
        let default_path = format!("../{}.csv", n);
        self.inputs.insert(n, (size, id, default_path, input_type));
        self
    }

    /// Chainable builder: add output
    pub fn with_output(mut self, name: impl Into<String>, id: u64) -> Self {
        let n = name.into();
        let default_path = format!("./{}.csv", n);
        self.outputs.insert(n, (id, default_path));
        self
    }

    /// Chainable builder: set an input's read path (e.g., "../arc.csv").
    pub fn with_input_path(mut self, name: impl Into<String>, path: impl Into<String>) -> Self {
        let n = name.into();
        let p = path.into();
        self.inputs
            .entry(n.clone())
            .and_modify(|e| e.2 = p.clone())
            .or_insert((0, 0, p, InputType::Numeric));
        self
    }

    /// Chainable builder: set an output's write path (e.g., "./out.csv").
    pub fn with_output_path(mut self, name: impl Into<String>, path: impl Into<String>) -> Self {
        let n = name.into();
        let p = path.into();
        self.outputs
            .entry(n.clone())
            .and_modify(|e| e.1 = p.clone())
            .or_insert((0, p));
        self
    }

    /// Chainable builder: set input parse type (e.g., StringHash) for a named input.
    pub fn with_input_type(mut self, name: impl Into<String>, input_type: InputType) -> Self {
        let n = name.into();
        self.inputs
            .entry(n.clone())
            .and_modify(|e| e.3 = input_type)
            .or_insert((0, 0, String::new(), input_type));
        self
    }

    /// Chainable builder: add flow
    pub fn with_flow(mut self, flow: Flow) -> Self {
        self.flows.push(flow);
        self
    }

    pub fn with_recursive(mut self, recursive: bool) -> Self {
        self.recursive = recursive;
        self
    }

    /// Chainable builder: declare that a rule output `contrib_id` contributes to `idb_id`.
    /// This accumulates multiple contributors into a Vec.
    pub fn with_idb(mut self, contrib_id: u64, idb_id: u64) -> Self {
        self.idbs.entry(idb_id).or_default().push(contrib_id);
        self
    }

    pub fn recursive(&self) -> bool {
        self.recursive
    }

    pub fn idbs(&self) -> &HashMap<u64, Vec<u64>> {
        &self.idbs
    }

    /// Convenience: return the set of IDB ids present in this stratum.
    pub fn idb_ids_set(&self) -> HashSet<u64> {
        self.idbs.keys().copied().collect()
    }

    /// Convenience: return the set of rule output ids that contribute to any IDB.
    pub fn idb_contributors_set(&self) -> HashSet<u64> {
        self.idbs.values().flat_map(|v| v.iter().copied()).collect()
    }

    /// Convenience: check if a given output id contributes to some IDB.
    pub fn is_idb_contributor(&self, out_id: u64) -> bool {
        self.idbs.values().any(|v| v.iter().any(|&x| x == out_id))
    }

    /// Deterministic view: returns pairs (idb_id, sorted contributor output ids),
    /// with the outer sequence sorted by idb_id ascending.
    pub fn idb_groups_sorted(&self) -> Vec<(u64, Vec<u64>)> {
        let mut ids: Vec<u64> = self.idbs.keys().copied().collect();
        ids.sort_unstable();
        ids.into_iter()
            .map(|k| {
                let mut v = self.idbs.get(&k).cloned().unwrap_or_default();
                v.sort_unstable();
                (k, v)
            })
            .collect()
    }

    /// Getters
    pub fn inputs(&self) -> &HashMap<String, (usize, u64, String, InputType)> {
        &self.inputs
    }
    pub fn outputs(&self) -> &HashMap<String, (u64, String)> {
        &self.outputs
    }
    pub fn flows(&self) -> &Vec<Flow> {
        &self.flows
    }
}

impl Default for Stratum {
    fn default() -> Self {
        Self::new()
    }
}
