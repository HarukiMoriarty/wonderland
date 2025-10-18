use std::{collections::HashMap, hash::Hash};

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
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Stratum {
    inputs: HashMap<String, (usize, u64)>,
    outputs: HashMap<String, u64>,
    flows: Vec<Flow>,
    recursive: bool,
    idbs: HashMap<u64, u64>,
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
        self.inputs.insert(name.into(), (size, id));
        self
    }

    /// Chainable builder: add output
    pub fn with_output(mut self, name: impl Into<String>, id: u64) -> Self {
        self.outputs.insert(name.into(), id);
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

    pub fn with_idb(mut self, id: u64, version: u64) -> Self {
        self.idbs.insert(id, version);
        self
    }

    pub fn recursive(&self) -> bool {
        self.recursive
    }

    pub fn idbs(&self) -> &HashMap<u64, u64> {
        &self.idbs
    }

    /// Getters
    pub fn inputs(&self) -> &HashMap<String, (usize, u64)> {
        &self.inputs
    }
    pub fn outputs(&self) -> &HashMap<String, u64> {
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
