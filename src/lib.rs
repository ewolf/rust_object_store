pub mod silo;
pub mod recycle_silo;
pub mod record_store;
pub mod object_store;

use crate::object_store::*;
use std::collections::HashMap;
use recordstore_macros::*;

init_objects!();

#[derive(Serialize, Deserialize, Getters, Debug, Clone)]
pub struct RefVec {
    pub vec: Vec<Ref>,
}

#[derive(Serialize, Deserialize, Getters, Debug, Clone)]
struct U32Vec {
    vec: Vec<u32>,
}

#[derive(Serialize, Deserialize, Getters, Debug, Clone)]
struct U32HashMap {
    hash: HashMap<u32,u32>,
}

#[derive(Serialize, Deserialize, Getters, Debug, Clone)]
struct U32F32HashMap {
    hash: HashMap<u32,f32>,
}

