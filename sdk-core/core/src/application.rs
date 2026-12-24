//! The functions of an artifact.

use alloc::{collections::BTreeMap, format, string::String, sync::Arc};

use prost::Message;
use sha2::{Digest, Sha256};

use crate::proto::mz_workflows_contracts::{self as pb, Function, function::Kind};

const VERSION: u32 = 1;

pub struct Application {
    /// The ID of the artifact. The runtime accepts only a worker with the ID of its own artifact.
    pub fingerprint: String,
    pub functions: BTreeMap<String, Arc<Function>>,
}

impl Application {
    /// Check what a session relies on: the exact encoding, and that every call leads to a compute.
    ///
    /// The runtime checks the other declarations before it installs an artifact, and the fingerprint
    /// shows that this is the same one.
    pub fn open(raw: &[u8]) -> Result<Self, &'static str> {
        let app = pb::Application::decode(raw).map_err(|_| "the artifact is not an application")?;
        if app.version != VERSION {
            return Err("the version of the artifact is not supported");
        }
        // This also finds unknown fields, which could change what the application means.
        if app.encode_to_vec() != raw {
            return Err("the artifact does not have the canonical encoding");
        }
        if app.build.is_empty() {
            return Err("the artifact has no build");
        }
        if !app.functions.is_sorted_by(|a, b| a.name < b.name) {
            return Err("the functions of the artifact are not unique and sorted");
        }
        let functions: BTreeMap<_, _> = app
            .functions
            .into_iter()
            .map(|function| (function.name.clone(), Arc::new(function)))
            .collect();
        let is_compute = |name: &String| {
            functions
                .get(name)
                .is_some_and(|function| matches!(function.kind, Some(Kind::Compute(_))))
        };
        for function in functions.values() {
            if function.kind.is_none() {
                return Err("a function of the artifact has no kind");
            }
            if !function.calls.iter().all(is_compute) {
                return Err("a function of the artifact calls something that is not a compute");
            }
        }
        let fingerprint = format!("{:x}", Sha256::digest(raw));
        Ok(Self {
            fingerprint,
            functions,
        })
    }
}
