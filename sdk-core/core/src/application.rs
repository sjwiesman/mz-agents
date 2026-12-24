//! The functions of an artifact.

use alloc::{collections::BTreeMap, format, string::String, sync::Arc};

use prost::Message;
use sha2::{Digest, Sha256};

use crate::proto::mz_workflows_contracts::{self as pb, Function};

use crate::validation;

pub struct Application {
    /// The ID of the artifact. The runtime accepts only a worker with the ID of its own artifact.
    pub fingerprint: String,
    pub functions: BTreeMap<String, Arc<Function>>,
}

impl Application {
    /// A prebuilt artifact must already pass all checks. Rewriting it would change the hello.
    pub fn open(raw: &[u8]) -> Result<Self, &'static str> {
        let app = pb::Application::decode(raw).map_err(|_| "the artifact is not an application")?;
        if app.encode_to_vec() != raw {
            return Err("the artifact does not have the canonical encoding");
        }
        validation::validate(&app).map_err(|_| "the application is invalid")?;
        let functions: BTreeMap<_, _> = app
            .functions
            .into_iter()
            .map(|function| (function.name.clone(), Arc::new(function)))
            .collect();
        let fingerprint = format!("{:x}", Sha256::digest(raw));
        Ok(Self {
            fingerprint,
            functions,
        })
    }
}
