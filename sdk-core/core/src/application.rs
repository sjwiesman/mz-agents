//! The declarations of an artifact.

use alloc::{collections::BTreeMap, format, string::String, sync::Arc};
use core::mem;

use prost::Message;
use sha2::{Digest, Sha256};

use crate::proto::mz_workflows_contracts::{self as pb, Function};

use crate::validation;

/// The engine multiplies and adds in 64 bits.
pub const MAX_NUMBER: i64 = 10_i64.pow(15);

pub struct Application {
    /// The ID of the artifact. The runtime accepts only a worker with the ID of its own artifact.
    pub fingerprint: String,
    pub functions: BTreeMap<String, Arc<Function>>,
    /// Everything except the functions. Every list is sorted by name.
    pub declarations: pb::Application,
}

impl Application {
    /// A prebuilt artifact must already pass all checks. Rewriting it would change the hello.
    pub fn open(raw: &[u8]) -> Result<Self, &'static str> {
        let mut app =
            pb::Application::decode(raw).map_err(|_| "the artifact is not an application")?;
        if app.encode_to_vec() != raw {
            return Err("the artifact does not have the canonical encoding");
        }
        validation::validate(&app).map_err(|_| "the application is invalid")?;
        let functions: BTreeMap<_, _> = mem::take(&mut app.functions)
            .into_iter()
            .map(|function| (function.name.clone(), Arc::new(function)))
            .collect();
        let fingerprint = format!("{:x}", Sha256::digest(raw));
        Ok(Self {
            fingerprint,
            functions,
            declarations: app,
        })
    }

    pub fn view(&self, name: &str) -> Option<&pb::View> {
        let views = &self.declarations.views;
        let at = views.binary_search_by(|view| view.name.as_str().cmp(name));
        at.ok().map(|at| &views[at])
    }

    pub fn action(&self, name: &str) -> Option<&pb::Action> {
        let actions = &self.declarations.actions;
        let at = actions.binary_search_by(|action| action.name.as_str().cmp(name));
        at.ok().map(|at| &actions[at])
    }

    /// The name of the action that reverses this one. There is at most one.
    pub fn inverse(&self, name: &str) -> Option<&String> {
        let reverses = |action: &&pb::Action| match &action.kind {
            Some(pb::action::Kind::Inverse(inverse)) => inverse.action == name,
            _ => false,
        };
        let mut actions = self.declarations.actions.iter();
        actions.find(reverses).map(|action| &action.name)
    }

    pub fn observable(&self, name: &str) -> Option<&pb::Observable> {
        let observables = &self.declarations.observables;
        let at = observables.binary_search_by(|observable| observable.name.as_str().cmp(name));
        at.ok().map(|at| &observables[at])
    }
}
