use mz_agents_core::Invocation;
use napi_derive::napi;

#[napi(js_name = "Invocation")]
pub struct NodeInvocation {
    inner: Invocation,
}
#[napi]
impl NodeInvocation {
    #[napi(constructor)]
    pub fn new(request: String, manifest: String) -> napi::Result<Self> {
        Invocation::new(&request, &manifest)
            .map(|inner| Self { inner })
            .map_err(|e| napi::Error::from_reason(e.json()))
    }
    #[napi]
    pub fn dispatch(&mut self, command: String) -> String {
        self.inner.dispatch(&command)
    }
}

#[napi]
pub fn protocol(command: String) -> String {
    mz_agents_core::protocol::dispatch(&command)
}
