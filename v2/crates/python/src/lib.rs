use mz_agents_core::Invocation;
use pyo3::{exceptions::PyValueError, prelude::*};

#[pyclass(name = "Invocation")]
struct PythonInvocation {
    inner: Invocation,
}
#[pymethods]
impl PythonInvocation {
    #[new]
    fn new(request: &str, manifest: &str) -> PyResult<Self> {
        Invocation::new(request, manifest)
            .map(|inner| Self { inner })
            .map_err(|e| PyValueError::new_err(e.json()))
    }
    fn dispatch(&mut self, command: &str) -> String {
        self.inner.dispatch(command)
    }
}
#[pyfunction]
fn protocol(command: &str) -> String {
    mz_agents_core::protocol::dispatch(command)
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PythonInvocation>()?;
    m.add_function(wrap_pyfunction!(protocol, m)?)?;
    Ok(())
}
