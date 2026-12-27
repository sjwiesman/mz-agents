//! Sessions of the worker core as Python objects.
//!
//! Bytes go in and bytes come out. No call runs Python code, so the borrow of a session always ends
//! before the host invokes a callback or waits.

use pyo3::prelude::*;

#[pymodule]
mod _native {
    use pyo3::exceptions::PyRuntimeError;
    use pyo3::prelude::*;
    use pyo3::types::PyBytes;

    /// Empty after `close`, and after a panic of the core.
    #[pyclass]
    struct Session(Option<mz_sdk_core::Session>);

    /// Build the artifact and its fingerprint from structural declarations.
    #[pyfunction]
    fn build<'py>(py: Python<'py>, declarations: &[u8]) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &mz_sdk_core::build(declarations))
    }

    /// Expand the high-level declarations before building the artifact.
    #[pyfunction]
    fn expand<'py>(py: Python<'py>, declarations: &[u8]) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &mz_sdk_core::expand(declarations))
    }

    /// Advance a portable plan by one event.
    #[pyfunction]
    fn plan<'py>(py: Python<'py>, request: &[u8]) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &mz_sdk_core::plan(request))
    }

    /// Canonicalize, validate or identify one JSON value.
    #[pyfunction]
    fn value<'py>(py: Python<'py>, request: &[u8]) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &mz_sdk_core::value(request))
    }

    /// Open an artifact. There is no session if the output is `Closed`.
    #[pyfunction]
    fn open<'py>(py: Python<'py>, artifact: &[u8]) -> (Option<Session>, Bound<'py, PyBytes>) {
        let (core, output) = mz_sdk_core::Session::open(artifact);
        (
            core.map(|core| Session(Some(core))),
            PyBytes::new(py, &output),
        )
    }

    /// The connection that the workers of a process share. Empty after a panic of the core.
    #[pyclass]
    struct Link(Option<mz_sdk_core::Link>);

    #[pymethods]
    impl Link {
        #[new]
        fn new() -> Self {
            Self(Some(mz_sdk_core::Link::new()))
        }

        /// Give the link a serialized `LinkInput`, and return its serialized `LinkOutput`.
        fn step<'py>(&mut self, py: Python<'py>, input: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
            let Some(mut core) = self.0.take() else {
                return Err(PyRuntimeError::new_err("the link is closed"));
            };
            let output = core.step(input);
            self.0 = Some(core);
            Ok(PyBytes::new(py, &output))
        }
    }

    #[pymethods]
    impl Session {
        /// Give the core a serialized `Input`, and return its serialized `Output`.
        fn step<'py>(&mut self, py: Python<'py>, input: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
            // A panic drops the session that is taken out here, so nothing can use its broken state.
            let Some(mut core) = self.0.take() else {
                return Err(PyRuntimeError::new_err("the session is closed"));
            };
            let output = core.step(input);
            self.0 = Some(core);
            Ok(PyBytes::new(py, &output))
        }

        /// Release the session. Closing it again does nothing.
        fn close(&mut self) {
            self.0 = None;
        }
    }
}
