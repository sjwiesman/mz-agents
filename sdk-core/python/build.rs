fn main() {
    // The macOS linker rejects the undefined symbols of Python without these arguments.
    pyo3_build_config::add_extension_module_link_args();
}
