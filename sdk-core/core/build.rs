//! Generate the messages from the schemas of the repository. The tests include the same output.

use std::{env, error::Error, path::PathBuf};

fn main() -> Result<(), Box<dyn Error>> {
    let here = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let contracts = here.join("../../proto");
    let host = here.join("../proto");
    let files = [
        contracts.join("mz_workflows_contracts/application.proto"),
        contracts.join("mz_workflows_contracts/protocol/runtime.proto"),
        contracts.join("mz_workflows_contracts/protocol/packet.proto"),
        host.join("host.proto"),
        host.join("expansion.proto"),
    ];

    println!("cargo:rerun-if-env-changed=PROTOC");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed={}", contracts.display());
    println!("cargo:rerun-if-changed={}", host.display());

    let mut config = prost_build::Config::new();
    if env::var_os("PROTOC").is_none() {
        config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    }
    config
        .btree_map(["."])
        .include_file("_includes.rs")
        .compile_protos(&files, &[contracts, host])?;
    Ok(())
}
