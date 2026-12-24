//! Compile the vendored server's command loop next to session.rs, so a session can call its private
//! functions while the vendored files stay unchanged.

use std::{env, fs, path::Path};

fn main() {
    let root = Path::new(&env::var("CARGO_MANIFEST_DIR").unwrap())
        .join("../../../vendor/differential-dataflow/interactive/server")
        .canonicalize()
        .expect("the vendored server");
    let source = root.join("src/loop_.rs");
    println!("cargo:rerun-if-changed={}", source.display());
    println!("cargo:rerun-if-changed=src/session.rs");
    let text = fs::read_to_string(&source).unwrap();
    // Inner doc comments are only legal at the top of a file, and the path of diag.ddp is relative.
    let text: String = text.lines().filter(|l| !l.starts_with("//!")).map(|l| format!("{l}\n")).collect();
    let text = text.replace("\"../diag.ddp\"", &format!("{:?}", root.join("diag.ddp")));
    let session = fs::read_to_string("src/session.rs").unwrap();
    let out = Path::new(&env::var("OUT_DIR").unwrap()).join("control_loop.rs");
    fs::write(out, text + &session).unwrap();
}
