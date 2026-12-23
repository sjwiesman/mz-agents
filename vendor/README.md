# Differential Dataflow and DDIR

[This workspace](differential-dataflow/) contains the complete tracked tree of
[sjwiesman/differential-dataflow at 827d6059](https://github.com/sjwiesman/differential-dataflow/tree/827d60597340339c8c40c3e0281322745e4b9dd3),
the head of [the `ddir-mutate` branch](https://github.com/sjwiesman/differential-dataflow/pull/1).
It adds mutation testing for DDIR programs to upstream `master-next` at `d3aae107`. The only added file in the workspace is `Cargo.lock`.
Keep DDIR changes here on `ddir-runtime`. A normal git clone includes the source.

## Build and test

Run these commands from the repository root with Rust and Cargo installed.
Cargo fetches the locked registry and Git dependencies on the first build.

```sh
scripts/build_ddir.sh
cargo test --locked --manifest-path vendor/differential-dataflow/Cargo.toml -p ddir-server
```

The script prints a shell command that sets `MZ_WORKFLOWS_DDIR_SERVER` to
the absolute path of the debug binary. Paste it into your shell, then run
`"$MZ_WORKFLOWS_DDIR_SERVER"` for an interactive session.
See the [server commands and worked example](differential-dataflow/interactive/server/README.md).

## Source and license

The Git tree at that revision is `0de358c7c3eb847c1e7727611de17dd77b9ce463`.
The [MIT license](differential-dataflow/LICENSE) and
[copyright notices](differential-dataflow/COPYRIGHT) are included with the source.

For timing runs use `scripts/build_ddir.sh --release` and its printed
export. The optimized build keeps integer overflow checks enabled.
