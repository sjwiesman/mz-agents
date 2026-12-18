# Differential Dataflow and DDIR

[This workspace](differential-dataflow/) contains the complete tracked tree of
[TimelyDataflow/differential-dataflow at 8f78e9b6](https://github.com/TimelyDataflow/differential-dataflow/tree/8f78e9b698114fdc7ce94cc3bf2af9bf977019e7)
from `master-next`. The only added file in the workspace is `Cargo.lock`.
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

The upstream Git tree is `5a3b43982cfe145ac0d54f1a9d4453e6650d9e90`.
The [MIT license](differential-dataflow/LICENSE) and
[copyright notices](differential-dataflow/COPYRIGHT) are included with the source.

For timing runs use `scripts/build_ddir.sh --release` and its printed
export. The optimized build keeps integer overflow checks enabled.
