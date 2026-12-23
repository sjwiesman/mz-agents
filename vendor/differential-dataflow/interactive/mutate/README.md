# ddir-mutate

Mutation testing for DDIR.

## An example

This program keeps the distinct rows with positive values:

```
let x = input 0 : (int, int);
output "kept" = x | filter((_, n) -> (n, 0) gt) | distinct;
```

There are four edits to try: drop the `filter`, turn its `0` into `1` or its `gt` into `ge`, and drop the `distinct`.
A test that feeds a zero catches the first and third, and a test that feeds a one twice catches the others.

Run them from the workspace root (`run.py` needs Python 3.10+ and POSIX):

```sh
cargo build -p ddir-mutate -p ddir-server
target/debug/ddir-mutate list interactive/mutate/example/keep.ddp
python3 interactive/mutate/run.py interactive/mutate/example/keep.ddp interactive/mutate/example/tests.json
```

`list` shows the edits, and `run.py` reports each one as killed or survived.
Take the `boundary` test out of `tests.json` and two of the four survive.

Large programs have many edits, and each is planned afresh.
`--binding PATH`, `--function PATH` and `--changed-since REV` restrict them to part of the program, and `--jobs N` works on several at once.
Bindings whose operators have no usable edits are listed at the end, as a clean result says nothing about them.

## Using your own tests

`tests.json` maps the name of each test to the command that runs it.
A test loads the program at `DDIR_PROGRAM` into a fresh server, and reports through its exit code:

* 0: the answers were right.
* 1: the answers were wrong, which kills the mutant.
* 2 or more: the test itself broke, which says nothing about the mutant.

[`check.py`](example/check.py) does this for the example, with one server session per test.

A program can be split across files: list them in order, before `tests.json`.
`DDIR_PROGRAM` is then all of them joined, and `DDIR_PROGRAM_DIR` is a directory holding each file under its own path.
