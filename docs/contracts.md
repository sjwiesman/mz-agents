# Portable contracts

`mz_workflows_contracts` defines what crosses between the runtime and an SDK in any language. The [messages](../proto/mz_workflows_contracts/) describe an [application](../proto/mz_workflows_contracts/application.proto), its [values](../proto/mz_workflows_contracts/schema.proto) and the [rules](../proto/mz_workflows_contracts/rules.proto) of a request. The [package](../packages/contracts/src/mz_workflows_contracts/) checks them. It imports no SDK and runs no user code. The [worker protocol](protocol.md#rules) is part of the package and carries the rules. It does not carry the application. `mz-workflows install` stores the encoded application, the artifact, in the database, and the runtime loads it from there. A worker sends only the fingerprint of its own artifact when it connects, and the runtime rejects one that differs.

## Values

A value has one canonical JSON text in UTF-8.

- No whitespace. Object keys are unique and sorted by Unicode code point.
- Text is valid Unicode. Only `"`, `\` and the characters below U+0020 are escaped. The escapes are `\"`, `\\`, `\b`, `\f`, `\n`, `\r` and `\t`, and otherwise `\u` with four lowercase hex digits.
- An integer has 64 bits and a sign, and no point or exponent.
- A number is a finite binary64. It has the fewest digits that read back as the same number. From 0.0001 up to but excluding 10^16 it is written plainly with at least one digit after the point, as in `1.0`. Outside that range it has a signed exponent of at least two digits, as in `1e-05` and `1.5e+300`. Zero is `0.0` or `-0.0`.
- A decimal is text without an exponent. `"1.0"` and `"1.00"` are different values. Zero has no sign.
- A timestamp is text in UTC, as in `"2026-12-24T09:30:00Z"`. A fraction has six digits and is left out if it is zero.
- Lists and objects nest at most 100 levels.

`decode` rejects every other spelling. The structural schema has no field for a pattern or for bounds on a number or decimal, so a binding enforces those itself. A set has no kind, because its order is not defined. Aliases disappear in the schema. A type alias becomes a definition, and a field has only the name it has on the wire.

These rules cover the values that a worker sends. Source rows are raw JSON. Materialize spells numbers, timestamps and spacing differently, and the runtime passes its text to the worker unchanged. The worker parses a row by its schema and encodes any part of it again before using it as an argument, target or result.

## Identity

An ID is the SHA-256 of the canonical text of `["mz-workflows-1", namespace, value]`, in lowercase hex.

The key of an action comes from its target. It is the target itself, one field, or several fields joined with `/`. Each part is text or an integer. In a joined key `~` becomes `~0` and `/` becomes `~1`, so that `a/b` with `c` differs from `a` with `b/c`. A single part is not escaped. A key is never empty.

The ID of an application, also called its fingerprint, is the SHA-256 of its encoding. The encoding has the fields in ascending order of their numbers, omits defaults of fields without presence, and has no unknown fields. Lists of declarations and names are sorted by code point. The version of the contract is part of the application.

## Building

The Python SDK writes an application to a file and prints its ID. This imports the app and needs no database.

```sh
uv run mz-workflows-sdk build examples.workflows.trading.app:app --out trading.pb
```

`App.bindings` maps the same names to Python functions and types. It comes from the declarations registered when the worker imports the app, never from the file. Only a worker uses it.

## Rules

The worker evaluates a policy and sends the result as `Rules`, with exact keys and whole-number constants. A live field or a balance appears only as a term of a linear amount, because the runtime reads it at the moment of the decision. A check passes while its amount is at most zero, so `used + 5 <= count` is `used - count + 5`.

`check_rules` covers names, shapes and bounds. A request has at most 1000 rules, counting each change in an `otherwise`. An amount has at most 100 terms. A constant is at most 10^15, and a balance counts at most 1000 times. The [policy compiler](../packages/runtime/src/mz_workflows_runtime/rules.py) decides which rules suit a call, a decision or an allocation.

## Keys

Action identity components, rule keys (including live references and penalties), declaration names and review labels cannot contain U+0000. U+FFFD is legal. Keys retain their exact spelling, including separators and Unicode normalization. The listener checks worker proposals before accounting or delivery, including proposals from older workers. Ordinary JSON values keep their escaping. Only diagnostic text such as a provider refusal may substitute U+FFFD.

The encoding and IDs of valid artifacts are unchanged. Before upgrading, check installed declaration names for NUL and rebuild any affected artifact with distinct legal names. Check policies and targets separately because the artifact contains no executable policy.

## Fixtures

The JSON files in [tests/contracts](../tests/contracts/) hold valid and invalid cases for any implementation. Applications and rules are in ProtoJSON. `vectors.json` has the expected bytes and IDs. After a change run

```sh
scripts/gen_proto.sh
uv run python -m tests.contracts.vectors
uv run pytest -q tests/contracts
```
