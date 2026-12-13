# The Nim adapter's heading "Methods that are no-ops in the Nim backend" sits over methods that reach the Nim writer

| | |
|---|---|
| Status | open; the fix is the patch beside this file, for codetracer-trace-format |
| Recorded | 2026-12-13 |
| Observed in | codetracer-trace-format @ 5a8efc8 (`agents`), crate `codetracer_trace_writer_nim` |
| Area | `codetracer_trace_writer_nim/src/lib.rs`, line 2801 at 5a8efc8 (2810 once the patch beside `2026-12-13-register-path-with-line-returns-path-id-0-for-every-path.md` is applied) |
| Kind | mistake |
| Severity | low: a comment that says the opposite of the code; no behaviour depends on it |
| Source | found while fixing `2026-12-13-register-path-with-line-returns-path-id-0-for-every-path.md` |

## Observed

`// --- Methods that are no-ops in the Nim backend ---` heads nine methods of
`NimTraceWriter`, up to the section "Operations the Nim C API does not
carry". Eight of them reach the Nim writer:

| Method | What it does at 5a8efc8 |
|---|---|
| `ensure_path_id` | interns the path with `trace_writer_register_path` and returns its id |
| `ensure_raw_type_id` | `ensure_type_id`, which interns with `trace_writer_ensure_type_id` |
| `ensure_variable_id` | interns the name with `trace_writer_register_variable_name` and returns its id |
| `register_path` | `ensure_path_id` |
| `register_function` | `ensure_function_id`, which interns with `trace_writer_ensure_function_id` |
| `arg` | holds the argument for the next `register_call` and stages it with `trace_writer_register_call_arg` |
| `register_type` | `ensure_type_id` |
| `register_raw_type` | `ensure_type_id` |
| `to_raw_type` | builds a `TypeRecord` from its arguments; touches no writer state |

None of them stands in for a missing operation: the operations the C API
does not carry have their own section below, and each goes through
`discard_unsupported`.

## Expected

A heading that says what the methods under it do. A reader who trusts this
one concludes that registering a path, a variable name, a type or a function
does nothing in the Nim backend, which is the opposite of what happens.

## Fix

`2026-12-13-nim-adapter-heading-calls-methods-that-reach-the-writer-no-ops.codetracer-trace-format.patch`,
beside this file: one comment-only commit on codetracer-trace-format 5a8efc8
(`agents`), made with `git format-patch --base`. The heading becomes
`// --- Interning and call arguments ---`, followed by a line saying that each
method reaches the Nim writer except `to_raw_type`, which only builds a
`TypeRecord`. It is independent of the patch beside
`2026-12-13-register-path-with-line-returns-path-id-0-for-every-path.md`:
either applies onto 5a8efc8 alone, and applying both, in either order, gives
the same tree. There is no test: the change is to a comment and changes no
behaviour.

## Evidence

All runs build this repository at 6a9c1dc through the adapter's `build.rs`.

| Run | codetracer-trace-format tree | Result |
|---|---|---|
| `cargo fmt -p codetracer_trace_writer_nim -- --check` | the patch's commit | clean, exit 0 |
| `cargo clippy --locked -p codetracer_trace_writer_nim --tests -- -D warnings` | the patch's commit | exit 0 |
| `cargo test --locked -p codetracer_trace_writer_nim` | the patch's commit | 41 tests in 11 test targets pass (doc-tests: none), exit 0 |
| `git am` of this patch onto 5a8efc8 | — | applies; the tree is the patch's commit's |
| `git am` of both patches onto 5a8efc8, in each order | — | both apply; the same tree either way |

## Closing

Delete this file and the patch once the patch has landed in
codetracer-trace-format.
