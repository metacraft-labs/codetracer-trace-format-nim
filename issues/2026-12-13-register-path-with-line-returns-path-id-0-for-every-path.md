# The Nim adapter's `register_path_with_line_lengths` and `register_path_with_line_count` return `PathId(0)` for every path

| | |
|---|---|
| Status | open; the fix and its regression test are the patch beside this file, for codetracer-trace-format |
| Recorded | 2026-12-13 |
| Observed in | codetracer-trace-format @ 5a8efc8 (`agents`), crate `codetracer_trace_writer_nim`, building this repository @ 6a9c1dc (`agents`) |
| Area | `trace_writer_register_path_with_line_lengths` and `trace_writer_register_path_with_line_count` (`src/codetracer_trace_writer_ffi.nim`, `include/codetracer_trace_writer.h`), and the Rust adapter over them |
| Kind | bug |
| Severity | medium: every path after the first gets a wrong id, and nothing fails |
| Source | code review of the `codetracer_trace_writer_nim` adapter |

## Expected

The `TraceWriter` trait documents `register_path_with_line_lengths` as
returning "the `PathId` assigned by the writer (matching the contract of
`ensure_path_id`)". `NimTraceWriter::ensure_path_id` (through
`trace_writer_register_path`), `register_path_version` and `current_path_id`
each return the id the Nim writer interned. `register_path_with_line_count`
returns a `PathId` as well, and a caller has no other id to use.

## Observed

Both `NimTraceWriter` methods end in `Ok(PathId(0))` after any successful
call (`codetracer_trace_writer_nim/src/lib.rs` at 5a8efc8, lines 2662 and
2745). Their doc comments call it "a placeholder mirroring `ensure_path_id`".
The Nim writer interns the paths correctly, so the returned ids disagree with
the container:

- Three paths registered into a fresh trace return `(PathId(0), PathId(0),
  PathId(0))`. The container holds them at ids 0, 1 and 2, and steps in the
  second and third read back at ids 1 and 2. This holds in all three
  `paths.dat` layouts: the bare record, Layout A (column-aware) and the
  line-count table.
- The first registration is wrong too when its id is not 0:
  `register_path_with_line_lengths` after a step has interned another path
  returns `PathId(0)` where the writer's id is 1, and
  `register_path_with_line_count` on a path that has a newer version
  (`register_path_version`) returns `PathId(0)` where the current version is 1.

Only the first path of a fresh trace comes out right, by coincidence. A
recorder that keys anything on the returned id, such as a source view
(`register_source_view`), a `Step` or `Function` event passed to `add_event`,
or its own path table, attaches every later file to file 0.

## Cause

The two C entry points report success as `0` and return no id ("Returns 0 on
success, non-zero on failure"). The adapter filled the gap with a
placeholder. `ensure_path_id` stopped being a placeholder once this
repository's `trace_writer_register_path` returned the id (8dbe611); these two
methods were not moved with it. The C ABI already has the call that answers
the id, `trace_writer_current_path_id`, and the adapter already declares and
wraps it (`NimTraceWriter::current_path_id`).

The defect is in the Rust adapter. This repository's Nim writer has no
`PathId(0)` defect at 6a9c1dc: through both entry points and in all three
`paths.dat` layouts, three registrations intern ids 0, 1 and 2 in
registration order. `trace_writer_current_path_id` answers each of them,
`paths.dat` holds the paths in that order, and a step at line L of each path
reads back at (id, L), the first path included.

## Reproduction

`codetracer_trace_writer_nim/tests/register_path_with_line_returns_the_writers_path_id.rs`
(5 tests) registers paths through both methods, steps in each, closes the
trace and reads it back. A returned id must name its path in `paths.dat`, and
a step at line L of that path must read back as (id, L). Against
codetracer-trace-format 5a8efc8 with only the test added, building this
repository at 6a9c1dc, all 5 fail:

```
Bare: paths registered into a fresh trace are interned in registration order
  left: (PathId(0), PathId(0), PathId(0))
 right: (PathId(0), PathId(1), PathId(2))
ColumnAware: (same)
LineCountTable: (same)
Bare: the step at /src/first.py interned it at id 0, so /src/second.py is id 1
  left: PathId(0)
 right: PathId(1)
registering /src/first.py after its reload returns the current version, the id a step on it gets
  left: PathId(0)
 right: PathId(1)
```

## Fix

`2026-12-13-register-path-with-line-returns-path-id-0-for-every-path.codetracer-trace-format.patch`,
beside this file: one commit on codetracer-trace-format 5a8efc8 (`agents`),
made with `git format-patch --base` and applied there with `git am`. After a
successful C call, both methods return `self.current_path_id(path)`, the id
the writer now resolves the path to. For a path the call interned, that is
its new id. For a path already interned, it is the id the path has now, the
newest version after `register_path_version`, which is also what the Nim
`registerPath` returns for that path. The patch also moves the doc comment of
`register_path_with_line_count`, which had drifted onto
`register_path_version`, back onto it. It corrects the doc of the adapter's
`path_table` as well, which still said that `ensure_path_id` returns a
placeholder `PathId(0)`; the doc now names the id each method that returns a
`PathId` gives back. The patch changes no C ABI and needs no change in this
repository.

Entry points that return the id from the registration itself, so that no
caller needs the second call, are proposed separately in
`2026-12-13-register-path-with-line-entry-points-could-return-the-path-id.md`.

## Evidence

All runs build this repository at 6a9c1dc through the adapter's `build.rs`
(Nim 2.2.12, stew, results and unittest2 at their `flake.lock` revisions).

| Run | codetracer-trace-format tree | Result |
|---|---|---|
| regression test, red at the base | 5a8efc8 plus the test only | 5 of 5 fail (above), exit 101 |
| regression test, green with the fix | the patch's commit | 5 of 5 pass, exit 0 |
| falsifying mutation, run once: both methods mint ids from a local first-seen counter instead of asking the writer | the patch's commit plus the mutation | 2 of 5 fail, exit 101 |
| the whole crate, `cargo test --locked -p codetracer_trace_writer_nim` | the patch's commit | 46 tests in 12 test targets pass (doc-tests: none), exit 0 |
| `cargo clippy --locked -p codetracer_trace_writer_nim --tests -- -D warnings`, `cargo fmt --check` | the patch's commit | clean |

The mutation is the bug class that a local mirror of the writer's interning
counter has. It passes the three registration-order cases, which is why the
test has two cases whose first registration is not id 0. Both fail under it
with `PathId(0)` where the writer's id is 1.

The `path_table` doc correction was added to the patch's commit after these
runs, and it changes doc comments only. The whole crate, the regression test
included, clippy and fmt were run again on the amended commit, with the same
results. The mutation was run once, before the amendment, on the same code.

## Closing

Delete this file and the patch once the patch has landed in
codetracer-trace-format. The proposal named under "Fix" is a separate issue
and stays open.
