# `trace_writer_register_path_with_line_lengths` and `trace_writer_register_path_with_line_count` could return the path's id

| | |
|---|---|
| Status | open (awaiting decision: whether to add id-returning entry points) |
| Recorded | 2026-12-13 |
| Observed in | this repository @ 6a9c1dc (`agents`) |
| Area | `trace_writer_register_path_with_line_lengths` and `trace_writer_register_path_with_line_count` (`src/codetracer_trace_writer_ffi.nim`, `include/codetracer_trace_writer.h`) |
| Kind | proposal: an addition to the C ABI |
| Severity | low: nothing is broken; a caller gets the id with a second call |
| Source | the fix for `2026-12-13-register-path-with-line-returns-path-id-0-for-every-path.md` |

## Today

`trace_writer_register_path` and `trace_writer_register_path_version` return
the path's id as a `uint64_t`, with `CT_TW_INVALID_PATH_ID` on failure.
`trace_writer_register_path_with_line_lengths` and
`trace_writer_register_path_with_line_count` return an `int` status instead:
`0` on success, non-zero on failure, with `trace_writer_last_error` set. A
caller of those two that needs the id makes a second call,
`trace_writer_current_path_id(handle, path)`.

The success status is `0`, and so is the first path's id, so for the first
path of every trace the status reads as the right id. The Rust adapter
`codetracer_trace_writer_nim` read it as the id and returned `PathId(0)` for
every path. Its fix makes the second call.

## Proposal

Add one entry point beside each of the two. It takes the same arguments,
registers the path the same way, and returns the id:

```c
uint64_t trace_writer_register_path_with_line_lengths_id(
    trace_writer_t handle, const char* path,
    int line_count, const uint32_t* line_lengths);
uint64_t trace_writer_register_path_with_line_count_id(
    trace_writer_t handle, const char* path, uint64_t line_count);
```

The names are a suggestion. Each returns the id that
`trace_writer_current_path_id` answers for `path` right after the call. On
failure it returns `CT_TW_INVALID_PATH_ID` with `trace_writer_last_error` set,
as `trace_writer_register_path` does; a failure of the line-lengths form is
also latched for `trace_writer_close`, as it is today. The status-returning
entry points stay as they are.

## What callers gain

- The id comes from the call that registered the path: one call instead of
  two, and no second lookup of the path string for each registration.
- No status that reads like an id, so the adapter's mistake cannot recur in
  another caller.
- `trace_writer_register_path`, `trace_writer_register_path_version` and the
  two new entry points all return the id the same way.

## What changes if it is adopted

- Here: two new exports in `src/codetracer_trace_writer_ffi.nim`, both
  declared in `include/codetracer_trace_writer.h`
  (`tests/test_c_header_declares_the_writer_abi.nim` requires every exported
  `trace_writer_*` entry point to be declared or on its backlog). Each gets a
  test beside the existing FFI tests, listed in the nimble `test` task and in
  `repro.nim`. The container format does not change.
- The Rust adapter: its two methods call the new entry points and drop the
  `current_path_id` call, and its `extern` block declares them. The adapter's
  `build.rs` compiles this repository, so that change can land only after the
  adapter builds against a revision of this repository that has the new entry
  points. The current fix has no such ordering.
- Other callers of the status-returning entry points keep working and can
  move when they choose. From then on both forms have to stay stable: two
  more entry points to maintain.

Changing the two existing entry points to return the id was considered and is
not proposed: it would break every caller that tests their result against
`0`.
