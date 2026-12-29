# codetracer-trace-format-nim — agent instructions

Nim implementation of the CTFS (CodeTracer File System) container format and
of the CodeTracer trace writer/reader stack built on top of it. This repo is a
linchpin of the CodeTracer subtree:

- it ships **`ct-print`**, the `.ct` container inspector every recorder shells
  out to (downstream tests resolve it at the fixed sibling path
  `../codetracer-trace-format-nim/ct-print`, which is why the binary lands at
  the repo root and not under `build/bin/`);
- it ships **`ct-space`**, the container space inspector;
- it ships **`libcodetracer_trace_writer.a`**, the C-FFI static library that
  the Rust adapter crate `codetracer_trace_writer_nim` compiles (via its
  `build.rs`) and links into every Rust-side recorder.

The container format itself is specified in `codetracer-trace-format-spec`.

**This repository depends on no other implementation of the format.** The
Rust implementation and its Nim adapter crate depend on this one, never the
other way. Tests that hold the two implementations against each other (a
Nim-written bundle read by the Rust readers, the shared trace-storage fixtures
read by both parsers) live in
[`codetracer-trace-format-conformance`](https://github.com/metacraft-labs/codetracer-trace-format-conformance),
which depends on both. This repository's CI runs that suite against every
change here (`.github/workflows/conformance.yml`). Do not add a test here that
needs a checkout of the other implementation: put it in the conformance repo.

## Dev environment

The repo is self-contained: `flake.nix` supplies the whole toolchain and
`direnv` enters it automatically. It used to have neither, and borrowed the
sibling Rust repo's dev shell — do not go back to that.

```bash
direnv allow            # first time only
nix develop             # or just `cd` in with direnv active
```

`flake.nix` provides:

- `devShells.default` — Nim 2.2 + nimble (from `nix-codetracer-toolchains`),
  `gcc`, `pkg-config`, `zstd`, `pcre`, and `just` / `nixfmt` / `prek`.
- `packages.default` — `ct-print`, built with a bare `nim c` against the
  pinned dependency sources (no network inside the sandbox).
- `checks.pre-commit-check` — the `git-hooks.nix` hook set (`just lint`).
  It runs in the Nix build sandbox, which has none of the dev shell's tools,
  so its `lint` hook is a wrapper that carries `just`, `nim`, `nixfmt` and the
  seeded Nim dependencies itself, and `just lint` uses no shebang recipe (the
  sandbox has no `/usr/bin/env`). `just test-flake-check-lint-hook` builds the
  check and asserts the hook passes.

### Nim dependencies

`codetracer_trace_format.nimble` requires `stew` and `results` (and `stew`
in turn requires `unittest2`). The flake pins all three as `flake = false`
inputs and the dev shell seeds them, together with the nimble package index,
into a project-local writable `NIMBLE_DIR` at `./.nimble` (gitignored). A
first `nimble test` on a clean machine therefore resolves its dependencies
without hitting the network. Set `NIMBLE_DIR` yourself before entering the
shell if you want a shared cache instead.

## Commands

| Command                     | What it does                                                          |
| --------------------------- | --------------------------------------------------------------------- |
| `just build`                | `repro build`: `ct-print` + `ct-space` + `ctfs-salvage` + `libcodetracer_trace_writer.a` |
| `just build-static-lib`     | Only the C-FFI static library the Rust crate links                    |
| `just test`                 | `repro test` (the declared corpus and the C-FFI hosts) **+** `just test-ffi-controls` **+** `just test-downstream-lane` |
| `just test-downstream-lane` | The downstream lane's contract (`tests/test_downstream_lane.sh` and `tests/test_downstream_private_output.sh`, no network, runs no consumer) |
| `just test-downstream`      | Runs the consumers against this checkout from a sibling layout (see "Downstream lane") |
| `just test-ffi-controls`    | The must-fail controls the graph does not model: `nimble testFfiThreads` and the two mutation builds of `test_ffi_failures_reach_the_caller` |
| `just test-nim`             | Only `nimble test`, run directly                                      |
| `just test-ffi`             | `nimble testFfi` — compiles `tests/test_ffi.c` against the static lib |
| `just lint`                 | `nim check` over the library entry points + `nixfmt --check`          |
| `just test-repro-tool-paths` | Real provider compilation and warm graph invalidation for shell input paths (POSIX) |
| `just format` (alias `fmt`) | `nixfmt flake.nix`                                                    |
| `just bench`                | `nimble bench` — machine-dependent, deliberately not part of `test`   |
| `just nix-build`            | `nix build .#default`                                                 |
| `just test-flake-check-lint-hook` | Builds `checks.pre-commit-check`; its `lint` hook must pass in the sandbox |
| `just test-dev-shell`       | Enters `nix develop` from a scratch git repository; nothing may be written there |
| `just test-flake-oldest-nix` | Nix 2.28.5 reads `flake.lock` and locks a consumer of this checkout; no spectrum node in the lock |
| `just test-checkout-template-auth` | CI checkout-template reconciliation admits only the job credential `setup-nix` exports |

`test-dev-shell`, `test-flake-check-lint-hook` and `test-flake-oldest-nix`
drive Nix itself, so the `repro test` graph does not hold them;
`ci-reprobuild.yml` runs them on linux-x64 in their own step. Every other test-shaped recipe that no workflow
calls by name (`test-nim`, `test-managed-sender-ci-routes`, `check-ci-refs`,
`test-downstream`, `test-checkout-template-auth`, `test-ffi`)
or that is manual (`bench`) carries a `# ci-test-audit: <reason>` line above
it in the `Justfile`, saying what covers it. Give a new test recipe either a
workflow step or such a line.

`repro.nim` expresses the same graph natively for `reprobuild` (per-test
build + execute edges); keep the two in sync — see
`codetracer-specs/Repo-Requirements.md` §2.8.1.

The owning shell and Windows prerequisite binders select a schema-1 JSON
manifest (`schema: 1`, `paths: {CT_*: absolute-path}`) through the tracked
`toolPathsFile` variant. Re-entry replaces an inherited owning selection and
preserves unrelated variants. Override it after activation with
`repro test --variant toolPathsFile=/absolute/path/paths.json`; the required
platform fields are documented in `README.md`. The graph reads the manifest
as an evaluation input and has no ambient `CT_*` fallback. Run
`just test-repro-tool-paths` on POSIX when changing this boundary; Windows'
pure binder contract is `just test-repro-tool-path-transport`.

Nim has no formatter this repo trusts unattended (`nimpretty` reflows
`when`/`case` bodies), so `just format` covers the Nix sources only — the same
choice the sibling Nim repos `io-mon`, `nim-stackable-hooks` and
`codetracer-launcher` make.

## Layout

- `src/codetracer_ctfs.nim` — the CTFS container (Base40 filenames, multi-level
  block mapping, streaming writes, COW B-tree, sub-block pool).
- `src/codetracer_ctfs/container_append.nim` — adding an internal file to a
  container that has **already been closed** (`CTFS-Binary-Format.md` §5d).
  Distinct from `container.nim`'s `addFile`/`writeToFile`, which run mid-write.
  It reopens the sealed image, recovers `NextFreeBlock` from the file length,
  and then drives the _same_ `addFile`/`writeToFile`/`insertDataBlock` — it
  owns no mapping arithmetic of its own, deliberately. Exposed to C as
  `ct_container_append_files` / `ct_container_create`. This is what let the
  wasm recorder delete its second CTFS writer; before it existed, that writer
  drifted on §4's multi-level mapping and silently mis-wrote every stream past
  ~2 MB. **Do not add a singular one-file-at-a-time form**: the batch is
  published by a single rewrite of block 0, which is what makes a
  half-attached set of streams unobservable.
- `src/codetracer_trace_types.nim` — the shared record/value types.
- `src/codetracer_trace_writer/multi_stream_writer.nim` — the production
  writer (`steps.dat`, `values.dat`, `calls.dat`, `events.dat`, the interning
  tables and `meta.dat`), delegating the encoding to the per-stream modules
  beside it (`exec_stream`, `value_stream`, `call_stream`,
  `io_event_stream`, ...); the line-hit and mem-write builders are there too.
  The single-stream writer that was `src/codetracer_trace_writer.nim` is
  gone, and every reader refuses the `events.log` / `events.fmt` members it
  wrote.
- `src/codetracer_trace_reader.nim` — the reader side.
- `src/codetracer_trace_writer_ffi.nim` — the C FFI surface; compiled to
  `libcodetracer_trace_writer.a`. Its entry points are declared with
  `--nimMainPrefix:codetracerTraceWriter`, which **must** match the
  `codetracerTraceWriterNimMain` `importc` — the prefix is what lets the lib be
  linked next to another Nim-compiled artifact without a duplicate `NimMain`.
- `src/codetracer_ct_print.nim` / `src/codetracer_ct_space.nim` — the CLIs.
- `include/codetracer_trace_writer.h` — the C header for the FFI.
- `tests/` — the corpus; the canonical list is the `test` task in
  `codetracer_trace_format.nimble`.
- `tests/check_nsb1_namespace.nim`, `tests/check_ctfs_container.nim` —
  **helper binaries, not tests** (deliberately absent from the nimble `test`
  task and from `repro.nim`): they adjudicate an artefact only a foreign
  producer can make. The wasm recorder shells out to them so that "the Go side
  wrote a real namespace / a real container" is a claim the canonical Nim
  implementation settles rather than one Go makes about itself. They only have
  to compile and run.

## Testing notes

- The corpus is declared in the `.nimble` `test` task, not discovered. Adding
  a test file means adding it there **and** a `TestSpec` with the same flags
  to `repro.nim`'s `testSpecs`. `tests/test_every_test_is_listed.nim` fails
  on either omission, and on a `TestSpec` whose source no longer exists.
  A test that `include`s `codetracer_trace_writer_ffi` gets
  `--nimMainPrefix:codetracerTraceWriter` from `tests/config.nims` under
  both runners; the nimble line still spells it too.
- **Every `src/` module must compile under `-d:nimPreviewSlimSystem`.** The
  CodeTracer Nim fork links this library into its compiler, and the tools
  built from compiler modules with slim-system on (nimony's `nifler`, which
  `koch nimsuggest` builds first) fail at the first module that uses
  `File`/`readFile`/`stderr`, `doAssert` or `$` of a float through `system`.
  Such a module starts with
  `when defined(nimPreviewSlimSystem): import std/[syncio, assertions]`
  (plus `formatfloat` where it needs it).
  `tests/test_library_compiles_under_slim_system.nim` `nim check`s every
  module under the define and fails on any error located in `src/`.
- **Benchmarks live in the `bench` task, correctness in `test`.** The two
  ChunkedCompressedTable microbenchmarks (`perLookupNs < 50000` per random
  lookup; `> 20M` records/sec write throughput) are in
  `tests/bench_chunked_table.nim`, which only `nimble bench` builds — they
  moved there from `tests/test_chunked_compressed_table.nim` in M34b,
  thresholds unchanged. Both measure the host: the decompress gate is
  ~240 compulsory 64 KiB Zstd inflations inside a 50 ms budget, i.e. "does
  this machine decompress faster than ~390 MB/s". Do not move them back into
  `test`, and do not "promote" `test_chunked_compressed_table.nim` to a
  release build — the corpus compiles it in **debug** on purpose.
  **Know the cost of that split:** `.github/workflows/ci-reprobuild.yml` runs
  `repro test` and the FFI controls (the two halves of `just test`) and nothing else, and `repro.nim` deliberately does not model
  benchmarks, so **nothing in CI ever runs `just bench`**. A threshold in
  `bench` is documentation plus a manual command, not an enforced gate. Run
  `just bench` by hand when touching the reader or the writer's append path.
- The reader-side cache those benchmarks used to be the only witness for is
  asserted deterministically, with counters rather than a clock, by
  `test_chunked_table_chunk_cache_is_correct` in
  `tests/test_chunked_compressed_table.nim`: byte-identity of a cold vs. a
  cached read, correctness across a chunk change, correctness under forced
  eviction with a one-chunk budget, and — with a budget that is a fractional
  number of chunks — that `cacheSlotCount` stays bounded, which is what
  catches an evicted slot's buffer being stranded instead of recycled.
- `tests/test_path_filter.nim` uses `std/re`, which dlopens libpcre — the dev
  shell puts it on `LD_LIBRARY_PATH`.
- **The corpus is green.** Running every command of the nimble `test` task
  independently on `x86_64-linux` gives **51 pass / 0 fail**, and `just test`
  exits 0. It was 48/3 until M34b; the three red gates were hard-coded
  _performance_ thresholds embedded in correctness tests. Two were closed by
  real optimisation and still assert in `test`:
  - `test_new_trace_reader.nim` `medianUs < 100.0` — was 263-267 µs, now
    **1.4 µs**. `ExecStreamReader.readEvent` re-decoded every preceding record
    in the chunk to reach record _k_ (O(chunkSize) per random seek, and it
    re-counted the whole chunk on every inflation), and its one-slot chunk
    cache thrashed on a 3-chunk stream. It now keeps a per-chunk record-start
    table (built by the count pass it already made) and an LRU chunk cache.
  - `test_sub_block_pool.nim` `throughput > 500000.0` allocs/sec — was
    216-226 K, now **573-740 K**. `expandPool` zeroed each new 4 KiB block
    twice (`setLen` zero-fills, then a hand-written scalar loop did it again)
    and `allocate` cleared each slot with a scalar byte loop; both are single
    `zeroMem` calls now. This one has the **thinnest margin of the two**:
    re-sampled at load 127 it gives 569-646 K, i.e. as little as 14% over the
    500 K gate. Treat it, like `test_ram_cache`, as a gate that a slow or busy
    machine can tip red — and if it does, profile rather than relax it.

  The third could not be met on this host and its assertion moved to `bench`
  (see above) — but the underlying defect was fixed too:
  `ChunkedCompressedTableReader` had a _single_ last-chunk slot, so a random
  read pattern re-inflated a 64 KiB frame on ~99.6% of lookups. With the LRU
  cache the same benchmark went from **151-161 µs** to a median of **54.6 µs**
  per lookup (12 samples, 42.5-77.1 µs) and a repeated read of a resident
  chunk costs **0.35 µs** instead of 155 µs. It still misses the 50 µs gate on
  the reference host because 240 of the 1000 lookups are compulsory misses
  and this host — a 2012-era Xeon E5-2650 @ 2.0 GHz — inflates a 64 KiB frame
  in 86 µs (quiet) to 148 µs (busy). `zstd -b3 -B65536` independently reports
  494 / 382 MB/s here, so 22-41 ms of the 50 ms budget goes into libzstd
  before a line of reader code runs. Re-sampled with the host at load 23 of
  32 cores: 37.7 / 48.5 / 53.5 / 56.0 / 72.6 µs — still 3 of 5 over the gate.
  See `Value-Origin-Tracking.milestones.org` § M34b.

- **`ram_cache`'s marginal timing gate is closed (M34c).**
  `tests/test_ram_cache.nim`'s `bench_ram_cache_hit_latency` used to assert
  `perReadNs < 1000` against `LruCache.get`, which returns `Option[V]` and so
  **copies the value out on every hit** — for the benchmark's 4096-byte block
  that is one allocate + 4 KiB memcpy + free per read, ~95% of the ~830 ns it
  reported. `LruCache` now has **`tryGet`**, which returns a borrowed `ptr V`
  (`nil` on a miss), promotes to MRU and keeps the same counters; `get`
  survives as the _owning_ accessor and is implemented over it, so no caller
  broke. `cached_trace_reader.readBlock` uses `tryGet`.
  **The 1000 ns threshold is unchanged** and now clears by ~10x: 12
  consecutive samples at load 126 gave 64-93 ns. The same runs measured the
  old copying path alongside and it exceeded 1000 ns in **4 of 12** (825-1157
  ns) — the flake was worse than the recorded 15% headroom suggested.
  Re-measured during review at load 26 of 32 cores: `tryGet` 42-49 ns,
  the old copying path 497-540 ns over 12 samples, i.e. 0 of 12 over the gate
  at that load, and 855 ns for the same path inside a full `nimble test` run.
  So the copying path's distance from the gate tracks host load closely; the
  4-of-12 figure is a load-126 number and does not reproduce on a quiet host.
  The ~11x ratio between the two accessors reproduces at every load measured.
  The borrow rule (`tryGet`'s pointer is valid until the next `put`/`clear`)
  is documented on the proc. "No copy" is asserted structurally, not by a
  clock, by `test_lru_cache_hit_does_not_copy_the_value`: pointer aliasing
  plus a `=copy`-hook census (0 copies for `tryGet`, exactly 10 000 for `get`
  over the same loop, so the zero cannot pass vacuously).
  **`tryGet`'s pointer is only safe by discipline, so the safety property the
  suite pins is that no borrow leaves the accessor's own expression.** Both
  in-package consumers (`get`, `cached_trace_reader.readBlock`) dereference
  immediately and hand back an owned value;
  `test_borrow_never_escapes_the_cache` asserts that from the outside — the
  returned value is not an alias (mutating it does not reach the cache), it is
  a copy and not a _move_ (the entry is still readable afterwards), and it
  outlives both the eviction of its entry and a `clear`. If you add a caller,
  the rule is the one on the proc: read through the pointer, or copy out of
  it, before the next `put`/`clear`; a `put` may evict the very entry you are
  holding, and the entry's node is freed when it leaves both the table and the
  order list.
- **The thinnest remaining gate is `test_sub_block_pool`'s
  `throughput > 500_000.0`, and it has been profiled — do not guess at it.**
  It flakes on a busy host (seen at 466 K inside a full `nimble test` at load
  120; 572-704 K standalone at load 98-119). M34c decomposed the cost over
  the benchmark's own shape: buffer growth alone is 2.24 s, growth + both
  `zeroMem` passes is 2.14 s, and the same work with the pool buffers
  **pre-reserved** is 0.16 s. **The cost is entirely the growth of the flat
  per-class `seq[byte]` pool buffers — geometric-`realloc` copying plus page
  faults over ~580 MB — and none of it is zeroing.** A change that halved the
  allocator's zeroing traffic (skipping the redundant re-zero of a
  never-handed-out slot) moved the number by nothing measurable and was
  reverted rather than kept. Removing the copy means making the buffer
  chunked instead of one flat `seq`, and `buffers` is a public field that
  `namespace.nim` serializes and deserializes directly — a trace-format-adjacent
  change, not a local one. The profile is recorded in
  `Value-Origin-Tracking.milestones.org` § M34c's watch-item update.
- `tests/test_reader_ffi.nim` and
  `tests/test_pending_value_after_delta_column.nim` sat unlisted for months
  and failed their own asserts once run. Both have since been fixed and are
  in the nimble `test` task and in `repro.nim`; both pass.

## Downstream lane

codetracer reads traces through this repository's reader, and most recorders
write them through its writer. Each resolves this repository as a sibling
checkout or a pinned flake input, so a breaking change here would otherwise
first show up when a consumer's own CI next moves its pin.
`.github/workflows/downstream-consumers.yml` holds every push to `agents` against
them, and can be started by hand from `agents` (codetracer-specs
`Testing/Cross-Repo-CI-Integration.md`, "trace-format-nim downstream lane").
A pull request into `dev` or `stable` runs only its `resolve` job, which has no
secret. The `consumers` job makes its tokens for the private repositories it
names, with `contents: read`; a new private repository is added to both lists.
Before that, `resolve` refuses a codetracer revision that is not on codetracer's
own `agents`, `dev` or `stable` (`ci/downstream/codetracer-on-its-branches.sh`).
It checks this commit out as `codetracer-trace-format-nim` and clones every
consumer beside it, so each consumer reads THIS commit from where it always
looks. Then it runs `ci/downstream/run-consumers.sh` once per consumer.

**What is pinned.** codetracer is pinned by `ci/downstream/repro.lock`, a nested
project (`ci/downstream/repro.nim`) that declares only `codetracer` and builds
nothing. A manual dispatch may name another 40-hex revision. Nothing is ever
taken from a branch tip. Every other repository comes from codetracer's own
locks at that revision: `repro.lock` build inputs, the test lock
`ci/test/siblings/repro.lock`, and `flake.lock` for the private siblings. They
are resolved by codetracer's `ci/launcher-recorder-e2e-resolve-siblings.sh` and
cloned by its `provision-repro-lock-siblings` action, with this repository
excluded so its checkout is never reset. To move the codetracer pin, check
codetracer out beside a standalone clone at a published revision. Run
`ci/downstream/run-consumers.sh --ct-dir ../codetracer all` from that layout,
then `repro lock refresh .` in `ci/downstream`, and commit the lock.

**What runs, and why.** The driver's header is authoritative.

| Consumer | How it builds this repository | What it runs |
| -------- | ----------------------------- | ------------ |
| `codetracer-readers` | `config.nims` puts `../codetracer-trace-format-nim/src` on the Nim path | the files of codetracer's lanes `ct-trace-units`, `ct-test-incremental`, `mcr-enrichment-units` and `ct-cli-units` that compile this library (`ci/downstream/ct-reader-suites.sh` compiles each lane and runs the files whose nimcache holds this library's modules), through `ci/lib/run-nim-test-lane.sh` in the `ci` shell |
| `codetracer-native-recorder` | imports the writer directly (`ct_recorder/nim.cfg`) | `just build-ct-mcr`, which links the writer into the recorder and is what the runner requires, then `scripts/run-all-nim-tests.sh ct_recorder ct_trace_store`: the trace writer and the CTFS store. A test that is red at the pinned recorder for a reason in the recorder is named, with its failure signature, in `ci/downstream/native-recorder-expected-failures.tsv`, which the driver adds to the recorder's own ledger |
| `codetracer-ruby-recorder` | `codetracer_trace_writer_nim`'s build.rs compiles this repository's writer | `just build-extension`, `just cargo-test`, and the Ruby suite, which records programs and decodes the traces with ct-print |
| `codetracer-python-recorder` | the same crate | `just dev`, `just cargo-test`, and `pytest codetracer-python-recorder/tests/python` (CTFS round trips through ct-print) |
| `codetracer-polkavm-recorder` | the same crate | `cargo test --locked`, whose tracer tests decode every trace with ct-print |

The driver sets `CODETRACER_TRACE_FORMAT_NIM_DIR` to this checkout inside each
consumer's dev shell and unsets `CODETRACER_TRACE_WRITER_NIM_PREBUILT`, so no
consumer can link a writer from a store path instead. It also builds `ct-print`
from this checkout and puts it first (`CT_PRINT`, `PATH`). It fails on a failed
consumer, on one that ran no test, on an unknown consumer and on a missing
sibling. Its swap guard refuses a layout whose
`../codetracer-trace-format-nim` is not this checkout.
`tests/test_downstream_lane.sh` (`just test-downstream-lane`) holds the
workflow, the lock, the resolver and the driver to all of this.

**Private consumers.** A consumer that reads a private repository, or one not
known to be public, shows only its name, result, exit status and duration in
the job log, then its `CONSUMER` line. Its output stays on the runner, in
`~/.local/state/codetracer-build-output/<run>-<attempt>-<job>/`, which only the
runner's user can read and which is removed once untouched for seven days; where
that cannot be made, in a new folder under `$RUNNER_TEMP`
(`ci/lib/build-quietly.sh`, taken unchanged from codetracer). So no step may
upload, print or cache `$RUNNER_TEMP`. The workflow hands the driver the resolver's
answer. A repository counts as public only when the resolver ran, gave a
well-formed private list, planned the repository and did not name it private;
the driver's `ALWAYS_PRIVATE` names those that never are. Run locally, without
a resolver's answer, every consumer is withheld and its output's file is named
before it starts. The upload takes only `public/` under the
log folder: the public consumers' logs, ct-print's build log and the summary.
`tests/test_downstream_private_output.sh` plants a marker in a stand-in
private consumer and checks every way out.

Other recorders also link the writer through the same crate (beam, cairo,
cardano, circom, evm, flow, fuel, js, leo, miden, move, php, solana, ton). The
three Rust recorders above exercise the same crate and the same build.rs path,
so they cover that route. The format parity with the Rust implementation is
`conformance.yml`'s job, not this lane's.

## Specs

- `codetracer-trace-format-spec` — the format definition.
- `codetracer-specs/Repo-Requirements.md` — the repo conventions this layout
  implements (Part 1 §§1.1–1.3, 1.7; Part 3 support-repo matrix).
- `codetracer-specs/Planned-Features/Value-Origin-Tracking.milestones.org`
  § M34 — the milestone that added this flake, `.envrc` and Justfile;
  § M34b — the milestone that turned the resulting red `just test` green
  (chunk cache, exec-stream record index, sub-block pool zeroing).
