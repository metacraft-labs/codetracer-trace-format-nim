import std/strutils

# Package
version       = "0.1.0"
author        = "Metacraft Labs"
description   = "CTFS (CodeTracer File System) container format — Nim implementation"
license       = "MIT"
srcDir        = "src"

# Dependencies
requires "nim >= 2.2.0"
requires "stew >= 0.1.0"
requires "results"

# The two mutation builds of `test_ffi_failures_reach_the_caller`, each removing
# one half of the guard: the test must FAIL under both. Shared by the `test` task
# and `testFfiMutations`, which `just test-ffi-controls` runs because a build
# graph cannot express a node that must fail.
proc ffiMutationControls() =
  for mutation in ["ffiGuardNoCatch", "ffiGuardNoLatch"]:
    let (mutOut, mutCode) = gorgeEx("nim c -r -d:release -d:ffiFaultInjection -d:" &
      mutation & " --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src " &
      "-o:tests/test_ffi_failures_mutant_" & mutation &
      " tests/test_ffi_failures_reach_the_caller.nim")
    if mutCode == 0 or "ALL PASS" in mutOut:
      echo mutOut
      raise newException(AssertionDefect, "mutation " & mutation &
        " left test_ffi_failures_reach_the_caller GREEN: the test does not " &
        "detect the loss of the guard it exists for")
    echo "PASS: mutation " & mutation & " turns test_ffi_failures_reach_the_caller red"

task test, "Run all tests":
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_recorded_entry_identity.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_recorded_entry_hierarchy.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_recorded_entry_sealed.nim"
  exec "nim c -r tests/test_nimcache_is_worktree_local.nim"
  exec "nim c -r tests/test_base40.nim"
  exec "nim c -r tests/test_container.nim"
  exec "nim c -r -d:release tests/test_changed_entries_scan.nim"
  # Container version 5: a member's MapBlock is 0 (empty), its only data
  # block tagged with bit 63, or a mapping block; readers refuse every
  # other container version, naming it.
  exec "nim c -r -p:src tests/test_ctfs_v5_member_forms.nim"
  # M61/M61b integrity hardening: the write-side null-mapping guards and the
  # duplicate-name rejection ported from the native-recorder fork.
  exec "nim c -r tests/test_ctfs_append_null_data_block.nim"
  exec "nim c -r tests/test_ctfs_duplicate_name.nim"
  # M38b: appending internal files to an already-closed container. Uses a
  # 4.5 MB internal file, so -d:release keeps it quick.
  exec "nim c -r -d:release tests/test_container_append.nim"
  # M57: the append's write ORDERING (tail first, block 0 last), which is why
  # an interrupted append leaves the old valid container. Needs the
  # fault-injection seam, which is compiled out of every other build.
  exec "nim c -r -d:release -d:ctfsAppendFaultInjection tests/test_container_append_ordering.nim"
  # M58: §5d's reader rule has a bound attached to it — accepting a partial
  # tail is only safe while every block number the reader resolves (mapping
  # root, mapping block, and DATA block) is checked against the container's
  # whole blocks. -d:release because one fixture is a 2.4 MB two-level file.
  exec "nim c -r -d:release tests/test_partial_tail_bounds.nim"
  # M61b: the WRITE side of the null-data-block defect. A block number of 0 is
  # block 0 — the header and root directory — so an unresolved mapping that
  # `writeToFile` does not refuse overwrites the container rather than one
  # stream. -d:release because one fixture is a 512-block two-level file.
  exec "nim c -r -d:release tests/test_write_null_data_block.nim"
  exec "nim c -r tests/test_streaming.nim"
  # The live coordination page (`ctfs-container.md` §6): its seqlock against a
  # hostile byte-splitting writer, and its lifetime (create, attach, close,
  # a killed writer's page reaped, another file's identity refused).
  exec "nim c -r -d:release -p:src tests/test_live_page_torn.nim"
  exec "nim c -r -d:release -p:src tests/test_live_page_lifetime.nim"
  # The sweep of pages no process opens: a killed writer's page removed
  # without opening its container; live, other-pid- or time-namespace,
  # unstated-namespace, creating and unclaimed pages kept, and a live writer
  # in another time namespace kept (Linux; elsewhere it skips).
  exec "nim c -r -d:release -p:src tests/test_live_page_sweep.nim"
  # A reader in another time namespace than its writer: a live hosted writer
  # whose boot clock is ahead, or whose monotonic clock is behind, and a quiet
  # in-guest one are not reaped; a killed one is reaped once its heartbeat
  # (on the machine clock) is 10 s old. Arms: start times compared across
  # time namespaces; the heartbeat on the raw clock (Linux; elsewhere it skips).
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_live_page_timens.nim"
  # A live writer owned by another user: its start time reads, a slot naming
  # it is alive, the same pid with another start time is dead, and a reaped
  # pid and a zombie are gone (macOS; elsewhere it skips).
  exec "nim c -r -d:release -p:src tests/test_live_page_other_user.nim"
  # The in-guest writer: no thread, its heartbeat stored only at its seals,
  # judged alive by pid and start time; a quiet guest is followed, not
  # reaped; the file-only form hosts no page. Arms: a heartbeat thread
  # started anyway; the in-guest slot left on the heartbeat rule.
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_live_page_in_guest.nim"
  # The hosted writer's heartbeat thread blocks every signal, so a host's
  # process-directed stop signal never runs on it (POSIX; Windows skips).
  exec "nim c -r -d:release -p:src tests/test_live_page_heartbeat_blocks_signals.nim"
  # Explicit publication dependencies precede dependent members at every
  # file/live-page write prefix, including real kills and write failures.
  exec "nim c -r -d:release -p:src tests/test_root_publication_order.nim"
  # A publication writes the entries that changed, never the header again.
  # The keyed tests carry their mutation arms, so they build with them.
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_root_publication_writes_changed_entries.nim"
  # B1 and the page store (`ctfs-keyed-families.md` §5.8.3;
  # `CTFS-Binary-Format.md` §2.6): every write prefix, real kills, a follower.
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_keyed_b1.nim"
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_page_store.nim"
  exec "nim c -r -p:src tests/test_growth_refuses_with_keyed_member.nim"
  # The other keyed families (`ctfs-keyed-families.md` §5.8): C1 with keyed
  # streams (MCR's threads), D1/D2 (snapshots, bundled files) and M1, H1 with
  # V2 extents and S3 (MCR's live correlation index); each with every write
  # prefix, 200 real kills and its mutation arms.
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_keyed_threads.nim"
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_keyed_snapshots.nim"
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_keyed_corrmark.nim"
  # A namespace committed live (`ctfs-container.md` §8).
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_namespace_live_commit.nim"
  # Dead space and the canonical repack (`ctfs-keyed-families.md` §8.3 O-12).
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_dead_space.nim"
  # The per-seal log observer (`CTFS-Binary-Format.md` §2.15.2).
  exec "nim c -r -d:release -d:ctfsKeyedMutation -p:src tests/test_seal_observer.nim"
  # Readers refuse a block number in [1, root_blocks); block caches keep
  # only what §6 lets them; closed-container appends; data before index;
  # salvage of an abandoned page.
  exec "nim c -r -d:release -p:src tests/test_root_region_pointer_refused.nim"
  # A member declaring more bytes than the image holds is refused, not converted.
  exec "nim c -r -d:release -p:src tests/test_member_size_past_image_refused.nim"
  exec "nim c -r -d:release -p:src tests/test_block_caches.nim"
  exec "nim c -r -d:release -p:src tests/test_follower_attaches.nim"
  exec "nim c -r -d:release -d:ctfsAppendFaultInjection -p:src tests/test_container_append_batch_refusal.nim"
  exec "nim c -r -d:release -p:src tests/test_data_before_index.nim"
  exec "nim c -r -d:release -p:src tests/test_ctfs_salvage.nim"
  exec "nim c -r -d:release -p:src tests/test_live_page_writers.nim"
  # Durability: a recording read while its writer is still open (what a
  # killed process leaves) has meta.dat, every sealed chunk and every interning
  # record registered before the seal.
  exec "nim c -r -d:release -p:src tests/test_durability_publishes_sealed_chunks.nim"
  # A member's mapping reaches the file at every level, whenever the container
  # was published, and every byte of it reads back after close.
  exec "nim c -r -d:release -p:src tests/test_chain_pointers_are_published.nim"
  # After a write that failed the file reads up to the last publication that
  # succeeded, whichever write it was.
  exec "nim c -r -d:release -p:src tests/test_failed_write_keeps_last_publication.nim"
  exec "nim c -r tests/test_root_directory_overflow.nim"
  exec "nim c -r tests/test_root_directory_grows.nim"
  # A header declaring `MaxRootEntries = 0` is the auto-filled root
  # (`ctfs-container.md` §1): every reader scans the slots that fill block 0.
  exec "nim c -r -p:src tests/test_root_auto_fill.nim"
  # A root larger than 4096 entries (a checkpointed MCR recording declares
  # 10,922) is read; one larger than the image is still refused.
  exec "nim c -r -p:src tests/test_native_decoder_large_root.nim"
  exec "nim c -r tests/test_sharded_root_layout.nim"
  exec "nim c -r tests/test_chunk_index.nim"
  exec "nim c -r tests/test_fixed_record_table.nim"
  exec "nim c -r tests/test_variable_record_table.nim"
  exec "nim c -r -p:src tests/test_member_view.nim"
  exec "nim c -r -p:src tests/test_member_names_are_encodable.nim"
  exec "nim c -r tests/test_seekable_zstd.nim"
  exec "nim c -r tests/test_chunked_compressed_table.nim"
  exec "nim c -r tests/test_trace_types.nim"
  exec "nim c -r tests/test_varint.nim"
  exec "nim c -r tests/test_split_binary.nim"
  exec "nim c -r tests/test_trace_reader.nim"
  # The reader's entry points stay callable from GC-safe code: a forward
  # declaration with no effects stated makes every caller above it lose its
  # inferred GC-safety. refc too, because consumers build with it.
  exec "nim c -r -p:src tests/test_reader_is_gcsafe.nim"
  exec "nim c -r -p:src --mm:refc tests/test_reader_is_gcsafe.nim"
  # The same for the container writer's entry points (`publish`, every seal,
  # `createCtfsStreaming`, `closeCtfs`).
  exec "nim c -r -p:src tests/test_container_writer_is_gcsafe.nim"
  exec "nim c -r -p:src --mm:refc tests/test_container_writer_is_gcsafe.nim"
  # The same §5d bound in the *other* Nim transcription of the §4 walk:
  # `codetracer_trace_reader.nim`'s own `readInternalFile`. It bounded byte
  # offsets only, and read a null mapping root as a walk through block 0 —
  # the header and root directory — so a damaged trace opened clean or
  # crashed on an overflowing block number.
  exec "nim c -r tests/test_trace_reader_null_mapping_root.nim"
  exec "nim c -r tests/test_golden_fixtures.nim"
  exec "nim c -r tests/test_cross_compat.nim"
  exec "nim c -r tests/test_xxh64.nim"
  # -d:release: the scale ladder builds a 100k-key index; a debug build
  # turns that measurement into a multi-minute wait for no extra coverage.
  exec "nim c -r -d:release tests/test_corrmark_builder.nim"
  exec "nim c -r tests/test_correlation_marker_api.nim"
  exec "nim c -r tests/test_close_publishes_entry_sizes.nim"
  # A failed final flush or close (EFBIG under RLIMIT_FSIZE in a forked
  # child) is reported by every writer that finishes a file. Linux only: the
  # case relies on glibc's stdio buffering to make the flush the one write
  # that fails.
  when defined(linux):
    exec "nim c -r -p:src tests/test_close_reports_final_flush_failure.nim"
  # The codetracer-ci sender writes each object by the route its upload
  # session names, into a real MinIO with a Python stand-in of codetracer-ci's
  # upload routes (the dev shell provides `minio` and `python3`). POSIX only:
  # the test interposes `connect` through dlfcn and signals itself.
  when not defined(windows):
    exec "nim c -r -d:release -p:src tests/test_managed_sender_ci_routes.nim"
  exec "nim c -r tests/test_meta_dat.nim"
  # meta.dat flags_ext bit 1 (MCR ordered-atomic events): written, read, and
  # an unknown bit refused naming the bits found and the bits implemented.
  exec "nim c -r -d:release -p:src tests/test_meta_dat_mcr_ordered_atomic.nim"
  # The writer writes the MCR, replay-launch and layout blocks it is given.
  exec "nim c -r tests/test_writer_meta_blocks.nim"
  exec "nim c -r tests/test_namespace_descriptor.nim"
  exec "nim c -d:release -r tests/test_sub_block_pool.nim"
  exec "nim c -d:release -r tests/test_btree.nim"
  exec "nim c -r -d:release -p:src tests/test_cow_btree.nim"
  exec "nim c -r -d:release -p:src tests/test_bulk_load_cow_btree.nim"
  exec "nim c -r -p:src tests/test_namespace_images_refuse_malformed_input.nim"
  exec "nim c -r -d:release -p:src tests/test_namespace.nim"
  exec "nim c -r -d:release -p:src tests/test_ct_space.nim"
  exec "nim c -r -d:release -p:src tests/test_shard_writer.nim"
  exec "nim c -r -p:src tests/test_step_encoding.nim"
  exec "nim c -r -p:src tests/test_interning_table.nim"
  exec "nim c -r -p:src tests/test_interning_table_set.nim"
  exec "nim c -r -p:src tests/test_qualified_interning.nim"
  exec "nim c -r -p:src tests/test_exec_stream.nim"
  # The normative AbsoluteStep/DeltaStep rule and the reader's refusal of a
  # delta before a chunk's first AbsoluteStep.
  exec "nim c -r -d:release -p:src tests/test_step_encoding_rule.nim"
  exec "nim c -r -p:src tests/test_value_stream.nim"
  # Records straddling every length boundary of the writer's in-place
  # encoding and its reused copy of the last step's values.
  exec "nim c -r -p:src tests/test_value_record_round_trip.nim"
  # The value reader's `typeId` is read off the CBOR without decoding it; it
  # must answer what a full decode does, for every kind.
  exec "nim c -r -p:src tests/test_cbor_top_level_type_id.nim"
  exec "nim c -r -p:src tests/test_call_stream.nim"
  exec "nim c -r -p:src tests/test_io_event_stream.nim"
  # RS-M1: spans.dat / spans.idx / spantype.ns writer + reader, and the
  # meta.dat bit 13 (FlagHasSpanStream) that gates them.
  exec "nim c -r -p:src tests/test_span_stream.nim"
  exec "nim c -r -d:release -p:src tests/test_multi_stream_integration.nim"
  exec "nim c -r -d:release -p:src tests/test_new_trace_reader.nim"
  # The reader's `paths.json` fallback and the `["a","b"]` decoder underneath
  # it, which replaced `std/json` there: `parseJson` reaches `parseFloat` and so
  # libc's `strtod`, which no freestanding target defines, and the reader could
  # not LINK for wasm32 over a float no container contains.
  exec "nim c -r -d:release -p:src tests/test_paths_json_fallback.nim"
  # meta.dat bit 4 is the sole authority on the paths.dat record layout: the
  # line-only and Layout A record spaces overlap (a 97-byte ASCII path decodes
  # as a complete Layout A record), so a reader that infers the layout from
  # the bytes answers a line-only trace with a truncated path, a fabricated
  # per-file line table and the wrong step line — with no error.
  exec "nim c -r -d:release -p:src tests/test_paths_dat_layout_authority.nim"
  # A column-aware file's table is decided by the writer at the file's first
  # mention: all-zero tables get one position, a missing table the
  # conventional one, whose columns are clamped and lines bounded.
  exec "nim c -r -d:release -p:src tests/test_column_table_decided_at_first_mention.nim"
  # A line-only global_position_index says nothing about how its integers were
  # apportioned between files, and the two writers of this container format
  # disagree — prefixSum[path_id] + (line - 1) here, (path_id shl 32) or line
  # in the Rust codetracer_trace_writer. Inverting one is an assumption, so
  # it has to be a falsifiable one: an address outside the space is refused
  # by name rather than clamped into a file that exists.
  exec "nim c -r -d:release -p:src tests/test_line_only_position_space.nim"
  # The file boundary in that space. An address is prefixSum[file_id] +
  # (line - 1), so a file's slot holds exactly the lines it has. Encoding
  # + line instead leaves each base unused and pushes a file's last line
  # into the next file's range — invisible behind an oversized stride,
  # a wrong answer at every boundary once slots are sized to real counts.
  exec "nim c -r -d:release -p:src tests/test_global_line_index_boundary.nim"
  # Registering a path extends that space by one base; it must not rebuild
  # every base. Asserted as growth (N vs 4N paths), not as a time.
  exec "nim c -r -d:release -p:src tests/test_path_registration_scales_linearly.nim"
  # A host resolving steps one call at a time (the C ABI's
  # `ct_reader_step_location`) pays about one sequential decode, not one chunk
  # decode and one position-space rebuild per step.
  exec "nim c -r -d:release -p:src tests/test_per_step_location_cost.nim"
  # The per-file line-count table (meta.dat bit 14): a line-only container
  # that STATES how large each of its files is instead of leaving a reader
  # to assume DefaultLinesPerFile. With the sizes recorded, a step past a
  # file's count addresses the next file and nothing downstream can tell
  # that apart from a real location — so the writer refuses it.
  exec "nim c -r -d:release -p:src tests/test_line_count_table.nim"
  # GDH-M1 — a path may be registered more than once (`registerPathVersion`),
  # each version gets its own correctly sized slot, and v1's addresses do not
  # move. The named falsifier arms for these four gates live behind
  # `-d:gdh1FalsifierArms` and are run by `tests/run_gdh1_gates.sh`, which
  # requires each one to turn its own gate red; they are deliberately not in
  # this corpus, whose members must all pass.
  exec "nim c -r -d:release -p:src tests/test_gdh1_path_versions.nim"
  # GDH-M2 — the reload boundary is discoverable in the container: step-stream
  # tag 0x08 (`TagSourceReload`) round-trips with its ordinal, its
  # (old_path_id, new_path_id, generation) triples and its in-flight count, and
  # a container carrying the tag WITHOUT declaring it is refused by name rather
  # than decoded into a shorter, plausible step stream. Like GDH-M1's, the
  # named falsifier arms live behind `-d:gdh2FalsifierArms` and are run by
  # `tests/run_gdh2_gates.sh`; that script also owns the byte-identity gate,
  # which needs a SECOND build of the writer (from the pinned pre-campaign
  # revision) and so cannot be a corpus member.
  exec "nim c -r -d:release -p:src tests/test_gdh2_reload_marker.nim"
  # Every reader door refuses meta.dat versions other than 6 and containers
  # other than version 5, naming both; the current versions open at the
  # recorded lines. `include`s codetracer_trace_writer_ffi to drive
  # ct_reader_open, so it needs --mm:arc and the FFI's --nimMainPrefix.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_older_versions_are_refused.nim"
  # The same rule in the other direction, for the version AFTER 5: the doors
  # that read version 5 only (the legacy reader, the native-bundle detector)
  # refuse a container declaring the version-6 header by name, and the two
  # fields' parsers (a profile and a whole-file compression scheme, both closed
  # sets -- ctfs-container.md §1a, §1b) refuse an unknown or absent value
  # rather than reading it as the permissive default. Carries its control: the same reader
  # opens a FULL container of the same recording and succeeds.
  exec "nim c -r -d:release -p:src tests/test_compact_profile_header_refusal.nim"
  # The compact profile's BODY (ctfs-container.md §1d): the reference encoder
  # and decoder round-trip every member of a real recording BYTE-EXACTLY and
  # name the same members the full profile does; a single flipped bit in the
  # directory is detected rather than silently answered with a short or
  # shifted member; and the layout is asserted against the bytes to carry no
  # mapping block and no padding, with the same assertion run against a FULL
  # container of the same recording and required to FAIL. Also prints CCP-2's
  # deliverable-4 overhead figures against a VERSION-5 baseline.
  exec "nim c -r -d:release -p:src tests/test_compact_container_layout.nim"
  # The writer chooses the profile from a measured RAW-BYTE threshold
  # (ctfs-container.md §1e), over the split-stream writer: it records the full
  # profile and converts at close, every frame inflated (§1f). The quantity is
  # the compact container's member bytes; the boundary is asserted from both
  # sides against the same recording written full, with a one-step-shorter
  # recording shown to answer differently; a stored-size rule is shown to
  # choose differently; and every chunk of the compact container is the full
  # container's frame inflated, with the full container's frames as control.
  exec "nim c -r -d:release -p:src tests/test_profile_threshold_choice.nim"
  # NewTraceReader reads version 6 in both profiles and under whole-file zstd:
  # one recording in five forms answers every query alike, a compact container
  # carrying frames does not (the control), and the version-6 header's values
  # are refused by name.
  exec "nim c -r -d:release -p:src tests/test_version_6_containers_read.nim"
  # CCP-8: the closed set of whole-file schemes in `ctfs-container.md` §1b and
  # the set this library can store and recover must be the SAME set, asserted
  # in both directions. The spec side is PARSED out of the spec rather than
  # mirrored here, so neither side can move alone.
  exec "nim c -r -d:release -p:src tests/test_every_enumerated_scheme_is_implemented_or_not_enumerated.nim"
  # The column-aware step encoding end to end: the writer's opt-in, the
  # DeltaColumn round-trip, Layout A paths.dat, the position decoder, and the
  # meta.dat unknown-flag-bit rejection that keeps the extension clean.
  exec "nim c -r -d:release -p:src tests/test_column_aware_steps.nim"
  # A function declared in a file no step visited is written at close, with its
  # path in the space its address is computed in (and in meta.dat's list).
  exec "nim c -r -d:release -p:src tests/test_function_in_a_file_with_no_steps.nim"
  exec "nim c -r -d:release -p:src tests/test_function_declared_before_a_version.nim"
  # A funcs.dat/types.dat record that is a bare name (the pre-b891a0f writer's
  # shape) is refused with a message that says so.
  exec "nim c -r -d:release -p:src tests/test_name_only_funcs_refusal.nim"
  # A column-aware trace may table some of its files and not others, and the
  # two kinds of file take different amounts of the position space. Writer
  # and reader size them by one rule; sizing an untabled file 0 in the reader
  # put every later file's base too low and answered out of the file before.
  exec "nim c -r -d:release -p:src tests/test_mixed_column_aware_position_space.nim"
  exec "nim c -r -d:release -p:src tests/test_reader_calls_events.nim"
  exec "nim c -r -d:release -p:src tests/test_reader_integration.nim"
  # The Nim reader answers a step-map lookup of line 0 as line 1. Holding
  # this library's bundles against the Rust readers is the job of
  # codetracer-trace-format-conformance, which depends on both.
  exec "nim c -r -d:release -p:src tests/test_step_map_line_zero_lookups.nim"
  exec "nim c -r -p:src tests/test_streaming_value_encoder.nim"
  exec "nim c -r -p:src tests/test_value_ref.nim"
  exec "nim c -r -d:release -p:src tests/test_multi_stream_writer.nim"
  # A recursion's returns reach the call buffer innermost first; flushing them
  # in call_key order must not cost a pass over the buffer per record.
  exec "nim c -r -d:release -p:src tests/test_deep_call_nesting_flush.nim"
  # MT7-5a: the exported, ABI-stable, per-thread crossing block that mirrors the
  # writer's `pendingCrossings` seq (read back via the C symbols the reader uses).
  exec "nim c -r -d:release -p:src tests/test_crossing_state.nim"
  exec "nim c -r -d:release -p:src tests/test_multi_stream_attach.nim"
  exec "nim c -r -d:release -p:src tests/test_linehits_builder.nim"
  # The READ side of `linehits.tc`. The builder's own lookups answer from the
  # Table it filled while recording and never touch the serialised B-tree, so a
  # consumer that did not write the trace needs its own coverage.
  exec "nim c -r -d:release -p:src tests/test_linehits_reader.nim"
  exec "nim c -r -d:release -p:src tests/test_memwrites_builder.nim"
  exec "nim c -r -d:release -p:src tests/test_step_map_builder.nim"
  # step-map.ns version 2: the specified bytes, 64 KiB chunking, line 0 keyed
  # as line 1, and the reader's refusals.
  exec "nim c -r -d:release -p:src tests/test_step_map_v2.nim"
  exec "nim c -r -p:src tests/test_partial_trace_cache.nim"
  # A file-backed cache writes a .ctp whose blocks.dat slots and
  # (remote_block, slot) presence.idx another reader can use.
  exec "nim c -r -p:src tests/test_partial_trace_cache_ctp.nim"
  exec "nim c -r -d:release -p:src tests/test_ram_cache.nim"
  exec "nim c -r -d:release -p:src tests/test_file_access.nim"
  exec "nim c -r -p:src tests/test_split_trace.nim"
  exec "nim c -r -p:src tests/test_trace_storage_config.nim"
  exec "nim c -r -p:src tests/test_path_filter.nim"
  # `events.log` / `events.fmt` are not part of the trace format: every
  # reader (library, legacy TraceReader, C ABI, ct-print) refuses a container
  # carrying either, by name, and the C ABI refuses the formats that wrote one.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src -p:tests tests/test_retired_streams_are_refused.nim"
  # A refresh follows a container being written incrementally (`ctfs-container.md` §6).
  exec "nim c -r -p:src tests/test_follow_is_incremental.nim"
  # Every container is read in the spec stream layout whatever its presence
  # bits say; one in the retired record-table layout is refused by name.
  exec "nim c -r -p:src tests/test_spec_layout_always.nim"
  # ct-print reports a step position it cannot resolve instead of emitting
  # the plausible wrong (path, line) the unchecked inverse produces.
  exec "nim c -r -d:release -p:src tests/test_ct_print_unresolvable_position.nim"
  # ct-print's native MCR decoder, on a container built with this library's
  # writers (meta.dat with MCR fields, paths.dat, tNNNN streams, eventlog.*):
  # the decoded document, its golden, and the refusals — a corrupted header,
  # the retired `event_log.*` words, a lone event-log member, an unassigned
  # event-log kind.
  exec "nim c -r -d:release -p:src tests/test_ct_print_native.nim"
  # ct-print prints a read's full content when eventlog.dat carries a preview
  # of it, taking the bytes from the thread-stream record with the same geid.
  exec "nim c -r -d:release -p:src tests/test_ct_print_event_log_preview.nim"
  # ct-print's native decoder expands evSyncOrderedAtomic (type 141) into
  # its acquire and release, byte for byte the two events, and refuses one in a
  # recording whose meta.dat does not declare flags_ext bit 1, or of a size
  # other than 64.
  exec "nim c -r -d:release -p:src tests/test_native_decoder_ordered_atomic.nim"
  # Line-only orphan pending-value carry-forward (92fce3a regression).
  # `include`s codetracer_trace_writer_ffi, so it needs --mm:arc and the
  # --nimMainPrefix the FFI's NimMain importc expects (see buildStaticLib).
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_line_only_orphan_carry_forward.nim"
  # A call's staged arguments must surface at the callee's definition line,
  # not at a position inherited from a different logical unit.
  # Same FFI-`include` compile requirements as the test above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_orphan_call_args_step_location.nim"
  # A variable registered after a column nudge must land on the step that
  # nudge belongs to, and a column offered for a file with no per-line table
  # must not move the step to another line. This file existed for months
  # without being listed here, so it went on describing a pipeline that had
  # moved on and nothing contradicted it.
  # Same FFI-`include` compile requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_pending_value_after_delta_column.nim"
  # `ct-print --full` has ONE implementation, and its call_exit order obeys
  # the format's rule. The shipped binary and the in-process builder the test
  # corpus links were two near-copies that drifted for three months; this
  # compares them on a container whose calls share an exit step, which is the
  # only shape where the ordering is decided by the assembler rather than by
  # the step index.
  exec "nim c -r -d:release -p:src -p:tests tests/test_ct_print_agreement.nim"
  # `ct-print --full` prints an address, type id, exception type id or thread
  # id of 2^63 or more as its unsigned decimal value instead of aborting the
  # whole dump with RangeDefect; below 2^63 each stays an ordinary integer.
  # Builds ct-print through `tests/ct_print_binary.nim`, hence `-p:tests`.
  exec "nim c -r -d:release -p:src -p:tests tests/test_ct_print_full_large_unsigned.nim"
  # `ct-print --spans` and `--correlation-index` parse meta.dat before any
  # other member and refuse a container whose meta.dat this build refuses
  # (an unknown flags_ext bit), naming it; an absent meta.dat is not refused.
  # Builds ct-print through `tests/ct_print_binary.nim`, hence `-p:tests`.
  exec "nim c -r -d:release -p:src -p:tests tests/test_ct_print_refuses_unparsed_meta_dat.nim"
  # `ct-print --full` / `--events` / `--json` / `--json-events`, on
  # split-stream and native containers, stream their output in memory
  # proportional to the trace and finish in seconds on a Python-shaped
  # container (~280 K exec records, ~37 K calls), byte-identical to the
  # in-process rendering.
  # They used to hold the whole document twice and scan every call per step:
  # 32 GB and ~20 minutes on an 11 MB trace. Builds ct-print through
  # `tests/ct_print_binary.nim`, hence `-p:tests`.
  exec "nim c -r -d:release -p:src -p:tests tests/test_ct_print_full_streams.nim"
  # ct-print's JSON modes used to copy recorded bytes (value blobs, I/O
  # payloads and metadata, exception messages) into strings byte for byte,
  # so their output was not valid UTF-8. Every mode must now print
  # well-formed UTF-8 and round-trip those bytes through a hex/base64 field.
  # Builds ct-print through `tests/ct_print_binary.nim`, hence `-p:tests`.
  exec "nim c -r -d:release -p:src -p:tests tests/test_ct_print_json_recorded_bytes.nim"
  # `NewTraceReader.callForStep` / `enclosingCallKey` answer exactly their
  # definition on every step of a deep and wide call tree (shared exit steps
  # at close, a drained entry past the last step, stepless callees), checked
  # against a brute-force reading of it. The answer now comes from an index
  # instead of a walk back over every returned sibling.
  exec "nim c -r -d:release -p:src tests/test_call_for_step_matches_reference.nim"
  # A step count is the number of step records: raise, catch and thread
  # records are exec records but not steps, in the reader, the C ABI and
  # every ct-print view.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src -p:tests tests/test_logical_step_count.nim"
  # The reader C FFI exports. Like the two tests above it `include`s the FFI
  # module, so it needs --mm:arc and the --nimMainPrefix. It had never been
  # listed here either: its fixture declared a container it had not written,
  # every value lookup was refused, and the refusal was turned into an empty
  # string that the assertions read as "no values".
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_reader_ffi.nim"
  # An empty type, variable or function name is a name: the reader's C ABI
  # returns it as a non-nil zero-length buffer, nil only on failure.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_reader_ffi_empty_names.nim"
  # The 2026-10 revision through the C ABI: every value tag 0-9, every
  # EventLogKind exactly, record framing, meta.dat v6 written once at the
  # first record and the declared source-reload capability.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_fmt_2026_10.nim"
  # Every test file is reachable from this task. Two were not, for months
  # each, and both described behaviour that had moved on without them.
  exec "nim c -r -d:release -p:src tests/test_every_test_is_listed.nim"
  # #601: an I/O event must be attributed to the step of the line that wrote
  # it. The FFI buffers one step, so `stepCount - 1` named the PREVIOUS step
  # and the flow view rendered program output one source line too high.
  # Same FFI-`include` compile requirements as the two tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_io_event_pending_step_attribution.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_linehits_and_correlation_index.nim"
  # The C ABI's view of the paths.dat layout question: meta.dat bit 4 decides,
  # `ct_reader_column_aware_paths_suspected` reports a record set that also
  # decodes as Layout A, and `ct_reader_open_assume_column_aware_paths` is the
  # caller's opt-in recovery — which refuses by name rather than falling back.
  # Same FFI-`include` compile requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_reader_ffi_column_aware_paths.nim"
  # The C ABI's step-location accessors — what codetracer's db-backend turns
  # into DAP stackTrace frames — refuse a line-only position their address
  # space cannot address instead of clamping it into a file that exists, and
  # still answer every position this repository's writer produces.
  # Same FFI-`include` compile requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_reader_ffi_line_only_position_space.nim"
  # The C ABI's door to the per-file line-count table. Every non-Nim recorder
  # drives this writer through the C entry points, so a mandatory-count
  # contract that only the Nim API enforces is not enforced at all: the
  # implicit path registration `trace_writer_register_step` performs has no
  # count, and must be refused by name rather than silently dropping the step.
  # Same FFI-`include` compile requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_line_count_table.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_column_table_decided_at_first_mention.nim"
  # A path or variable name registered through the C ABI is interned when it
  # is registered, as the native API interns it, not when a record first
  # refers to it. Same FFI-`include` compile requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_register_path_and_varname.nim"
  # Values staged when a recording ends go to the last STEP's value record,
  # not to a thread-switch record after it, even across a value-chunk boundary.
  # Same FFI-`include` compile requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_trailing_values_attach_to_the_last_step.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_exceptions_reach_the_container.nim"
  # A reload marker written through the C ABI follows the step registered
  # before it (the pending step is flushed first). Same FFI-`include` compile
  # requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_source_reload_order.nim"
  # A call registered through the C ABI begins at the next step, never at the
  # step pending when it arrived.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_call_entry_is_the_next_step.nim"
  # A call that emits no step must not leave the argument values staged after
  # its `register_call` pending for the caller's next step (they stay on the
  # call record), nor take the caller's own staged values with it. Same
  # FFI-`include` compile requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_bodyless_call_args.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_refused_column_stays_with_its_step.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_block_size_is_one_of_three.nim"
  # Every open entry point -- by path, from bytes, `refresh`, the C ABI and
  # ct-print -- takes the block size and the root directory from the
  # container's header, not from the 4096-byte, 31-slot defaults.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_open_new_trace_reads_the_declared_root.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_meta_text_is_utf8.nim"
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_assignment_refuses_unknown_kinds.nim"
  # Every class of C ABI entry point reports its failure to the caller, and
  # the guard that does it is on every exported proc. Then the two mutation
  # builds, each removing one half of the guard: the test must FAIL under both,
  # or it is not measuring the guard.
  exec "nim c -r -d:release -d:ffiFaultInjection --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_failures_reach_the_caller.nim"
  ffiMutationControls()
  # The C ABI's in-memory constructors: an embedder with no filesystem gets a
  # container's BYTES rather than a file. Carries its own positive control (the
  # file arm, in the same directory) and its own mutation control (one extra
  # step), which is what showed that a container's LENGTH cannot tell two
  # traces apart. Same FFI-`include` compile requirements as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_in_memory.nim"
  # The C ABI lets a caller PIN the recording identity instead of having one
  # minted. Carries its own control — a writer that does not call the setter
  # gets a different, valid id — without which the positive assertion cannot
  # tell a working setter from a no-op. Same FFI-`include` compile requirements
  # as the tests above.
  exec "nim c -r -d:release --mm:arc --nimMainPrefix:codetracerTraceWriter -p:src tests/test_ffi_recording_id.nim"
  # The C ABI builds for a target with no filesystem, and `ctHasFilesystem`
  # removes EXACTLY the two entry points that name a file. Re-runs the compiler
  # over src/ with `--os:any --cpu:wasm32 --compileOnly` and reads the emitted
  # C, so it needs no cross toolchain.
  exec "nim c -r -d:release -p:src tests/test_freestanding_writer_surface.nim"
  # Every src/ module passes `nim check` under -d:nimPreviewSlimSystem, as
  # the Nim fork's compiler-linked tools (nimony's nifler) build it. Drives
  # the compiler over src/ with its own temporary nimcache.
  exec "nim c -r tests/test_library_compiles_under_slim_system.nim"
  # Every `trace_writer_*` entry point the FFI exports is DECLARED in the C
  # header hosts vendor, or is on a named backlog. "Exported but undeclared"
  # breaks no build and fails no test — it just silently removes a capability
  # from every caller — and it has now landed three times (GDH-M3 twice,
  # GDH-M6's `trace_writer_set_recording_id` once, the last of which made
  # byte-identical GDScript recordings impossible for as long as nobody
  # looked). Reads the real FFI source and the real header; no toolchain.
  exec "nim c -r -d:release -p:src tests/test_c_header_declares_the_writer_abi.nim"

task regenerateFixtures, "Regenerate .expected golden fixture files":
  exec "nim c -r tests/generate_golden_fixtures.nim"

task bench, "Run benchmarks":
  exec "nim c -d:release -r tests/bench_seekable_zstd.nim"
  exec "nim c -d:release -r tests/bench_split_binary.nim"
  # M34b: the two ChunkedCompressedTable microbenchmarks moved here out of
  # tests/test_chunked_compressed_table.nim (thresholds carried over verbatim).
  # Both measure the host — see the header of tests/bench_chunked_table.nim.
  exec "nim c -d:release -r tests/bench_chunked_table.nim"
  exec "nim c -d:release -r tests/bench_varint.nim"
  exec "nim c -d:release -r -p:src tests/bench_streaming_writer.nim"
  exec "nim c -d:release -r -p:src tests/test_exec_stream.nim"

task benchSuite, "Run unified benchmark regression suite":
  exec "nim c -d:release -r -p:src tests/bench_regression_suite.nim"

task benchSplitBinary, "Run split-binary benchmarks":
  exec "nim c -d:release -r tests/bench_split_binary.nim"

task buildCtPrint, "Build ct-print utility":
  exec "nim c -d:release --mm:arc -p:src -o:ct-print src/codetracer_ct_print.nim"

task buildCtSpace, "Build ct-space utility":
  exec "nim c -d:release --mm:arc -p:src -o:ct-space src/codetracer_ct_space.nim"

task buildCtfsSalvage, "Build ctfs-salvage utility":
  exec "nim c -d:release --mm:arc -p:src -o:ctfs-salvage src/codetracer_ctfs_salvage.nim"

task testReader, "Run trace reader tests":
  exec "nim c -r -p:src tests/test_trace_reader.nim"

task buildStaticLib, "Build static library (C FFI)":
  # The flags live in build_ffi.nims, the one build every producer of the
  # archive runs (this task, the flake's trace-writer-ffi package, and the
  # Rust `codetracer_trace_writer_nim` crate's build.rs).
  exec "nim e --hints:off build_ffi.nims"

task buildSharedLib, "Build shared library (C FFI)":
  exec "nim e --hints:off build_ffi.nims --app:lib"

task testFfiThreads, "C hosts: close after the recording thread exited; concurrent writers":
  # The host library is built --threads:off with a process lock around every
  # entry point (src/codetracer_trace_writer_ffi_runtime.c). Two hosts, each
  # with a control that proves it still reaches the defect it guards:
  #
  #  * test_ffi_worker_thread_exit.c must PASS against the shipped flags and
  #    CRASH against an archive built --threads:on (per-thread heaps);
  #  * test_ffi_concurrent_writers.c must PASS against the shipped flags and
  #    FAIL against one built -d:ffiNoProcessLock (one heap, no lock).
  when hostOS == "windows":
    echo "SKIP: testFfiThreads uses pthreads and mmap"
  else:
    let dir = "build/ffi-threads"
    mkDir(dir)
    # The shipped archive is build_ffi.nims's; the two controls are the same
    # build with one override each, passed after `--` so it wins.
    let build = "nim e --hints:off build_ffi.nims"
    exec build & " --nimcache:" & dir & "/nc-ship --out:" & dir & "/lib-ship.a -- --hints:off"
    exec build & " --nimcache:" & dir & "/nc-tls --out:" & dir & "/lib-tls.a -- --hints:off --threads:on --warnings:off"
    exec build & " --nimcache:" & dir & "/nc-nolock --out:" & dir & "/lib-nolock.a -- --hints:off --warnings:off -d:ffiNoProcessLock"
    let extra = when hostOS == "macosx": " -framework Security -framework CoreFoundation" else: ""
    for t in ["worker_thread_exit", "concurrent_writers"]:
      for v in ["ship", "tls", "nolock"]:
        exec "gcc -O1 -o " & dir & "/" & t & "-" & v & " tests/test_ffi_" & t & ".c " & dir & "/lib-" & v & ".a -lzstd -lm -lpthread -I include" & extra
    exec "gcc -O1 -o " & dir & "/host_guard tests/ffi_host_guard.c"
    # `runner` prefixes the guardian's command line (an `env` assignment); the
    # guardian hands its environment on to the host it runs.
    proc guardedHost(name: string; runner = ""): int =
      let (reserved, reserveCode) = gorgeEx(dir & "/host_guard --reserve " & dir)
      let receipt = reserved.strip()
      let prefix = dir & "/guardian-result-"
      if reserveCode != 0 or not receipt.startsWith(prefix) or
          receipt.len != prefix.len + 6:
        raise newException(AssertionDefect, "FFI guardian receipt acquisition failed")
      for ch in receipt[prefix.len ..< receipt.len]:
        if ch notin {'a'..'z', 'A'..'Z', '0'..'9'}:
          raise newException(AssertionDefect, "FFI guardian receipt name refused")
      let (output, code) = gorgeEx(runner & dir & "/host_guard " & dir & "/" & name & " " & receipt)
      echo output
      let terminalProof = "FFI-GUARD-RESULT-v1\nnatural\n" & $code & "\n"
      if code == 125 or code == 126 or not fileExists(receipt) or
          readFile(receipt) != terminalProof:
        raise newException(AssertionDefect,
          "FFI host guardian refused or timed out: " & name & " (exit " & $code & ")")
      code
    for name in ["worker_thread_exit-ship", "concurrent_writers-ship"]:
      let code = guardedHost(name)
      if code != 0:
        raise newException(AssertionDefect,
          "shipped FFI host failed: " & name & " (exit " & $code & ")")
    # The host unmaps the dead worker's stack so the dead heap's descriptor,
    # which Nim keeps in thread-local storage, is gone when the main thread
    # frees into it. That holds on glibc, which places TLS inside the thread's
    # stack. macOS does not: dyld allocates a thread's TLS block with malloc
    # and frees it to malloc at thread exit, so the memory stays mapped, the
    # free into it is silently accepted, and the control passed 5/5 runs on
    # aarch64-darwin. Guard Malloc (libgmalloc(3)) unmaps every freed block,
    # which makes the use of the dead descriptor fault deterministically
    # (SIGSEGV, 3/3), while the shipped archive passes under it. A same-thread
    # close against the same --threads:on archive also passes under it, so
    # the fault is the cross-thread free and not Guard Malloc itself.
    # https://developer.apple.com/library/archive/documentation/Performance/Conceptual/ManagingMemory/Articles/MallocDebug.html
    var tlsRunner = ""
    when hostOS == "macosx":
      const gmalloc = "/usr/lib/libgmalloc.dylib"
      if not fileExists(gmalloc):
        raise newException(AssertionDefect, "testFfiThreads needs Guard Malloc (" &
          gmalloc & ") to make the --threads:on control fault on macOS")
      tlsRunner = "env DYLD_INSERT_LIBRARIES=" & gmalloc & " "
      # The positive control under the same environment: the shipped archive
      # must still pass under Guard Malloc. Without it, a Guard Malloc that
      # crashed every program would make the --threads:on control below pass
      # without having reached the cross-thread free at all.
      let shipCode = guardedHost("worker_thread_exit-ship", tlsRunner)
      if shipCode != 0:
        raise newException(AssertionDefect, "the worker-thread host FAILED " &
          "against the shipped archive under Guard Malloc (exit " & $shipCode &
          "), so a crash of the --threads:on control would prove nothing")
    # The guardian refuses a host that never ran or did not terminate
    # naturally (no receipt, or exit 125/126), so a nonzero exit here is the
    # host's own: it cannot pass this control vacuously.
    let tlsCode = guardedHost("worker_thread_exit-tls", tlsRunner)
    if tlsCode == 0:
      raise newException(AssertionDefect, "the worker-thread host PASSED against a --threads:on " &
        "archive: the test no longer reaches the cross-thread free it guards")
    # Unlocked concurrent entry into one heap is a data race, and it does not
    # always crash: on 2026-10-18 this host deadlocked on futexes with no CPU
    # time for 35 minutes. A hang is the same failure as a crash, but the
    # guardian reports its own timeout (125) as a harness failure rather than
    # as a caught race, so a hang fails the suite instead of stalling it or
    # passing the control vacuously.
    var lockCaught = false
    for attempt in 0 ..< 5:
      let code = guardedHost("concurrent_writers-nolock")
      if code != 0:
        lockCaught = true
        break
    if not lockCaught:
      raise newException(AssertionDefect, "the concurrent-writers host PASSED 5 times against an " &
        "archive without the process lock: it no longer exercises concurrent entry")
    echo "PASS: --threads:on crashes the worker-exit host (exit " & $tlsCode &
      "); no lock fails the concurrent host; the shipped flags pass both"

task testFfi, "Build and run C FFI test":
  # The archive every producer builds (see build_ffi.nims); test_ffi.c checks
  # it reports that build's configuration.
  exec "nim e --hints:off build_ffi.nims"
  # MT1: the three replay-observation chokepoints must be exported symbols so a
  # replay-time observer (MCR) can interpose on them — guard it explicitly.
  exec "bash tests/check_chokepoint_symbols.sh libcodetracer_trace_writer.a"
  # macOS: the static lib pulls in SecRandomCopyBytes (Nim's std randomness),
  # which lives in the Security framework; CoreFoundation is its transitive dep.
  # On Linux these are not needed. Without them the link fails with an
  # "Undefined symbols: _SecRandomCopyBytes" error.
  when hostOS == "macosx":
    exec "gcc -o tests/test_ffi tests/test_ffi.c ./libcodetracer_trace_writer.a -lzstd -lm -framework Security -framework CoreFoundation -I include"
  else:
    exec "gcc -o tests/test_ffi tests/test_ffi.c ./libcodetracer_trace_writer.a -lzstd -lm -I include"
  exec "./tests/test_ffi"

task testFfiMutations, "Guard mutations of test_ffi_failures_reach_the_caller must turn it red":
  ffiMutationControls()
