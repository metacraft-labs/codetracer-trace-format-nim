## `pathhash.dat` through the library: the content a recorder passes, the
## reader's `pathHash(id)`, how it reads a member whose record count is not
## the path count (the first min(paths, records) records are used, as a
## killed or live writer leaves them), and what it refuses
## (`internal-files.md` §"`pathhash.dat` — source content hashes").

import std/[os, options, strutils]
import results
import codetracer_ctfs
import codetracer_ctfs/fixed_record_table
import codetracer_ctfs/xxh3
import codetracer_trace_writer/multi_stream_writer
import codetracer_trace_writer/new_trace_reader
import codetracer_trace_writer/interning_table
import codetracer_trace_writer/path_hash

let workDir = getTempDir() / ("ctfnim-pathhash-reader-" & $getCurrentProcessId())

proc check(cond: bool, msg: string) =
  if not cond:
    echo "FAIL: ", msg
    quit(1)

proc bytesOf(s: string): seq[byte] =
  result = newSeq[byte](s.len)
  for i, c in s:
    result[i] = byte(c)

proc finish(w: var MultiStreamTraceWriter): seq[byte] =
  let c = w.close()
  check(c.isOk, "close(): " & (if c.isErr: c.error else: ""))
  result = w.toBytes()
  discard w.closeCtfs()

proc test_content_passed_by_the_recorder_is_what_is_hashed() =
  removeDir(workDir)
  createDir(workDir)
  let onDisk = workDir / "prog.js"
  writeFile(onDisk, "stale file on disk\n")
  let ran = "what the recorder ran\n"
  let ranV2 = "what the recorder ran after the reload\n"

  let wr = initMultiStreamWriter(workDir / "content.ct", "content")
  check(wr.isOk, "initMultiStreamWriter")
  var w = wr.get()
  check(w.enableLineCountTable().isOk, "enableLineCountTable")
  check(w.enablePathHashes().isOk, "enablePathHashes")
  let id0 = w.registerPathWithContent(onDisk, bytesOf(ran), lineCount = 1)
  check(id0.isOk, "registerPathWithContent")
  # A virtual path, with no file at all, still gets a real hash.
  let id1 = w.registerPathWithContent("res://virtual.gd", bytesOf(ran),
    lineCount = 1)
  check(id1.isOk, "registerPathWithContent(virtual)")
  let id2 = w.registerPathVersionWithContent(onDisk, 1, bytesOf(ranV2))
  check(id2.isOk, "registerPathVersionWithContent")
  # The same path again, with other content: the record stays the first one.
  let again = w.registerPathWithContent("res://virtual.gd", bytesOf(ranV2),
    lineCount = 1)
  check(again.isOk and again.get() == id1.get(), "repeat registration")
  let bytes = w.finish()

  let r = openNewTraceFromBytes(bytes)
  check(r.isOk, "open: " & (if r.isErr: r.error else: ""))
  let reader = r.get()
  check(reader.hasPathHashes(), "the trace must carry pathhash.dat")
  check(reader.pathCount() == 3, "3 paths expected")
  for (id, content) in [(id0.get(), ran), (id1.get(), ran),
                        (id2.get(), ranV2)]:
    let h = reader.pathHash(id)
    check(h.isOk and h.get().isSome, "pathHash(" & $id & ")")
    check(h.get().get().kind == PathHashKindXxh3x128,
      "pathHash(" & $id & ") kind")
    check(h.get().get().digest == xxh3x128Canonical(bytesOf(content)),
      "pathHash(" & $id & ") is not the hash of the content the recorder " &
      "passed")
  check(reader.pathHash(3).isErr, "pathHash past the last path must fail")

proc test_reader_answers_kind_zero_and_file_hashes() =
  createDir(workDir)
  let file = workDir / "main.py"
  writeFile(file, "print(1)\n")
  let wr = initMultiStreamWriter(workDir / "files.ct", "files")
  check(wr.isOk, "initMultiStreamWriter")
  var w = wr.get()
  check(w.enablePathHashes().isOk, "enablePathHashes")
  let idFile = w.registerPath(file)
  let idGone = w.registerPath(workDir / "gone.py")
  check(idFile.isOk and idGone.isOk, "registerPath")
  let bytes = w.finish()
  let reader = openNewTraceFromBytes(bytes).get()
  let hf = reader.pathHash(idFile.get()).get().get()
  check(hf.kind == PathHashKindXxh3x128 and
    hf.digest == xxh3x128Canonical(bytesOf("print(1)\n")),
    "a readable file is hashed by its content")
  let hg = reader.pathHash(idGone.get()).get().get()
  var zero: array[16, byte]
  check(hg.kind == PathHashKindNone and hg.digest == zero,
    "a missing file has kind 0 and an all-zero hash")

proc test_trace_without_member_has_no_hash() =
  # A trace written without pathhash.dat (an older trace): every path answers
  # `none`, and the trace still opens.
  var ctfs = createCtfs()
  var tables = initTraceInterningTables(ctfs).get()
  check(ctfs.ensurePathId(tables, "/src/a.py").isOk, "ensurePathId")
  let reader = openNewTraceFromBytes(ctfs.toBytes())
  check(reader.isOk, "open: " & (if reader.isErr: reader.error else: ""))
  check(not reader.get().hasPathHashes(), "no member, no hashes")
  let h = reader.get().pathHash(0)
  check(h.isOk and h.get().isNone, "a path with no member answers none")

proc containerWith(paths: int, hashes: seq[PathHash]): seq[byte] =
  var ctfs = createCtfs()
  var tables = initTraceInterningTables(ctfs).get()
  for i in 0 ..< paths:
    check(ctfs.ensurePathId(tables, "/src/f" & $i & ".py").isOk,
      "ensurePathId")
  var t = initFixedRecordTableWriter(ctfs, PathHashMember,
    PathHashRecordSize).get()
  for h in hashes:
    check(ctfs.append(t, encodePathHash(h)).isOk, "append hash")
  ctfs.toBytes()

proc test_counts_that_differ_read_as_a_prefix() =
  let one = hashSourceContent("one")
  let two = hashSourceContent("two")
  # Equal counts: every path has its record.
  let equal = openNewTraceFromBytes(containerWith(2, @[one, two]))
  check(equal.isOk, "two paths, two hash records must open")
  check(equal.get().pathHash(1).get().get() == two, "record 1")
  # Fewer records than paths (a writer killed, or a live read, between a
  # path and its hash): the trace opens, the paths past the last record have
  # no hash, and the earlier ones keep theirs.
  let fewer = openNewTraceFromBytes(containerWith(3, @[one]))
  check(fewer.isOk, "three paths with one hash record must open: " &
    (if fewer.isErr: fewer.error else: ""))
  check(fewer.get().pathHash(0).get().get() == one,
    "the first path keeps its record")
  for id in 1'u64 .. 2'u64:
    let h = fewer.get().pathHash(id)
    check(h.isOk and h.get().isNone,
      "path " & $id & " has no record and must answer none")
  # More records than paths: the extra record names no path and is not used.
  let more = openNewTraceFromBytes(containerWith(1, @[one, two]))
  check(more.isOk, "one path with two hash records must open")
  check(more.get().pathHash(0).get().get() == one, "record 0")
  let past = more.get().pathHash(1)
  check(past.isErr and PathHashMember in past.error,
    "an id past the last path is an error naming pathhash.dat")

proc test_partial_record_is_refused() =
  # 18 bytes: one record and one stray byte, which no appending writer leaves.
  var ctfs = createCtfs()
  var tables = initTraceInterningTables(ctfs).get()
  check(ctfs.ensurePathId(tables, "/src/a.py").isOk, "ensurePathId")
  var f = ctfs.addFile(PathHashMember).get()
  var raw = @(encodePathHash(hashSourceContent("x")))
  raw.add(0'u8)
  check(ctfs.writeToFile(f, raw).isOk, "write the member")
  let r = openNewTraceFromBytes(ctfs.toBytes())
  check(r.isErr and PathHashMember in r.error,
    "a member that is not whole records must be refused, naming " &
    "pathhash.dat: " & (if r.isErr: r.error else: "it opened"))

proc test_kind_zero_with_a_hash_is_refused_by_record() =
  var bad: array[PathHashRecordSize, byte]
  bad[5] = 1   # kind 0, a non-zero hash byte
  var ctfs = createCtfs()
  var tables = initTraceInterningTables(ctfs).get()
  check(ctfs.ensurePathId(tables, "/src/a.py").isOk, "ensurePathId")
  var t = initFixedRecordTableWriter(ctfs, PathHashMember,
    PathHashRecordSize).get()
  check(ctfs.append(t, bad).isOk, "append")
  let r = openNewTraceFromBytes(ctfs.toBytes())
  check(r.isOk, "the trace opens")
  let h = r.get().pathHash(0)
  check(h.isErr and PathHashMember in h.error,
    "kind 0 with a non-zero hash must be refused, naming pathhash.dat")

proc test_shared_interning_writer_cannot_enable_hashes() =
  # A writer interning through another producer's tables never sees the ids
  # that producer assigns, so it cannot keep one record per path id.
  var ctfs = createCtfs()
  var tables = initTraceInterningTables(ctfs).get()
  var w = initMultiStreamWriterAttached(addr ctfs, "shared",
    sharedInterning = addr tables).get()
  let en = w.enablePathHashes()
  check(en.isErr, "enablePathHashes must be refused on a shared-interning writer")
  check(w.registerPath("/src/a.py").isOk, "registerPath")
  check(w.close().isOk, "close")
  let (_, maxEntries) = declaredGeometry(ctfs.toBytes())
  check(not hasInternalFile(ctfs.toBytes(), PathHashMember, maxEntries),
    "a shared-interning writer writes no pathhash.dat")

proc test_failed_member_does_not_fail_the_recording() =
  # The member is best-effort. Here its creation fails (another member already
  # holds the name): every registration still succeeds, the writer's own path
  # list stays in step with paths.dat, the failure is reported, and the trace
  # reads with no hash for any path.
  var ctfs = createCtfs()
  discard ctfs.addFile(PathHashMember).get()
  var w = initMultiStreamWriterAttached(addr ctfs, "failing").get()
  check(w.enablePathHashes().isOk, "enablePathHashes")
  let a = w.registerPath("/src/a.py")
  let b = w.registerPath("/src/b.py")
  let again = w.registerPath("/src/a.py")
  check(a.isOk and b.isOk and again.isOk and again.get() == a.get(),
    "registrations must succeed when the hash member cannot be written")
  check(w.registerStep(b.get(), 1, @[]).isOk, "registerStep")
  check(w.pathHashFailure().len > 0 and PathHashMember in w.pathHashFailure(),
    "the failure must be reported, naming pathhash.dat")
  check(w.close().isOk, "close")
  let r = openNewTraceFromBytes(ctfs.toBytes())
  check(r.isOk, "the trace must open: " & (if r.isErr: r.error else: ""))
  check(r.get().pathCount() == 2, "both paths are in the trace")
  for id in 0'u64 .. 1'u64:
    let h = r.get().pathHash(id)
    check(h.isOk and h.get().isNone, "path " & $id & " has no hash")

proc test_unknown_kind_is_refused_by_record() =
  var bad = hashSourceContent("x")
  bad.kind = 7
  let r = openNewTraceFromBytes(containerWith(2,
    @[hashSourceContent("ok"), bad]))
  check(r.isOk, "a well-counted member opens: " &
    (if r.isErr: r.error else: ""))
  check(r.get().pathHash(0).isOk, "a known kind answers")
  let unknown = r.get().pathHash(1)
  check(unknown.isErr and PathHashMember in unknown.error,
    "an unknown kind is refused, not guessed, naming pathhash.dat")

test_content_passed_by_the_recorder_is_what_is_hashed()
test_reader_answers_kind_zero_and_file_hashes()
test_trace_without_member_has_no_hash()
test_counts_that_differ_read_as_a_prefix()
test_partial_record_is_refused()
test_kind_zero_with_a_hash_is_refused_by_record()
test_shared_interning_writer_cannot_enable_hashes()
test_failed_member_does_not_fail_the_recording()
test_unknown_kind_is_refused_by_record()
removeDir(workDir)
echo "test_pathhash_reader: PASS"
