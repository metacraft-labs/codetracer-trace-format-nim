## `pathhash.dat` through the library: the content a recorder passes, the
## reader's `pathHash(id)`, and the reader's refusal of a member whose record
## count is not the path count (`internal-files.md` §"`pathhash.dat` — source
## content hashes").

import std/[os, options]
import results
import codetracer_ctfs
import codetracer_ctfs/fixed_record_table
import codetracer_ctfs/xxh3
import codetracer_trace_writer/multi_stream_writer
import codetracer_trace_writer/new_trace_reader
import codetracer_trace_writer/interning_table
import codetracer_trace_writer/path_hash

let workDir = getTempDir() / "ctfnim-pathhash-reader"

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

proc test_count_mismatch_is_refused() =
  let one = hashSourceContent("one")
  # Control: matching counts open.
  check(openNewTraceFromBytes(containerWith(2, @[one, one])).isOk,
    "two paths, two hash records must open")
  let fewer = openNewTraceFromBytes(containerWith(2, @[one]))
  check(fewer.isErr, "two paths with one hash record must be refused")
  let more = openNewTraceFromBytes(containerWith(1, @[one, one]))
  check(more.isErr, "one path with two hash records must be refused")
  # Hashes without any path are refused too.
  check(openNewTraceFromBytes(containerWith(0, @[one])).isErr,
    "a hash record with no path must be refused")

proc test_unknown_kind_is_refused_by_record() =
  var bad = hashSourceContent("x")
  bad.kind = 7
  let r = openNewTraceFromBytes(containerWith(2,
    @[hashSourceContent("ok"), bad]))
  check(r.isOk, "a well-counted member opens: " &
    (if r.isErr: r.error else: ""))
  check(r.get().pathHash(0).isOk, "a known kind answers")
  check(r.get().pathHash(1).isErr, "an unknown kind is refused, not guessed")

test_content_passed_by_the_recorder_is_what_is_hashed()
test_reader_answers_kind_zero_and_file_hashes()
test_trace_without_member_has_no_hash()
test_count_mismatch_is_refused()
test_unknown_kind_is_refused_by_record()
removeDir(workDir)
echo "test_pathhash_reader: PASS"
