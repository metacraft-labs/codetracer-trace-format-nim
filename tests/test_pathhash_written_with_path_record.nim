## `pathhash.dat` is written with every `paths.dat` record.
##
## `internal-files.md` §"`pathhash.dat` — source content hashes": every
## runtime trace that interns a path carries `pathhash.dat`, one 17-byte record
## per `paths.dat` id, in id order — `kind` (0 = no hash, 1 = xxh3-128) and the
## XXH3-128 of the file's whole content in canonical (big-endian) byte order,
## all zero when `kind = 0`. A path version gets its own record, of its own
## content. A trace that interns no path carries no member.
##
## This test reads the member's raw bytes out of the container, so what it
## checks is the format, not this library's reader. The expected digests were
## computed by the reference C xxHash (v0.8.3, `XXH3_128bits` +
## `XXH128_canonicalFromHash`) over the exact file contents written below.

import std/[os, strutils]
import results
import codetracer_trace_writer/multi_stream_writer
import codetracer_trace_writer/new_trace_reader
import codetracer_ctfs/container

const
  RecordSize = 17
  ContentA = "print(\"hello\")\n"
  ContentA_Digest = "d3a3e3bb86c3c477b38dc2e301fd8e29"
  ContentBv1 = "x = 1\n"
  ContentBv1_Digest = "7298ca6b1c4f816bcca6297538b6249e"
  ContentBv2 = "x = 1\ny = 2\n"
  ContentBv2_Digest = "2cceeee7f3b0a8a79520d3ef59ca347f"
  ZeroDigest = "00000000000000000000000000000000"

let workDir = getTempDir() / "ctfnim-pathhash-written"

proc check(cond: bool, msg: string) =
  if not cond:
    echo "FAIL: ", msg
    quit(1)

proc finish(w: var MultiStreamTraceWriter): seq[byte] =
  let c = w.close()
  check(c.isOk, "close(): " & (if c.isErr: c.error else: ""))
  result = w.toBytes()
  discard w.closeCtfs()
  check(result.len > 0, "the writer produced an empty container")

proc hexOf(raw: openArray[byte], first, count: int): string =
  for i in first ..< first + count:
    result.add(toHex(raw[i], 2).toLowerAscii)

proc pathhashMember(bytes: seq[byte]): seq[byte] =
  let (blockSize, maxEntries) = declaredGeometry(bytes)
  check(hasInternalFile(bytes, "pathhash.dat", maxEntries),
    "the trace interns paths but carries no pathhash.dat member")
  let r = readInternalFile(bytes, "pathhash.dat", blockSize, maxEntries)
  check(r.isOk, "pathhash.dat does not read: " &
    (if r.isErr: r.error else: ""))
  r.get()

proc test_one_record_per_path_id() =
  removeDir(workDir)
  createDir(workDir)
  let fileA = workDir / "a.py"
  let fileB = workDir / "b.py"
  let missing = workDir / "does-not-exist.py"
  let dir = workDir / "a-directory"
  writeFile(fileA, ContentA)
  writeFile(fileB, ContentBv1)
  createDir(dir)

  let wr = initMultiStreamWriter(workDir / "trace.ct", "pathhash")
  check(wr.isOk, "initMultiStreamWriter: " & (if wr.isErr: wr.error else: ""))
  var w = wr.get()
  check(w.enableLineCountTable().isOk, "enableLineCountTable refused")

  let idA = w.registerPath(fileA, lineCount = 1)
  check(idA.isOk, "registerPath(a.py)")
  let idMissing = w.registerPath(missing, lineCount = 1)
  check(idMissing.isOk, "registerPath(missing)")
  let idDir = w.registerPath(dir, lineCount = 1)
  check(idDir.isOk, "registerPath(directory)")
  let idB1 = w.registerPath(fileB, lineCount = 1)
  check(idB1.isOk, "registerPath(b.py v1)")
  # The program's source changes under the recorder: a second version.
  writeFile(fileB, ContentBv2)
  let idB2 = w.registerPathVersion(fileB, 2)
  check(idB2.isOk, "registerPathVersion(b.py v2): " &
    (if idB2.isErr: idB2.error else: ""))
  # A repeat registration interns nothing and so hashes nothing.
  let idA2 = w.registerPath(fileA, lineCount = 1)
  check(idA2.isOk and idA2.get() == idA.get(),
    "a repeat registerPath must return the existing id")
  check(w.registerStep(idA.get(), 1, @[]).isOk, "registerStep")

  let bytes = w.finish()
  let r = openNewTraceFromBytes(bytes)
  check(r.isOk, "openNewTraceFromBytes: " & (if r.isErr: r.error else: ""))
  let pathCount = r.get().pathCount()
  check(pathCount == 5, "expected 5 paths.dat records, got " & $pathCount)

  let member = pathhashMember(bytes)
  check(member.len == int(pathCount) * RecordSize,
    "pathhash.dat holds " & $member.len & " bytes for " & $pathCount &
    " path(s); expected one " & $RecordSize & "-byte record per path id")

  let expected = [
    (idA.get(), 1'u8, ContentA_Digest, "a.py (exists)"),
    (idMissing.get(), 0'u8, ZeroDigest, "a path that does not exist"),
    (idDir.get(), 0'u8, ZeroDigest, "a directory"),
    (idB1.get(), 1'u8, ContentBv1_Digest, "b.py, version 1"),
    (idB2.get(), 1'u8, ContentBv2_Digest, "b.py, version 2"),
  ]
  for (id, kind, digest, what) in expected:
    let off = int(id) * RecordSize
    check(member[off] == kind, what & " (id " & $id & "): kind " &
      $member[off] & ", expected " & $kind)
    let got = hexOf(member, off + 1, 16)
    check(got == digest, what & " (id " & $id & "): digest " & got &
      ", expected " & digest)

proc test_no_paths_no_member() =
  # Control: a trace that interns no path carries no pathhash.dat.
  createDir(workDir)
  let wr = initMultiStreamWriter(workDir / "nopaths.ct", "nopaths")
  check(wr.isOk, "initMultiStreamWriter")
  var w = wr.get()
  let bytes = w.finish()
  let (_, maxEntries) = declaredGeometry(bytes)
  check(not hasInternalFile(bytes, "pathhash.dat", maxEntries),
    "a trace that interns no path must carry no pathhash.dat member")

test_one_record_per_path_id()
test_no_paths_no_member()
removeDir(workDir)
echo "test_pathhash_written_with_path_record: PASS"
