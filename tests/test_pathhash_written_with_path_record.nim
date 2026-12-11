## `pathhash.dat` is written with every `paths.dat` record.
##
## `internal-files.md` §"`pathhash.dat` — source content hashes": every
## runtime trace that interns a path carries `pathhash.dat`, one 17-byte record
## per `paths.dat` id, in id order — `kind` (0 = no hash, 1 = xxh3-128) and the
## XXH3-128 of the file's whole content in canonical (big-endian) byte order,
## all zero when `kind = 0`. A path version gets its own record, of its own
## content. A trace that interns no path carries no member.
##
## The writer emits the member only when asked (`enablePathHashes`), so a
## writer that does not ask still writes the container the other
## implementation's writer writes; the controls below hold both halves.
##
## Only a regular file is hashed. On POSIX the test also registers a
## character device, a FIFO with no writer and a pipe holding unread bytes:
## each must record `kind = 0` without blocking, and the pipe's bytes must
## still be there for the program that was going to read them.
##
## This test reads the member's raw bytes out of the container, so what it
## checks is the format, not this library's reader. The expected digests were
## computed by the reference C xxHash (v0.8.3, `XXH3_128bits` +
## `XXH128_canonicalFromHash`) over the exact file contents written below.

import std/[os, strutils]
when defined(posix):
  import std/posix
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

let workDir = getTempDir() / ("ctfnim-pathhash-written-" & $getCurrentProcessId())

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
  let en = w.enablePathHashes()
  check(en.isOk, "enablePathHashes: " & (if en.isErr: en.error else: ""))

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
  check(w.enablePathHashes().isOk, "enablePathHashes")
  let bytes = w.finish()
  let (_, maxEntries) = declaredGeometry(bytes)
  check(not hasInternalFile(bytes, "pathhash.dat", maxEntries),
    "a trace that interns no path must carry no pathhash.dat member")

proc test_not_enabled_no_member() =
  # Control: a writer that does not opt in writes no pathhash.dat, however
  # many paths it interns, and cannot opt in once a path is interned.
  createDir(workDir)
  let file = workDir / "plain.py"
  writeFile(file, ContentA)
  let wr = initMultiStreamWriter(workDir / "plain.ct", "plain")
  check(wr.isOk, "initMultiStreamWriter")
  var w = wr.get()
  check(w.registerPath(file).isOk, "registerPath")
  check(w.enablePathHashes().isErr,
    "enablePathHashes after a path was interned must be refused")
  check(w.registerStep(0, 1, @[]).isOk, "registerStep")
  let bytes = w.finish()
  let (_, maxEntries) = declaredGeometry(bytes)
  check(not hasInternalFile(bytes, "pathhash.dat", maxEntries),
    "a writer that did not call enablePathHashes must write no pathhash.dat")

when defined(posix):
  proc test_special_files_are_not_read() =
    discard alarm(60)   # a blocked open or read fails the test, not the run
    createDir(workDir)
    let fifo = workDir / "no-writer.fifo"
    check(mkfifo(fifo.cstring, 0o600) == 0, "mkfifo")
    var fds: array[2, cint]
    check(pipe(fds) == 0, "pipe")
    let script = "echo two\n"
    check(write(fds[1], script.cstring, script.len) == script.len,
      "write to the pipe")
    let pipePath = "/dev/fd/" & $fds[0]

    let wr = initMultiStreamWriter(workDir / "special.ct", "special")
    check(wr.isOk, "initMultiStreamWriter")
    var w = wr.get()
    check(w.enablePathHashes().isOk, "enablePathHashes")
    var ids: seq[(uint64, string)]
    for p in ["/dev/null", "/dev/zero", fifo, pipePath]:
      let id = w.registerPath(p)
      check(id.isOk, "registerPath(" & p & ")")
      ids.add((id.get(), p))
    let bytes = w.finish()
    discard alarm(0)

    # The pipe still holds every byte the program wrote to it.
    var buf = newString(64)
    let n = read(fds[0], addr buf[0], buf.len)
    check(n == script.len and buf[0 ..< n] == script,
      "registering " & pipePath & " consumed bytes from the pipe (" & $n &
      " of " & $script.len & " left)")
    discard close(fds[0])
    discard close(fds[1])

    let member = pathhashMember(bytes)
    for (id, p) in ids:
      let off = int(id) * RecordSize
      check(member[off] == 0'u8 and hexOf(member, off + 1, 16) == ZeroDigest,
        p & " is not a regular file and must record kind 0 with a zero hash")

test_one_record_per_path_id()
test_no_paths_no_member()
test_not_enabled_no_member()
when defined(posix):
  test_special_files_are_not_read()
removeDir(workDir)
echo "test_pathhash_written_with_path_record: PASS"
