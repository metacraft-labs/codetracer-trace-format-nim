## Every write prefix of a trace that records path hashes opens.
##
## A writer killed at any write leaves the file as far as that write
## (`ctfs-container.md` §6, "Durability"), and a live reader can read between
## any two writes. Root entries are published one at a time, in slot order,
## and `paths.dat`'s slot comes before `pathhash.dat`'s, so there are prefixes
## where a path is published and its hash record is not yet. Such a prefix
## must read like any other: up to what was published, the newest path
## answering `none` from `pathHash` (`internal-files.md` §"`pathhash.dat` —
## source content hashes"), never refused for the counts differing.
##
## The production multi-stream writer writes a trace with path hashes on into
## a streaming container the test owns, with the write tap on, registering
## paths between published batches of steps. The file is rebuilt write by
## write, and each prefix is opened with the production reader.
##
## Null prediction: a reader that refuses differing counts (the rule this
## library had first) is reported at the prefixes between a path's
## publication and its hash's; the test also requires that such prefixes
## occur, so it cannot pass on a writer that never opens the window.

import std/[os, options, strutils]
import results
import codetracer_ctfs/[container, streaming]
import codetracer_trace_writer/multi_stream_writer
import codetracer_trace_writer/new_trace_reader
import codetracer_trace_writer/path_hash
import ./keyed_harness

proc fail(msg: string) =
  echo "FAIL: ", msg
  quit(1)

proc memberLen(bytes: seq[byte], name: string): int =
  ## The published size of `name`, or -1 when the root does not name it.
  let (blockSize, maxEntries) = declaredGeometry(bytes)
  if not hasInternalFile(bytes, name, maxEntries): return -1
  let r = readInternalFile(bytes, name, blockSize, maxEntries)
  if r.isErr: return -1
  r.get().len

when isMainModule:
  let dir = getTempDir() / ("ctfnim-pathhash-prefix-" & $getCurrentProcessId())
  createDir(dir)
  var sources: seq[string]
  for i in 0 ..< 6:
    let f = dir / ("m" & $i & ".py")
    writeFile(f, "x = " & $i & "\n")
    sources.add f
  let path = dir / "trace.ct"
  var c = createCtfsStreaming(path).get()
  let log = installTaps(c)
  var w = initMultiStreamWriterAttached(addr c, "pathhash_prefix",
    chunkSize = 8).get()
  doAssert w.enablePathHashes().isOk
  doAssert w.setWorkdir("/w").isOk
  let vn = w.registerVarname("x").get()
  var step = 0
  for f in sources:
    let p = w.registerPath(f).get()
    for k in 1 .. 20:
      inc step
      doAssert w.registerStep(p, uint64(k mod 5 + 1), [VariableValue(
        varnameId: vn, data: @[byte(step and 0xff)])]).isOk
    c.publish()
  doAssert w.close().isOk
  doAssert w.pathHashFailure().len == 0, w.pathHashFailure()
  c.removeTaps()
  doAssert c.closeCtfs().isOk
  removeDir(dir)

  var rep = initReplay(log, false)
  var prefixes, opened, window = 0
  while true:
    inc prefixes
    let bytes = rep.file[]
    let label = "prefix " & $rep.next & "/" & $log.events.len
    let r = openNewTraceFromBytes(bytes)
    if r.isErr:
      if "pathhash" in r.error:
        fail(label & " is refused for its path hashes: " & r.error)
    else:
      inc opened
      let reader = r.get()
      let paths = reader.pathCount()
      let hashBytes = memberLen(bytes, PathHashMember)
      if hashBytes >= 0 and paths > 0:
        let records = uint64(hashBytes div PathHashRecordSize)
        for id in 0'u64 ..< paths:
          let h = reader.pathHash(id)
          if h.isErr:
            fail(label & ": pathHash(" & $id & "): " & h.error)
          if id < records and h.get().isNone:
            fail(label & ": path " & $id & " has a record and answered none")
          if id >= records and h.get().isSome:
            fail(label & ": path " & $id & " has no record and answered one")
          if id < records and h.get().get().kind != PathHashKindXxh3x128:
            fail(label & ": path " & $id & " was a readable file, kind " &
              $h.get().get().kind)
        if records < paths: inc window
    if rep.atEnd: break
    rep.applyNext()

  if window == 0:
    fail("no prefix published a path before its hash record; the test did " &
      "not reach the case it exists for")
  echo "PASS test_pathhash_every_write_prefix (", prefixes, " prefixes, ",
    opened, " opened, ", window, " with a path published before its hash)"
