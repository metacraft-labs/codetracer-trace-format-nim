## `ctfs-container.md` §6: an entry is published after the blocks it points
## at. When a block can't be written, as on a full disk, no entry may be
## written either: the file then reads up to the last publication that
## succeeded.
##
## A writer appends events to `events.dat` and the position of each to
## `events.idx`, and publishes after every event. In one publication the write
## of one chosen place fails:
##
## * `data block`: a block of `events.dat`
## * `mapping block`: the block that lists the blocks of `events.dat`
## * `index block`: the block of `events.idx`
## * `data entry`, `index entry`: the root entry of either member
##
## and then it goes on failing (`stays`), every later write fails (`disk
## full`), or it succeeds the next time (`once`). After each publication and
## after the close, the events are read from the file and compared byte by
## byte with the ones written up to the last publication that succeeded.
##
## This is about the order of the writes. What a power cut leaves, when the
## operating system has not written yet what it was handed, is not tested.
##
## No mocks: the production writer makes its writes through
## `StreamFileCalls`, the library's own interface for a caller that has the
## file, and the production reader reads the file.

when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions]

import std/[os, strutils, tempfiles]
import results
import codetracer_ctfs

const
  BlockSize = 1024
  Rounds = 12
  FailAt = 7          ## the publication whose write fails first
  DirectBit = 1'u64 shl 63

type
  Place = enum
    dataBlock = "data block", mappingBlock = "mapping block",
    indexBlock = "index block", dataEntry = "data entry",
    indexEntry = "index entry"
  Then = enum
    stays = "stays", diskFull = "disk full", once = "once"
  Disk = object
    file: File
    badFrom, badTo: int64   ## a write that touches these bytes fails
    then: Then
    failed: int

var failures: seq[string]

proc diskWrite(context: pointer, offset: int64, data: pointer,
               len: int): StreamWrite {.nimcall, gcsafe, raises: [].} =
  let d = cast[ptr Disk](context)
  let hit = offset < d.badTo and offset + int64(len) > d.badFrom
  if (hit and not (d.then == once and d.failed > 0)) or
      (d.then == diskFull and d.failed > 0):
    inc d.failed
    return swFailed
  try:
    d.file.setFilePos(offset)
    result = if d.file.writeBuffer(data, len) == len: swDone else: swFailed
    d.file.flushFile()
  except IOError, OSError: result = swFailed

proc diskClose(context: pointer): bool {.nimcall, gcsafe, raises: [].} =
  cast[ptr Disk](context).file.close()
  true

proc diskIdentity(context: pointer, id: var PageIdentity,
                  size: var int64): bool {.nimcall, gcsafe, raises: [].} =
  let r = fileIdentity(cast[ptr Disk](context).file)
  if r.isErr: return false
  id = r.get()
  size = 0
  true

proc event(round: int): seq[byte] =
  ## Three blocks' worth, no two alike.
  result = newSeq[byte](2900 + round)
  for i in 0 ..< result.len: result[i] = byte((i * 7 + round * 31) and 0xff)

proc le64(data: openArray[byte], at: int): uint64 =
  for i in 0 ..< 8: result = result or uint64(data[at + i]) shl (8 * i)

proc bytesOf(v: uint64): array[8, byte] =
  for i in 0 ..< 8: result[i] = byte(v shr (8 * i) and 0xff)

proc eventsIn(path: string): Result[seq[seq[byte]], string] =
  ## Every event the index names, from the file.
  let image = cast[seq[byte]](readFile(path))
  let data = readInternalFile(image, "events.dat", BlockSize)
  if data.isErr: return err("events.dat: " & data.error)
  let index = readInternalFile(image, "events.idx", BlockSize)
  if index.isErr: return err("events.idx: " & index.error)
  if index.get().len mod 8 != 0: return err("the index ends inside a position")
  var events: seq[seq[byte]]
  var first = 0
  for i in 0 ..< index.get().len div 8:
    let past = int(le64(index.get(), 8 * i))
    if past < first or past > data.get().len:
      return err("event " & $i & " ends at " & $past & ", events.dat has " &
        $data.get().len & " bytes")
    events.add data.get()[first ..< past]
    first = past
  ok(events)

proc check(what, path: string, upTo: int) =
  let got = eventsIn(path)
  if got.isErr:
    failures.add what & ": the file does not read: " & got.error
    return
  if got.get().len != upTo:
    failures.add what & ": " & $got.get().len & " events, not " & $upTo
    return
  for i, e in got.get():
    if e != event(i + 1):
      failures.add what & ": event " & $(i + 1) & " differs"
      return

proc run(path: string, place: Place, then: Then) =
  let what = $place & ", " & $then
  var disk = Disk(file: open(path, fmReadWrite), badFrom: -1, badTo: -1,
                  then: then)
  let made = createCtfsStreaming(StreamFileCalls(context: addr disk,
    write: diskWrite, close: diskClose, identity: diskIdentity), path,
    BlockSize, livePage = lpmFileOnly)
  doAssert made.isOk, made.error
  var c = made.get()
  var data = c.addFile("events.dat").get()
  var index = c.addFile("events.idx").get()
  var past = 0
  for round in 1 .. Rounds:
    let e = event(round)
    c.writeToFile(data, e).get()
    past += e.len
    c.writeToFile(index, bytesOf(uint64(past))).get()
    if round == FailAt:
      # Where the place is, from the writer's own image.
      let dataAt = c.fileEntryOffset(data.entryIndex)
      let indexAt = c.fileEntryOffset(index.entryIndex)
      let map = le64(c.data, dataAt + 8)
      let direct = le64(c.data, indexAt + 8)
      doAssert (map and DirectBit) == 0 and (direct and DirectBit) != 0
      let lastBlock = (past - 1) div BlockSize
      doAssert lastBlock < BlockSize div 8 - 1, "more than one mapping block"
      proc blockAt(n: uint64): (int64, int64) =
        (int64(n) * BlockSize, int64(n + 1) * BlockSize)
      (disk.badFrom, disk.badTo) = case place
        of dataBlock: blockAt(le64(c.data, int(map) * BlockSize + 8 * lastBlock))
        of mappingBlock: blockAt(map)
        of indexBlock: blockAt(direct and not DirectBit)
        of dataEntry: (int64(dataAt), int64(dataAt + FileEntrySize))
        of indexEntry: (int64(indexAt), int64(indexAt + FileEntrySize))
    c.syncEntry(index)
    if round == FailAt: doAssert disk.failed > 0, what & ": no write failed"
    check(what & ", after publication " & $round, path,
      if round < FailAt or (then == once and round > FailAt): round
      else: FailAt - 1)
  let failedBefore = disk.failed
  let closed = c.closeCtfs()
  if then == once:
    doAssert disk.failed == 1
    if closed.isErr: failures.add what & ": the close fails: " & closed.error
    check(what & ", closed", path, Rounds)
  else:
    doAssert disk.failed > failedBefore, what & ": the close wrote nothing"
    if closed.isOk: failures.add what & ": the close reports success"
    elif "failed" notin closed.error:
      failures.add what & ": the close does not name the failure: " &
        closed.error
    check(what & ", closed", path, FailAt - 1)

proc main() =
  let dir = createTempDir("ctfs_failed_write_", "")
  defer: removeDir(dir)
  var cases = 0
  for place in Place:
    for then in Then:
      run(dir / ($ord(place) & "-" & $ord(then) & ".ct"), place, then)
      inc cases
  doAssert cases == 15
  for f in failures: echo "FAIL: ", f
  if failures.len > 0: quit 1
  echo "PASS: test_failed_write_keeps_last_publication, ", cases, " cases"

main()
