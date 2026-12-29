{.push raises: [].}

## Tests for streaming CTFS -- verifies that a concurrent reader can see
## events while the writer is still writing.
##
## Migrated from codetracer-native-recorder/ct_recorder/tests/test_streaming_ctfs.nim

import std/[os, strutils, tempfiles]
when defined(posix): import std/posix
import results
import codetracer_ctfs
import codetracer_ctfs/block_mapping

proc test_streaming_basic() {.raises: [].} =
  ## Create a streaming CTFS, write data, verify it appears on disk.
  let tmpDir = getTempDir()
  let path = tmpDir / "test_streaming.ctfs"

  # Clean up any previous run
  try:
    removeFile(path)
  except OSError:
    discard

  # 1. Create streaming CTFS
  let ctfsRes = createCtfsStreaming(path)
  doAssert ctfsRes.isOk, "createCtfsStreaming failed: " & ctfsRes.error
  var c = ctfsRes.get()
  doAssert c.isStreaming, "should be in streaming mode"

  # 2. Add a file and write some data
  let fileRes = c.addFile("events.log")
  doAssert fileRes.isOk, "addFile failed"
  var f = fileRes.get()

  var testData: array[128, byte]
  for i in 0 ..< testData.len:
    testData[i] = byte(i mod 256)

  let wRes = c.writeToFile(f, testData)
  doAssert wRes.isOk, "writeToFile failed"

  # 3. Sync the entry so the file size is visible on disk
  c.syncEntry(f)

  # 4. Read the file back as a concurrent reader would
  let dataRes = readCtfsFromFile(path)
  doAssert dataRes.isOk, "readCtfsFromFile failed: " & dataRes.error
  let diskData = dataRes.get()

  # Verify CTFS magic
  doAssert hasCtfsMagic(diskData), "CTFS magic not found on disk"

  # Root block + the member's one data block: a member that fits one block
  # owns no mapping block (`ctfs-container.md` §2).
  doAssert diskData.len >= int(DefaultBlockSize) * 2,
    "disk file too small: " & $diskData.len

  # 5. Write more data
  var moreData: array[256, byte]
  for i in 0 ..< moreData.len:
    moreData[i] = byte(255 - (i mod 256))

  let wRes2 = c.writeToFile(f, moreData)
  doAssert wRes2.isOk, "second writeToFile failed"
  c.syncEntry(f)

  # 6. Re-read and verify new data is visible
  let dataRes2 = readCtfsFromFile(path)
  doAssert dataRes2.isOk, "second readCtfsFromFile failed"
  let diskData2 = dataRes2.get()
  doAssert diskData2.len >= diskData.len,
    "disk file should not have shrunk"

  # 7. Close the container
  c.closeCtfs()

  # 8. Final read -- should have valid CTFS with all data
  let dataRes3 = readCtfsFromFile(path)
  doAssert dataRes3.isOk, "final readCtfsFromFile failed"
  let diskData3 = dataRes3.get()
  doAssert hasCtfsMagic(diskData3), "CTFS magic not found after close"

  # Clean up
  try:
    removeFile(path)
  except OSError:
    discard

  echo "PASS: test_streaming_basic"

proc test_streaming_multiple_files() {.raises: [].} =
  ## Verify that multiple internal files can be written in streaming mode
  ## and all are visible to concurrent readers.
  let tmpDir = getTempDir()
  let path = tmpDir / "test_streaming_multi.ctfs"

  try:
    removeFile(path)
  except OSError:
    discard

  let ctfsRes = createCtfsStreaming(path)
  doAssert ctfsRes.isOk, "createCtfsStreaming failed"
  var c = ctfsRes.get()

  # Add two files
  let f1Res = c.addFile("meta.json")
  doAssert f1Res.isOk, "addFile meta.json failed"
  var f1 = f1Res.get()

  let f2Res = c.addFile("events.log")
  doAssert f2Res.isOk, "addFile events.log failed"
  var f2 = f2Res.get()

  # Write to both files
  let metaJson = cast[seq[byte]]("{\"program\":\"test\"}")
  let mRes = c.writeToFile(f1, metaJson)
  doAssert mRes.isOk, "write meta.json failed"

  var eventData: array[512, byte]
  for i in 0 ..< eventData.len:
    eventData[i] = byte(i mod 256)

  let eRes = c.writeToFile(f2, eventData)
  doAssert eRes.isOk, "write events.log failed"

  # Sync all entries at once
  c.syncAllEntries()

  # Read back and verify CTFS magic (basic sanity)
  let dataRes = readCtfsFromFile(path)
  doAssert dataRes.isOk, "readCtfsFromFile failed"
  doAssert hasCtfsMagic(dataRes.get()), "CTFS magic not found"

  c.closeCtfs()

  try:
    removeFile(path)
  except OSError:
    discard

  echo "PASS: test_streaming_multiple_files"

proc test_streaming_large_data() {.raises: [].} =
  ## Write enough data to trigger multi-block allocation and verify
  ## streaming flushes all blocks correctly.
  let tmpDir = getTempDir()
  let path = tmpDir / "test_streaming_large.ctfs"

  try:
    removeFile(path)
  except OSError:
    discard

  let ctfsRes = createCtfsStreaming(path)
  doAssert ctfsRes.isOk, "createCtfsStreaming failed"
  var c = ctfsRes.get()

  let fileRes = c.addFile("big.dat")
  doAssert fileRes.isOk, "addFile failed"
  var f = fileRes.get()

  # Write 64KB of data (16 blocks at 4096 bytes each)
  var bigData = newSeq[byte](65536)
  for i in 0 ..< bigData.len:
    bigData[i] = byte(i mod 256)

  let wRes = c.writeToFile(f, bigData)
  doAssert wRes.isOk, "writeToFile failed for large data"

  c.syncEntry(f)

  # Verify disk file is large enough
  let dataRes = readCtfsFromFile(path)
  doAssert dataRes.isOk, "readCtfsFromFile failed"
  let diskData = dataRes.get()

  # Should be at least: 1 root block + 1 mapping block + 16 data blocks = 18 blocks
  let minSize = 18 * int(DefaultBlockSize)
  doAssert diskData.len >= minSize,
    "disk file too small: " & $diskData.len & " < " & $minSize

  c.closeCtfs()

  # Verify final file matches in-memory data that was built
  let finalRes = readCtfsFromFile(path)
  doAssert finalRes.isOk, "final readCtfsFromFile failed"
  doAssert hasCtfsMagic(finalRes.get()), "CTFS magic not found after close"

  try:
    removeFile(path)
  except OSError:
    discard

  echo "PASS: test_streaming_large_data"

proc test_non_streaming_unchanged() {.raises: [].} =
  ## Verify that the non-streaming (in-memory) mode still works correctly.
  var c = createCtfs()
  doAssert not c.isStreaming, "default should not be streaming"

  let fileRes = c.addFile("test.dat")
  doAssert fileRes.isOk, "addFile failed"
  var f = fileRes.get()

  var data: array[100, byte]
  for i in 0 ..< data.len:
    data[i] = byte(i)

  let wRes = c.writeToFile(f, data)
  doAssert wRes.isOk, "writeToFile failed"

  let bytes = c.toBytes()
  doAssert hasCtfsMagic(bytes), "CTFS magic not found"

  # syncEntry should be a no-op in non-streaming mode
  c.syncEntry(f)
  c.syncAllEntries()

  c.closeCtfs()

  echo "PASS: test_non_streaming_unchanged"

proc test_streaming_crosses_level_2_boundary() {.raises: [].} =
  ## Regression test for M-CTFS-LargeFile.
  ##
  ## When a streaming write spills past the first-level mapping capacity
  ## (usable = entries_per_block - 1 = 511 for the default 4096-byte block
  ## size), the writer must allocate a level-2 chain block AND a level-1
  ## child block, then flush the data block pointer it just wrote into the
  ## child block.  Before the M-CTFS-LargeFile fix, only the root block and
  ## the level-2 chain block were flushed, so the level-1 child block on
  ## disk contained the zeros written by `flushBlock` immediately after
  ## `allocBlock`.  Concurrent readers (and any post-mortem reader of a
  ## crashed/unclosed recording) saw the data block pointer as 0 and
  ## reported "unallocated block at index 511".
  ##
  ## This test reproduces the exact scenario: write >511 blocks of data,
  ## DO NOT call `closeCtfs` (which would do a final full-buffer flush and
  ## paper over the bug), then re-open the file from disk and verify
  ## byte-for-byte round-trip for the entire file content.
  let tmpDir = getTempDir()
  let path = tmpDir / "test_streaming_level2_boundary.ctfs"

  try:
    removeFile(path)
  except OSError:
    discard

  let ctfsRes = createCtfsStreaming(path)
  doAssert ctfsRes.isOk, "createCtfsStreaming failed"
  var c = ctfsRes.get()

  let fileRes = c.addFile("big.dat")
  doAssert fileRes.isOk, "addFile failed"
  var f = fileRes.get()

  # Write 600 blocks worth of data (~2.4 MB at 4096-byte blocks).
  # 600 > usable=511, so we cross the level-1/level-2 boundary at block 511.
  const blockCount = 600
  let bs = int(DefaultBlockSize)
  var bigData = newSeq[byte](blockCount * bs)
  # Use a non-trivial pattern so a single zeroed block in the middle would
  # be detected by byte-for-byte comparison.
  for i in 0 ..< bigData.len:
    bigData[i] = byte((i * 31 + 17) mod 251)

  let wRes = c.writeToFile(f, bigData)
  doAssert wRes.isOk, "writeToFile failed for big.dat: " & wRes.error

  # Sync entries (updates the size field in block 0) — but DO NOT close.
  # This mimics a live recording that was sampled mid-flight (or crashed
  # before closeCtfs() could run).
  c.syncAllEntries()

  # Read the container from disk as a concurrent reader would.
  let dataRes = readCtfsFromFile(path)
  doAssert dataRes.isOk, "readCtfsFromFile failed: " & dataRes.error
  let diskData = dataRes.get()
  doAssert hasCtfsMagic(diskData), "CTFS magic not found on disk"

  let readBack = readInternalFile(diskData, "big.dat")
  doAssert readBack.isOk,
    "readInternalFile failed: " & readBack.error
  let bytes = readBack.get()
  doAssert bytes.len == bigData.len,
    "size mismatch: got " & $bytes.len & " want " & $bigData.len
  for i in 0 ..< bigData.len:
    doAssert bytes[i] == bigData[i],
      "byte mismatch at offset " & $i &
        " (block " & $(i div bs) & "): got 0x" & toHex(int(bytes[i]), 2) &
        " want 0x" & toHex(int(bigData[i]), 2)

  c.closeCtfs()

  # Sanity check: re-read after close, must still match.
  let finalRes = readCtfsFromFile(path)
  doAssert finalRes.isOk
  let finalBytes = readInternalFile(finalRes.get(), "big.dat")
  doAssert finalBytes.isOk
  doAssert finalBytes.get().len == bigData.len

  try:
    removeFile(path)
  except OSError:
    discard

  echo "PASS: test_streaming_crosses_level_2_boundary"

proc test_streaming_incremental_visibility() {.raises: [].} =
  ## Simulate incremental writes and verify that after each syncEntry,
  ## the file size field on disk reflects the latest data.
  let tmpDir = getTempDir()
  let path = tmpDir / "test_streaming_incr.ctfs"

  try:
    removeFile(path)
  except OSError:
    discard

  let ctfsRes = createCtfsStreaming(path)
  doAssert ctfsRes.isOk, "createCtfsStreaming failed"
  var c = ctfsRes.get()

  let fileRes = c.addFile("stream.dat")
  doAssert fileRes.isOk, "addFile failed"
  var f = fileRes.get()

  # Write 100 bytes, sync, check file entry size field
  var chunk1: array[100, byte]
  for i in 0 ..< chunk1.len:
    chunk1[i] = byte(i)
  let w1 = c.writeToFile(f, chunk1)
  doAssert w1.isOk, "first write failed"
  c.syncEntry(f)

  # Read back the file entry size from disk
  block:
    let dRes = readCtfsFromFile(path)
    doAssert dRes.isOk, "read failed after first sync"
    let d = dRes.get()
    # File entry 0 is at offset HeaderSize + ExtHeaderSize = 16
    # size field is the first 8 bytes of the entry
    let entryOff = 16  # HeaderSize(8) + ExtHeaderSize(8)
    doAssert d.len > entryOff + 8, "disk too small for entry"
    var sizeBytes: array[8, byte]
    for i in 0 ..< 8:
      sizeBytes[i] = d[entryOff + i]
    # Read little-endian uint64
    var fileSize: uint64 = 0
    for i in 0 ..< 8:
      fileSize = fileSize or (uint64(sizeBytes[i]) shl (i * 8))
    doAssert fileSize == 100,
      "file size after first sync should be 100, got " & $fileSize

  # Write 200 more bytes, sync, check updated size
  var chunk2: array[200, byte]
  for i in 0 ..< chunk2.len:
    chunk2[i] = byte(255 - i mod 256)
  let w2 = c.writeToFile(f, chunk2)
  doAssert w2.isOk, "second write failed"
  c.syncEntry(f)

  block:
    let dRes = readCtfsFromFile(path)
    doAssert dRes.isOk, "read failed after second sync"
    let d = dRes.get()
    let entryOff = 16
    var fileSize: uint64 = 0
    for i in 0 ..< 8:
      fileSize = fileSize or (uint64(d[entryOff + i]) shl (i * 8))
    doAssert fileSize == 300,
      "file size after second sync should be 300, got " & $fileSize

  c.closeCtfs()

  try:
    removeFile(path)
  except OSError:
    discard

  echo "PASS: test_streaming_incremental_visibility"

proc fillSteps(c: var Ctfs, path: string): seq[seq[byte]] {.raises: [].} =
  ## The same writes for every container; the file's bytes after creation,
  ## after each sync and after the close.
  proc snapshot(images: var seq[seq[byte]]) {.raises: [].} =
    let image = readCtfsFromFile(path)
    doAssert image.isOk, "cannot read " & path & ": " & image.error
    images.add image.get()
  result.snapshot()
  var members: seq[CtfsInternalFile]
  for name in ["events.log", "meta.dat"]:
    let added = c.addFile(name)
    doAssert added.isOk, "addFile failed"
    members.add added.get()
  for round in 1 .. 3:
    for i in 0 ..< members.len:
      # The first member outgrows one block, so it gets a mapping block.
      var data = newSeq[byte](if i == 0: 5000 * round else: 40)
      for k in 0 ..< data.len: data[k] = byte((k * (round + i + 1)) and 0xff)
      let wrote = c.writeToFile(members[i], data)
      doAssert wrote.isOk, "writeToFile failed"
      c.syncEntry(members[i])
      result.snapshot()
  let closed = c.closeCtfs()
  doAssert closed.isOk, "closeCtfs failed: " & closed.error
  result.snapshot()

proc test_streaming_on_an_open_file() {.raises: [CatchableError].} =
  ## A container on a file the caller opened is byte for byte the one created
  ## by path, at every step, its members read back, and no file is created at
  ## the name it is given.
  let dir = createTempDir("ctfs_open_file_", "")
  defer: removeDir(dir)
  for mode in [lpmHosted, lpmInGuest, lpmFileOnly]:
    for blockSize in [1024'u32, DefaultBlockSize]:
      let byName = dir / ("named-" & $mode & "-" & $blockSize & ".ct")
      let opened = dir / ("opened-" & $mode & "-" & $blockSize & ".ct")
      let label = dir / "never-created.ct"

      let named = createCtfsStreaming(byName, blockSize, livePage = mode)
      doAssert named.isOk, "by name: " & named.error
      var a = named.get()
      let expected = a.fillSteps(byName)

      let onFile = createCtfsStreaming(open(opened, fmReadWrite), label,
                                       blockSize, livePage = mode)
      doAssert onFile.isOk, "on an open file: " & onFile.error
      var b = onFile.get()
      doAssert b.isStreaming and b.streamPath == label
      let actual = b.fillSteps(opened)

      doAssert expected.len == actual.len
      for i in 0 ..< expected.len:
        doAssert expected[i] == actual[i],
          $mode & ", " & $blockSize & "-byte blocks: step " & $i & " differs"
      for (member, size) in [("events.log", 30000), ("meta.dat", 120)]:
        let back = readInternalFile(actual[^1], member, blockSize)
        doAssert back.isOk and back.get().len == size, member & " read back"
      doAssert not fileExists(label), "a file was created at the name"
  echo "PASS: test_streaming_on_an_open_file"

proc test_streaming_open_file_refusals() {.raises: [CatchableError].} =
  ## A missing file, a file that already holds something, and a block size
  ## the format doesn't have are refused, and nothing is written.
  let dir = createTempDir("ctfs_open_file_", "")
  defer: removeDir(dir)
  let path = dir / "held.bin"
  writeFile(path, "held")
  let held = createCtfsStreaming(open(path, fmReadWriteExisting), path)
  doAssert held.isErr and "not empty" in held.error
  doAssert readFile(path) == "held"
  doAssert createCtfsStreaming(File(nil), "nothing").isErr
  let empty = dir / "empty.bin"
  doAssert createCtfsStreaming(open(empty, fmReadWrite), empty,
                               blockSize = 1000).isErr
  doAssert getFileSize(empty) == 0
  echo "PASS: test_streaming_open_file_refusals"

type CallerFile = object
  ## A file whose writes and close the test supplies.
  file: File
  writes, closes: int
  refuseFrom: int          ## the write with this number and later ones are refused; 0: none
  failFrom, failTo: int    ## these fail, as on a full disk
  identities: int          ## how often the identity was asked for
  noIdentity: bool
  pages: seq[bool]         ## the shared objects asked for; true: a new one
  noPageFrom: int          ## none from this one on; 0: all are given

proc callerWrite(context: pointer, offset: int64, data: pointer,
                 len: int): StreamWrite {.nimcall, gcsafe, raises: [].} =
  let f = cast[ptr CallerFile](context)
  inc f.writes
  if f.refuseFrom > 0 and f.writes >= f.refuseFrom: return swRefused
  if f.writes in f.failFrom .. f.failTo: return swFailed
  try:
    f.file.setFilePos(offset)
    result = if f.file.writeBuffer(data, len) == len: swDone else: swFailed
    f.file.flushFile()
  except IOError, OSError: result = swFailed

proc callerClose(context: pointer): bool {.nimcall, gcsafe, raises: [].} =
  let f = cast[ptr CallerFile](context)
  inc f.closes
  f.file.close()
  true

proc callerIdentity(context: pointer, id: var PageIdentity,
                    size: var int64): bool {.nimcall, gcsafe, raises: [].} =
  let f = cast[ptr CallerFile](context)
  inc f.identities
  let known = fileIdentity(f.file)
  if f.noIdentity or known.isErr: return false
  id = known.get()
  try: size = f.file.getFileSize()
  except IOError, OSError: return false
  true

when defined(posix):
  proc callerShare(context: pointer, name: cstring, create: bool,
                   base: var pointer, size: var int): SharedPage {.nimcall,
                   gcsafe, raises: [].} =
    let f = cast[ptr CallerFile](context)
    {.cast(gcsafe).}: f.pages.add create
    if f.noPageFrom > 0 and f.pages.len >= f.noPageFrom: return spNone
    let fd = shm_open(name, (if create: O_CREAT or O_EXCL else: 0) or O_RDWR, Mode(0o600))
    if fd < 0: return (if create and errno == EEXIST: spExists else: spNone)
    defer: discard close(fd)
    if create:
      if ftruncate(fd, Off(size)) != 0: return spNone
    else:
      var st: Stat
      if fstat(fd, st) != 0: return spNone
      size = int(st.st_size)
    base = mmap(nil, size, PROT_READ or PROT_WRITE, MAP_SHARED, fd, 0)
    if base == MAP_FAILED: spNone else: spMapped

proc calls(f: var CallerFile, share = true): StreamFileCalls =
  result = StreamFileCalls(context: addr f, write: callerWrite,
                           close: callerClose, identity: callerIdentity)
  when defined(posix):
    if share: result.share = callerShare

proc test_streaming_caller_supplies_the_calls() {.raises: [CatchableError].} =
  ## With the caller's write and close the file is byte for byte the one the
  ## library writes itself, at every step, and the library keeps no handle.
  let dir = createTempDir("ctfs_calls_", "")
  defer: removeDir(dir)
  for mode in [lpmHosted, lpmInGuest, lpmFileOnly]:
    for blockSize in [1024'u32, DefaultBlockSize]:
      let own = dir / ("own-" & $mode & "-" & $blockSize & ".ct")
      let supplied = dir / ("supplied-" & $mode & "-" & $blockSize & ".ct")
      let first = createCtfsStreaming(own, blockSize, livePage = mode)
      doAssert first.isOk, "by name: " & first.error
      var a = first.get()
      doAssert a.streamFile != nil
      let expected = a.fillSteps(own)

      var caller = CallerFile(file: open(supplied, fmReadWrite))
      let second = createCtfsStreaming(caller.calls, supplied, blockSize,
        livePage = mode)
      doAssert second.isOk, "with calls: " & second.error
      var b = second.get()
      doAssert b.streamFile == nil, "the library has a handle of the file"
      doAssert caller.identities == 1
      doAssert (b.page != nil) == (mode != lpmFileOnly)
      when defined(posix):
        doAssert caller.pages == (if mode == lpmFileOnly: @[] else: @[true])
      let actual = b.fillSteps(supplied)
      doAssert expected == actual,
        $mode & ", " & $blockSize & "-byte blocks: the files differ"
      doAssert caller.writes > 10 and caller.closes == 1
      doAssert b.closeCtfs().isOk and caller.closes == 1, "closed twice"
  echo "PASS: test_streaming_caller_supplies_the_calls"

proc test_streaming_caller_write_fails_for_a_while() {.raises: [CatchableError].} =
  ## A failed write is asked for again, by the next publication or the close:
  ## the finished file is the one without the failure. One that keeps failing
  ## is reported.
  let dir = createTempDir("ctfs_calls_", "")
  defer: removeDir(dir)
  proc record(path: string, failFrom, failTo: int): Result[void, string]
      {.raises: [CatchableError].} =
    var caller = CallerFile(file: open(path, fmReadWrite), failFrom: failFrom,
                            failTo: failTo)
    var c = createCtfsStreaming(caller.calls, path, 1024).get()
    var member = c.addFile("events.log").get()
    for round in 1 .. 6:
      c.writeToFile(member, newSeq[byte](3000)).get()
      c.syncEntry(member)
    result = c.closeCtfs()
    doAssert caller.closes == 1
  let whole = record(dir / "whole.ct", 0, -1)
  doAssert whole.isOk
  for first in 2 .. 8:
    let path = dir / ($first & ".ct")
    let closed = record(path, first, first + 2)
    doAssert closed.isOk, "from write " & $first & ": " & closed.error
    doAssert readFile(path) == readFile(dir / "whole.ct")
  let never = record(dir / "never.ct", 4, int.high)
  doAssert never.isErr and "failed" in never.error
  echo "PASS: test_streaming_caller_write_fails_for_a_while"

proc test_streaming_caller_refuses_a_write() {.raises: [CatchableError].} =
  ## After a refused write the library asks for no other, whatever is called
  ## on the container; the file keeps what it had, and the close reports it.
  let dir = createTempDir("ctfs_calls_", "")
  defer: removeDir(dir)
  for mode in [lpmHosted, lpmInGuest, lpmFileOnly]:
    for refuseFrom in 1 .. 6:
      let path = dir / ($mode & "-" & $refuseFrom & ".ct")
      var caller = CallerFile(file: open(path, fmReadWrite),
                              refuseFrom: refuseFrom)
      let made = createCtfsStreaming(caller.calls, path, 1024, livePage = mode)
      if refuseFrom == 1:
        doAssert made.isErr and caller.writes == 1 and caller.closes == 1
        doAssert getFileSize(path) == 0
        continue
      doAssert made.isOk, made.error
      var c = made.get()
      var kept = ""
      let added = c.addFile("events.log")
      doAssert added.isOk
      var member = added.get()
      for round in 1 .. 6:
        discard c.writeToFile(member, newSeq[byte](3000))
        c.syncEntry(member)
        c.syncAllEntries()
        if caller.writes >= refuseFrom and kept.len == 0: kept = readFile(path)
      doAssert caller.writes == refuseFrom, $mode & ": " & $caller.writes &
        " writes asked for, the one refused was number " & $refuseFrom
      let closed = c.closeCtfs()
      doAssert closed.isErr and "refused" in closed.error, "close said nothing"
      doAssert caller.writes == refuseFrom and caller.closes == 1
      doAssert readFile(path) == kept, "the file changed after the refusal"
  # A refused write that leaves nothing pending is reported all the same, and
  # nothing is announced as published afterwards.
  let path = dir / "announced.ct"
  var caller = CallerFile(file: open(path, fmReadWrite))
  var c = createCtfsStreaming(caller.calls, path, 1024).get()
  var announced = 0
  c.sealObserver = SealObserver(
    beforeSeal: proc (ordinal: uint64, items: seq[SealItem]) = inc announced)
  var member = c.addFile("events.log").get()
  c.syncEntry(member)
  doAssert announced > 0
  caller.refuseFrom = caller.writes + 1
  doAssert not c.handBytesToOs(0, c.data[0 ..< 8])
  let before = announced
  discard c.writeToFile(member, newSeq[byte](100))
  c.syncEntry(member)
  doAssert announced == before, "a member was announced after the refusal"
  let closed = c.closeCtfs()
  doAssert closed.isErr and closed.error.endsWith("was refused"), "close: " &
    (if closed.isErr: closed.error else: "ok")
  echo "PASS: test_streaming_caller_refuses_a_write"

proc test_streaming_caller_refuses_during_the_close() {.raises: [CatchableError].} =
  ## The first refusal comes with one of the close's own writes: the close
  ## still says which write it was and that it was refused.
  let dir = createTempDir("ctfs_calls_", "")
  defer: removeDir(dir)
  for mode in [lpmHosted, lpmInGuest, lpmFileOnly]:
    var refusals = 0
    for nth in 1 .. 100:
      let path = dir / ($mode & "-" & $nth & ".ct")
      var caller = CallerFile(file: open(path, fmReadWrite))
      var c = createCtfsStreaming(caller.calls, path, 1024, livePage = mode).get()
      var member = c.addFile("events.log").get()
      c.writeToFile(member, newSeq[byte](3000)).get()
      doAssert c.ioFailure == ""
      let before = caller.writes
      caller.refuseFrom = before + nth
      let closed = c.closeCtfs()
      doAssert caller.closes == 1
      if caller.writes < caller.refuseFrom:
        doAssert closed.isOk, "no write was refused: " & closed.error
        break
      inc refusals
      doAssert caller.writes == caller.refuseFrom, "asked again after the refusal"
      doAssert closed.isErr, "close said nothing about write " & $nth
      doAssert "the write at offset " in closed.error and
        closed.error.endsWith(" was refused"), $mode & ", write " & $nth &
        " of the close: " & closed.error
    doAssert refusals in 2 .. 99, $refusals & " writes in the close"
  echo "PASS: test_streaming_caller_refuses_during_the_close"

proc test_streaming_calls_that_reach_no_file() {.raises: [CatchableError].} =
  ## Calls that can't tell the file's identity, or are not all there, make the
  ## creation fail. Nothing is created or emptied at the name.
  let dir = createTempDir("ctfs_calls_", "")
  defer: removeDir(dir)
  for name in [dir / "none.ct", dir / "held.ct"]:
    if name.endsWith("held.ct"): writeFile(name, "held")
    for fault in 1 .. 5:
      let other = dir / ($fault & ".tmp")
      var caller = CallerFile(file: open(other, fmReadWrite))
      if fault == 1: caller.noIdentity = true
      if fault == 5: caller.file.write "x"
      if fault == 5: caller.file.flushFile()
      var given = caller.calls
      if fault == 2: given.write = nil
      if fault == 3: given.identity = nil
      let made =
        if fault == 4: createCtfsStreaming(given, name, blockSize = 1000)
        else: createCtfsStreaming(given, name)
      doAssert made.isErr, "fault " & $fault & " was not noticed"
      doAssert caller.closes == 1 and caller.writes == 0
      doAssert getFileSize(other) == (if fault == 5: 1 else: 0)
    if name.endsWith("held.ct"): doAssert readFile(name) == "held"
    else: doAssert not fileExists(name), "a file was made at the name"
  doAssert createCtfsStreaming(StreamFileCalls(), dir / "none.ct").isErr
  doAssert not fileExists(dir / "none.ct")
  echo "PASS: test_streaming_calls_that_reach_no_file"

when defined(posix):
  proc test_streaming_caller_gives_no_page() {.raises: [CatchableError].} =
    ## Without the shared object the container has no page and is otherwise the
    ## same. That holds for a new object, for the one an earlier writer left
    ## behind, and for the new one after that.
    let dir = createTempDir("ctfs_calls_", "")
    defer: removeDir(dir)
    let own = dir / "own.ct"
    var a = createCtfsStreaming(own, 1024, livePage = lpmFileOnly).get()
    let expected = a.fillSteps(own)
    for (left, noPageFrom, asked) in [(false, 1, @[true]), (true, 1, @[true]),
        (true, 2, @[true, false]), (true, 3, @[true, false, true]),
        (true, 0, @[true, false, true])]:
      let path = dir / ($left & $noPageFrom & ".ct")
      var caller = CallerFile(file: open(path, fmReadWrite), noPageFrom: noPageFrom)
      let name = pageName(fileIdentity(caller.file).get())
      if left:
        # A page whose writer is gone: an object with no writer in it.
        let fd = shm_open(cstring("/" & name), O_CREAT or O_EXCL or O_RDWR, Mode(0o600))
        doAssert fd >= 0 and ftruncate(fd, Off(DefaultPageCapacity)) == 0 and close(fd) == 0
      let made = createCtfsStreaming(caller.calls, path, 1024, livePage = lpmInGuest)
      doAssert made.isOk, made.error
      var c = made.get()
      doAssert caller.pages == asked, $caller.pages & " asked for, not " & $asked
      doAssert (c.page != nil) == (noPageFrom == 0)
      if noPageFrom > 0: doAssert expected == c.fillSteps(path), "the files differ"
      else: doAssert c.closeCtfs().isOk
      discard shm_unlink(cstring("/" & name))
    echo "PASS: test_streaming_caller_gives_no_page"

# Run all tests
test_streaming_basic()
test_streaming_multiple_files()
test_streaming_large_data()
test_non_streaming_unchanged()
test_streaming_incremental_visibility()
test_streaming_crosses_level_2_boundary()
test_streaming_on_an_open_file()
test_streaming_open_file_refusals()
test_streaming_caller_supplies_the_calls()
test_streaming_caller_write_fails_for_a_while()
test_streaming_caller_refuses_a_write()

test_streaming_caller_refuses_during_the_close()
test_streaming_calls_that_reach_no_file()
when defined(posix): test_streaming_caller_gives_no_page()
