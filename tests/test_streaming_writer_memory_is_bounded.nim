## A streaming container's writer holds a bounded amount of memory, however
## much it writes.
##
## A streaming container (`createCtfsStreaming`) hands every block it writes
## to the file, so the file is where the container lives. The writer used to
## keep a second copy of all of it in memory as well: `allocBlock` grew the
## in-memory image by one block for every block allocated, so a recorder's
## resident set grew with its trace for as long as it ran (a 2.87 GB
## recording peaked at 7.98 GB), and every growth past the image's capacity
## moved the whole image.
##
## The property, measured with the Nim allocator's own count of the memory it
## has handed out (`getOccupiedMem`), with no mock: N events appended to three
## members of a real streaming container, sealed every `SealEvery` events as a
## trace writer seals its chunks, must leave the writer's memory under one
## constant for N and for 4N. 4N writes many times that constant, so a writer
## that keeps what it wrote cannot pass. A writer that publishes only at the
## end must stay under it too.
##
## A bounded writer reads back from the file what it no longer holds, so the
## test also reads every member of the closed container back with the
## canonical reader and compares every byte: an evicted block that came back
## wrong, or one that never reached the file, fails here. The second case
## uses 1 KiB blocks so that one member crosses into a level-3 mapping
## (127 + 127^2 data blocks are the first two levels), whose chain pointer
## must reach the file like every other mapping word.

import std/os
import results
import ../src/codetracer_ctfs/types
import ../src/codetracer_ctfs/container
import ../src/codetracer_ctfs/streaming

const
  EventSize = 64
  SealEvery = 512
    ## Events between two publications: a sealed chunk's worth.
  Members = ["steps.dat", "values.dat", "calls.dat"]
  Bound = 8 * 1024 * 1024
    ## The writer's memory may not grow past this, however much it writes.

proc eventBytes(member, i: int): array[EventSize, byte] =
  ## Event `i` of member `member`: its index and member number, then a
  ## pattern, so that a block that comes back from the wrong place differs.
  var x = uint64(i) * 0x9E37_79B9_7F4A_7C15'u64 + uint64(member) * 0x1234_5678'u64
  for k in 0 ..< EventSize:
    x = x xor (x shl 13)
    x = x xor (x shr 7)
    x = x xor (x shl 17)
    result[k] = byte(x and 0xff)
  for k in 0 ..< 4:
    result[k] = byte((uint32(i) shr (8 * k)) and 0xff)
  result[4] = byte(member)

proc u32le(data: openArray[byte], off: int): uint32 =
  for i in 0 ..< 4:
    result = result or (uint32(data[off + i]) shl (i * 8))

proc expectedMember(member, n: int): seq[byte] =
  result = newSeqOfCap[byte](n * EventSize)
  for i in 0 ..< n:
    let e = eventBytes(member, i)
    for b in e: result.add b

proc writeAndMeasure(path: string, n: int, blockSize: uint32,
                     members: int, sealEvery = SealEvery):
                     tuple[growth: int, written: int] =
  ## Append `n` events to each of `members` members of a new streaming
  ## container at `path`, sealing every `sealEvery` events (0: only at the
  ## end), and return how far the writer's memory grew while it did, and how
  ## many payload bytes it wrote.
  removeFile(path)
  var c = createCtfsStreaming(path, blockSize = blockSize).get()
  var files: seq[CtfsInternalFile]
  for m in 0 ..< members:
    files.add c.addFile(Members[m]).get()
  c.publish()
  let before = getOccupiedMem()
  var peak = 0
  for i in 0 ..< n:
    for m in 0 ..< members:
      let e = eventBytes(m, i)
      let r = c.writeToFile(files[m], e)
      doAssert r.isOk, "append " & $i & " to " & Members[m] & ": " & r.error
    if sealEvery > 0 and (i + 1) mod sealEvery == 0:
      c.publish()
    if (i + 1) mod SealEvery == 0:
      peak = max(peak, getOccupiedMem() - before)
  c.publish()
  peak = max(peak, getOccupiedMem() - before)
  let closed = c.closeCtfs()
  doAssert closed.isOk, closed.error
  (peak, n * members * EventSize)

proc checkReadBack(path: string, n: int, members: int) =
  let data = cast[seq[byte]](readFile(path))
  for m in 0 ..< members:
    let got = readInternalFile(data, Members[m], u32le(data, 8), u32le(data, 12))
    doAssert got.isOk, Members[m] & ": " & got.error
    let want = expectedMember(m, n)
    doAssert got.get().len == want.len,
      Members[m] & ": read back " & $got.get().len & " bytes, wrote " & $want.len
    if got.get() != want:
      var first = 0
      while got.get()[first] == want[first]: inc first
      doAssert false, Members[m] & ": byte " & $first & " (block " &
        $(first div 4096) & " at 4 KiB) differs from what was written"

proc test_streaming_writer_memory_does_not_grow_with_the_container() =
  let path = getTempDir() / "test_streaming_writer_memory_is_bounded.ct"
  let n = 32 * 1024
  let small = writeAndMeasure(path, n, DefaultBlockSize, Members.len)
  checkReadBack(path, n, Members.len)
  let large = writeAndMeasure(path, 4 * n, DefaultBlockSize, Members.len)
  checkReadBack(path, 4 * n, Members.len)
  removeFile(path)
  echo "  N=", n, ": wrote ", small.written, " bytes, writer memory grew by ",
    small.growth
  echo "  4N=", 4 * n, ": wrote ", large.written,
    " bytes, writer memory grew by ", large.growth
  doAssert large.written > 2 * Bound,
    "the test writes too little to tell a bounded writer from one that keeps " &
    "what it wrote"
  doAssert small.growth < Bound,
    "writing " & $small.written & " bytes grew the writer's memory by " &
    $small.growth & " bytes, past the " & $Bound & "-byte bound"
  doAssert large.growth < Bound,
    "writing " & $large.written & " bytes grew the writer's memory by " &
    $large.growth & " bytes, past the " & $Bound & "-byte bound: the " &
    "streaming writer keeps what it already handed to the file"
  echo "PASS: test_streaming_writer_memory_does_not_grow_with_the_container"

proc test_unpublished_writes_stay_bounded() =
  ## A writer that does not publish while it writes — a recorder copying a
  ## large sidecar into one member at finalize — holds every block it wrote
  ## since its last publication. They too must not accumulate: past a bound
  ## they go to the file ahead of the seal that publishes them.
  let path = getTempDir() / "test_streaming_writer_unpublished.ct"
  let n = 12 * 32 * 1024
  let r = writeAndMeasure(path, n, DefaultBlockSize, 1, sealEvery = 0)
  checkReadBack(path, n, 1)
  removeFile(path)
  echo "  unpublished: wrote ", r.written, " bytes, writer memory grew by ",
    r.growth
  doAssert r.written > 2 * Bound,
    "the test writes too little to tell a bounded writer from one that keeps " &
    "what it wrote"
  doAssert r.growth < Bound,
    "writing " & $r.written & " bytes without a publication grew the " &
    "writer's memory by " & $r.growth & " bytes, past the " & $Bound &
    "-byte bound"
  echo "PASS: test_unpublished_writes_stay_bounded"

proc test_level_three_mapping_reaches_the_file() =
  ## One member past 127 + 127^2 blocks of 1 KiB: its mapping chain reaches a
  ## third level, and the member must read back whole from the closed file.
  let path = getTempDir() / "test_streaming_writer_level3.ct"
  let n = ((127 + 127 * 127 + 300) * 1024) div EventSize
  let r = writeAndMeasure(path, n, 1024'u32, 1)
  checkReadBack(path, n, 1)
  removeFile(path)
  echo "  level 3: wrote ", r.written, " bytes, writer memory grew by ", r.growth
  doAssert r.growth < Bound,
    "writing " & $r.written & " bytes in 1 KiB blocks grew the writer's " &
    "memory by " & $r.growth & " bytes, past the " & $Bound & "-byte bound"
  echo "PASS: test_level_three_mapping_reaches_the_file"

test_streaming_writer_memory_does_not_grow_with_the_container()
test_unpublished_writes_stay_bounded()
test_level_three_mapping_reaches_the_file()
echo "ALL PASS: test_streaming_writer_memory_is_bounded"
