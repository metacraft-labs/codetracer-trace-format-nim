{.push raises: [].}

## Every size and count the execution stream's reader takes from a container
## is bounded before anything is sized from it (`exec_stream.nim` §"Bounds").
##
## Each test hands the reader a `steps.dat` / `steps.idx` pair whose sizes
## are wrong: a frame that declares more content than the reader's stated
## limit, or than its own bytes can inflate to; a `chunk_size` above the
## limit; offsets outside the data; chunks too short for the records the
## index says they hold, or holding more; truncated chunks and indexes;
## record lengths whose sums overflow; SourceReload changes past their limit;
## chunks that pass every size check and still fail to inflate, which must
## leave nothing behind. Each asserts two things: the refusal
## is a typed error — an `ExecChunkError` of the expected kind, or its `$` in
## the string the public procs return — and not a defect; and the process's
## peak heap (`getMaxMem`) grows by less than `HeapBudget`, so nothing was
## allocated from the wrong size. A seeded fuzz pass mutates valid streams at
## random under the same assertions, and valid streams, in a full and in a
## compact container, still read in full (the control).
##
## `getMaxMem` is a high-water mark, so the malformed streams are read first,
## while the heap is small, and `withinHeapBudget` checks that it still is: a
## check that could not see an allocation fails instead of passing.

import std/[random, strutils]
import results
import codetracer_ctfs/container
import codetracer_ctfs/streaming
import codetracer_ctfs/compact
import codetracer_ctfs/member_view
import codetracer_ctfs/zstd_bindings
import codetracer_trace_writer/step_encoding
import codetracer_trace_writer/varint
import codetracer_trace_writer/exec_stream

const
  HeapBudget = 8 * 1024 * 1024
    ## How far the peak heap may grow while a wrong size is refused: far below
    ## the 64 MiB and more the malformed streams declare, far above what
    ## parsing their few hundred bytes takes.

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

template withinHeapBudget(what: string, body: untyped) =
  ## Run `body`, asserting that the peak heap grew by less than `HeapBudget`
  ## meanwhile. The heap must be able to show a growth that large: no more
  ## than `HeapBudget` free in the allocator (which an allocation could reuse
  ## unseen) or below the peak already reached.
  let slack = getFreeMem() + (getMaxMem() - getTotalMem())
  doAssert slack < HeapBudget, what & ": the heap has " & $slack &
    " bytes of slack, so a growth of the budget would not show"
  let peakBefore = getMaxMem()
  block:
    body
  let grew = getMaxMem() - peakBefore
  doAssert grew < HeapBudget, what & ": the peak heap grew by " & $grew &
    " bytes, more than the " & $HeapBudget & " a refusal may take"

proc refusedAs(res: auto, kind: ExecChunkErrorKind, what: string) =
  ## `res` is an error naming `kind`.
  doAssert res.isErr, what & ": accepted, expected a refusal naming " & $kind
  doAssert ($kind & ": ") in res.error, what & ": refused as '" & res.error &
    "', expected a refusal naming " & $kind

proc le(v: uint64, n: int): seq[byte] =
  for k in 0 ..< n:
    result.add(byte((v shr (8 * k)) and 0xFF))

proc stepsIdx(chunkSize: uint32, offsets: openArray[uint64]): seq[byte] =
  ## `steps.idx`: `[chunk_size: u32][offset: u64]...`.
  result = le(uint64(chunkSize), 4)
  for o in offsets:
    result.add(le(o, 8))

proc fullContainer(dat, idx: openArray[byte]): seq[byte] =
  ## A container holding `steps.dat` and `steps.idx` as given.
  var ctfs = createCtfs()
  var d = ctfs.addFile("steps.dat").get()
  if dat.len > 0:
    doAssert ctfs.writeToFile(d, dat).isOk
  var i = ctfs.addFile("steps.idx").get()
  if idx.len > 0:
    doAssert ctfs.writeToFile(i, idx).isOk
  ctfs.syncAllEntries()
  ctfs.toBytes()

proc compactContainer(dat, idx: openArray[byte]): seq[byte] =
  ## The same members in a compact container, whose chunks are stored as
  ## their content (`ctfs-container.md` §1f).
  encodeCompactContainer(@[
    CompactMember(name: "steps.dat", payload: @dat),
    CompactMember(name: "steps.idx", payload: @idx)]).get()

proc zstdFrame(content: openArray[byte]): seq[byte] =
  let bound = ZSTD_compressBound(csize_t(content.len))
  result = newSeq[byte](int(bound))
  let n = ZSTD_compress(addr result[0], bound,
    if content.len > 0: unsafeAddr content[0] else: nil,
    csize_t(content.len), 3)
  doAssert ZSTD_isError(n) == 0
  result.setLen(int(n))

proc inflate(frame: openArray[byte]): seq[byte] =
  let size = ZSTD_getFrameContentSize(unsafeAddr frame[0], csize_t(frame.len))
  doAssert size != ZSTD_CONTENTSIZE_UNKNOWN and size != ZSTD_CONTENTSIZE_ERROR
  result = newSeq[byte](int(size))
  if size > 0:
    let n = ZSTD_decompress(addr result[0], csize_t(size),
      unsafeAddr frame[0], csize_t(frame.len))
    doAssert ZSTD_isError(n) == 0 and n == csize_t(size)

proc declaring(frame: openArray[byte], size: uint64): seq[byte] =
  ## `frame` with its header rewritten to declare `size` bytes of content, in
  ## an 8-byte Frame_Content_Size field of a single-segment frame (RFC 8878
  ## §3.1.1.1); its dictionary id, blocks and checksum are kept.
  if frame.len < 5:
    return @frame
  let fhd = frame[4]
  let single = (fhd and 0x20) != 0
  let fcsFlag = int(fhd shr 6)
  let dictLen = [0, 1, 2, 4][int(fhd and 0x03)]
  let fcsLen =
    if fcsFlag == 0: (if single: 1 else: 0)
    else: [0, 2, 4, 8][fcsFlag]
  let windowLen = if single: 0 else: 1
  let blocksAt = 5 + windowLen + dictLen + fcsLen
  if blocksAt > frame.len:
    return @frame
  result = @(frame.toOpenArray(0, 3))
  result.add(0xE0'u8 or (fhd and 0x07))
  for k in 0 ..< dictLen:
    result.add(frame[5 + windowLen + k])
  result.add(le(size, 8))
  for k in blocksAt ..< frame.len:
    result.add(frame[k])

proc bytesOf(s: string): seq[byte] =
  for c in s: result.add(byte(c))

proc positionRecords(n: int, first = 0'u64): seq[byte] =
  ## `n` encoded records: an AbsoluteStep to `first`, then DeltaSteps of 1.
  for i in 0 ..< n:
    if i == 0:
      encodeStepEvent(StepEvent(kind: sekAbsoluteStep, globalLineIndex: first),
        result)
    else:
      encodeStepEvent(StepEvent(kind: sekDeltaStep, lineDelta: 1), result)

proc stream(chunks: openArray[seq[byte]], chunkSize: uint32,
    compact = false): seq[byte] =
  ## A container whose `steps.dat` is `chunks` back to back, indexed with
  ## `chunkSize`.
  var dat: seq[byte]
  var offsets: seq[uint64]
  for c in chunks:
    offsets.add(uint64(dat.len))
    dat.add(c)
  let idx = stepsIdx(chunkSize, offsets)
  if compact: compactContainer(dat, idx) else: fullContainer(dat, idx)

proc openSteps(bytes: openArray[byte]): Result[ExecStreamReader, string] =
  initExecStreamReader(bytes, allowSourceReload = true)

# ---------------------------------------------------------------------------
# Index sizes and offsets
# ---------------------------------------------------------------------------

proc test_index_offsets_outside_the_data_are_refused() =
  ## An offset past the end of `steps.dat`, however large, or one before the
  ## offset before it, is refused by name, never converted to an `int`.
  let c0 = zstdFrame(positionRecords(4))
  let c1 = zstdFrame(positionRecords(3, 100))
  let dat = c0 & c1
  for offsets in [@[0'u64, high(uint64)], @[0'u64, 1'u64 shl 63],
      @[0'u64, uint64(high(int))], @[0'u64, uint64(dat.len + 1)],
      @[high(uint64)], @[1'u64 shl 63], @[uint64(c0.len), 0'u64]]:
    let what = "offsets " & $offsets
    let idx = stepsIdx(4, offsets)
    let parsed = parseStepsIndex(idx, dat.len, stored = false)
    doAssert parsed.isErr and parsed.error.kind == eckOutOfBounds,
      what & ": parseStepsIndex did not refuse them as out of bounds"
    withinHeapBudget(what):
      openSteps(fullContainer(dat, idx)).refusedAs(eckOutOfBounds, what)
  echo "PASS: test_index_offsets_outside_the_data_are_refused"

proc test_chunk_size_above_the_limit_is_refused() =
  ## A `chunk_size` above `MaxExecChunkRecords` is a resource error, whatever
  ## the chunks behind it; `MaxExecChunkRecords` itself is accepted, and a
  ## writer is refused the larger size up front.
  let c0 = zstdFrame(positionRecords(5))
  for cs in [uint32(MaxExecChunkRecords) + 1, 1'u32 shl 31, high(uint32)]:
    let what = "chunk_size " & $cs
    let parsed = parseStepsIndex(stepsIdx(cs, [0'u64]), c0.len, stored = false)
    doAssert parsed.isErr and parsed.error.kind == eckTooLarge,
      what & ": parseStepsIndex did not refuse it as too large"
    doAssert "MaxExecChunkRecords" in $parsed.error, what & ": " & $parsed.error
    withinHeapBudget(what):
      openSteps(stream([c0], cs)).refusedAs(eckTooLarge, what)

  var r = openSteps(stream([c0], uint32(MaxExecChunkRecords))).get()
  doAssert r.totalEvents == 5, $r.totalEvents
  doAssert r.readEvent(4).isOk

  var ctfs = createCtfs()
  doAssert initExecStreamWriter(ctfs, MaxExecChunkRecords + 1).isErr
  doAssert initExecStreamWriter(ctfs, MaxExecChunkRecords).isOk
  echo "PASS: test_chunk_size_above_the_limit_is_refused"

proc test_chunks_too_short_for_their_records_are_refused() =
  ## Every chunk but the last holds `chunk_size` records of at least two bytes
  ## each, so a shorter one makes the count the index implies a lie. A stored
  ## chunk is its content; a zstd chunk inflates to at most 32768 times its
  ## size.
  let content = positionRecords(5)                 # 10 bytes
  let what = "a stored 10-byte chunk of a 64-record stream"
  let parsed = parseStepsIndex(stepsIdx(64, [0'u64, uint64(content.len)]),
    content.len * 2, stored = true)
  doAssert parsed.isErr and parsed.error.kind == eckOutOfBounds, what
  withinHeapBudget(what):
    openSteps(stream([content, content], 64, compact = true)).refusedAs(
      eckOutOfBounds, what)

  let frame = zstdFrame(positionRecords(4))
  doAssert frame.len < (2 * MaxExecChunkRecords) div 32768
  let what2 = "a " & $frame.len & "-byte frame in a stream of " &
    $MaxExecChunkRecords & "-record chunks"
  withinHeapBudget(what2):
    openSteps(stream([frame, frame], uint32(MaxExecChunkRecords))).refusedAs(
      eckOutOfBounds, what2)
  echo "PASS: test_chunks_too_short_for_their_records_are_refused"

# ---------------------------------------------------------------------------
# Declared and stored content sizes
# ---------------------------------------------------------------------------

proc test_declared_content_above_the_limit_is_refused() =
  ## A frame that declares more than `MaxExecChunkContentBytes` is refused as
  ## a resource error before anything is allocated, as the last chunk (which
  ## opening the stream counts) and as any other (which a read inflates).
  let real = zstdFrame(positionRecords(4))
  let tail = zstdFrame(positionRecords(3, 50))
  for size in [uint64(MaxExecChunkContentBytes) + 1, 64'u64 shl 30,
      1'u64 shl 62, 1'u64 shl 63, high(uint64) - 2]:
    let what = "a frame declaring " & $size & " bytes"
    let liar = declaring(real, size)
    let sized = chunkContentLen(liar, stored = false, 0)
    doAssert sized.isErr and sized.error.kind == eckTooLarge, what
    doAssert "MaxExecChunkContentBytes" in $sized.error, $sized.error

    withinHeapBudget(what & ", the last chunk"):
      openSteps(stream([liar], 4)).refusedAs(eckTooLarge, what)

    var r = openSteps(stream([liar, tail], 4)).get()
    doAssert r.totalEvents == 7, $r.totalEvents
    var events: seq[StepEvent]
    var positions: seq[uint64]
    withinHeapBudget(what & ", read as chunk 0"):
      r.readEvent(0).refusedAs(eckTooLarge, what & ", readEvent")
      r.eventPosition(1).refusedAs(eckTooLarge, what & ", eventPosition")
      r.readChunkEvents(0, events).refusedAs(eckTooLarge,
        what & ", readChunkEvents")
      r.chunkPositions(0, positions).refusedAs(eckTooLarge,
        what & ", chunkPositions")
    doAssert r.readEvent(6).isOk, "the valid chunk after it reads"

  # The limit itself is allowed: checked on a frame long enough to inflate
  # to it, without inflating anything.
  var noise = newSeq[byte](4096)
  var rng = initRand(650)
  for b in noise.mitems: b = byte(rng.rand(255))
  let long = zstdFrame(noise)
  doAssert long.len * 32768 >= MaxExecChunkContentBytes
  let atLimit = chunkContentLen(
    declaring(long, uint64(MaxExecChunkContentBytes)), false, 0)
  doAssert atLimit.isOk and atLimit.get() == MaxExecChunkContentBytes
  doAssert chunkContentLen(
    declaring(long, uint64(MaxExecChunkContentBytes) + 1), false, 0).error.kind ==
      eckTooLarge
  echo "PASS: test_declared_content_above_the_limit_is_refused"

proc test_declared_content_out_of_proportion_is_refused() =
  ## Under the limit, a frame still cannot declare more than 32768 times its
  ## own bytes: no zstd frame inflates further.
  let real = zstdFrame(positionRecords(4))
  let frameLen = declaring(real, 0).len
  let most = uint64(frameLen) * 32768
  doAssert most < uint64(MaxExecChunkContentBytes)
  doAssert chunkContentLen(declaring(real, most), false, 0).get() == int(most)
  let what = "a " & $frameLen & "-byte frame declaring " & $(most + 1) & " bytes"
  let liar = declaring(real, most + 1)
  doAssert chunkContentLen(liar, false, 0).error.kind == eckOutOfBounds, what
  withinHeapBudget(what):
    openSteps(stream([liar], 4)).refusedAs(eckOutOfBounds, what)
    var r = openSteps(stream([liar, zstdFrame(positionRecords(2))], 4)).get()
    r.readEvent(0).refusedAs(eckOutOfBounds, what & ", readEvent")
  echo "PASS: test_declared_content_out_of_proportion_is_refused"

proc test_stored_content_above_the_limit_is_refused() =
  ## A chunk stored as its content (a compact container) is held to the same
  ## limit; a sound one is copied, not inflated.
  let big = newSeq[byte](MaxExecChunkContentBytes + 1)
  let sized = chunkContentLen(big, stored = true, 0)
  doAssert sized.isErr and sized.error.kind == eckTooLarge, $sized
  doAssert chunkContentLen(big.toOpenArray(0, MaxExecChunkContentBytes - 1),
    stored = true, 0).get() == MaxExecChunkContentBytes
  echo "PASS: test_stored_content_above_the_limit_is_refused"

# ---------------------------------------------------------------------------
# Record counts and lengths
# ---------------------------------------------------------------------------

proc test_chunks_with_more_records_than_chunk_size_are_refused() =
  ## No chunk holds more than `chunk_size` records, so a read allocates for
  ## at most that many. A 2 MiB chunk of zeros is a million two-byte
  ## AbsoluteSteps in a 4-record stream.
  let zeros = zstdFrame(newSeq[byte](2 * 1024 * 1024))
  let tail = zstdFrame(positionRecords(2))
  let what = "a chunk of 1048576 records in a 4-record stream"
  withinHeapBudget(what & ", the last chunk"):
    openSteps(stream([zeros], 4)).refusedAs(eckOutOfBounds, what)
  withinHeapBudget(what & ", chunk 0"):
    var r = openSteps(stream([zeros, tail], 4)).get()
    doAssert r.totalEvents == 6
    for i in 0'u64 ..< 4:
      doAssert r.readEvent(i).isOk, "record " & $i & " of chunk 0 reads"
    var events: seq[StepEvent]
    var positions: seq[uint64]
    r.readChunkEvents(0, events).refusedAs(eckOutOfBounds,
      what & ", readChunkEvents")
    r.chunkPositions(0, positions).refusedAs(eckOutOfBounds,
      what & ", chunkPositions")
    doAssert r.readEvent(5).isOk
  # Exactly chunk_size records is a full chunk, accepted.
  var full = openSteps(stream([zstdFrame(positionRecords(4)), tail], 4)).get()
  var events: seq[StepEvent]
  doAssert full.readChunkEvents(0, events).isOk and events.len == 4
  echo "PASS: test_chunks_with_more_records_than_chunk_size_are_refused"

proc test_chunks_that_fail_to_inflate_hold_no_memory() =
  ## A frame that passes every size check but fails to inflate (it declares
  ## more content than it holds) gives its cache slot back without its
  ## buffer: reading many such chunks holds one chunk's buffer at a time,
  ## not one per chunk.
  var noise = newSeq[byte](4096)
  var rng = initRand(0xF11)
  for b in noise.mitems: b = byte(rng.rand(255))
  const declared = 2 * 1024 * 1024
  let liar = declaring(zstdFrame(noise), declared)
  doAssert chunkContentLen(liar, false, 0).get() == declared
  var chunks: seq[seq[byte]]
  for _ in 0 ..< 8: chunks.add(liar)
  chunks.add(zstdFrame(positionRecords(2, 900)))
  var r = openSteps(stream(chunks, 4096)).get()
  let what = "8 chunks that declare 2 MiB and inflate to 4 KiB"
  withinHeapBudget(what):
    for round in 0 ..< 2:
      for c in 0 ..< 8:
        let res = r.readEvent(uint64(c) * 4096)
        doAssert res.isErr and "zstd decompress failed" in res.error,
          what & ", chunk " & $c & ": " & $res
  doAssert r.readEvent(8 * 4096 + 1).isOk
  echo "PASS: test_chunks_that_fail_to_inflate_hold_no_memory"

proc test_reads_after_a_failed_chunk_are_right() =
  ## With a cache of one chunk, a chunk that fails to inflate takes the slot
  ## of the chunk read before it; a read back in that chunk inflates it
  ## again rather than reading what the failed one left in the slot.
  let content1 = positionRecords(4, 500)
  let chunks = @[zstdFrame(positionRecords(4, 100)),
    declaring(zstdFrame(content1), uint64(content1.len + 1)),
    zstdFrame(positionRecords(2, 900))]
  var r = initExecStreamReader(stream(chunks, 4), cacheBytes = 1).get()
  doAssert r.readEvent(0).get().globalLineIndex == 100
  let failed = r.readEvent(4)
  doAssert failed.isErr and "zstd decompress failed" in failed.error, $failed
  let again = r.readEvent(0)
  doAssert again.isOk and again.get().kind == sekAbsoluteStep and
    again.get().globalLineIndex == 100, "chunk 0 read back as " & $again
  doAssert r.eventPosition(3).get() == 103
  echo "PASS: test_reads_after_a_failed_chunk_are_right"

proc raiseRecord(msgLen: uint64, present: int): seq[byte] =
  ## A Raise record whose message claims `msgLen` bytes and has `present`.
  result.add(TagRaise)
  encodeVarint(7, result)
  encodeVarint(msgLen, result)
  for _ in 0 ..< present:
    result.add(byte('x'))

proc test_record_lengths_that_overflow_are_refused() =
  ## A Raise message length or a SourceReload count is compared with the
  ## bytes left while still a uint64: one of 2^63 or more never converts to
  ## an `int`, and one near `high(int)` never overflows a sum with the
  ## position.
  for msgLen in [high(uint64), 1'u64 shl 63, uint64(high(int)),
      uint64(high(int)) - 1, 4097'u64]:
    let content = positionRecords(1) & raiseRecord(msgLen, 3)
    var pos = 2
    doAssert decodeStepEvent(content, pos).isErr, "length " & $msgLen
    let what = "a Raise message of " & $msgLen & " bytes"
    withinHeapBudget(what):
      let opened = openSteps(stream([zstdFrame(content)], 4))
      doAssert opened.isErr and "raise message truncated" in opened.error,
        what & ": " & (if opened.isErr: opened.error else: "accepted")
  for count in [high(uint64), 1'u64 shl 63, uint64(high(int))]:
    var content = @[TagSourceReload]
    encodeVarint(2, content)
    encodeVarint(count, content)
    content.add([1'u8, 2, 2, 0])
    var pos = 0
    let ev = decodeStepEvent(content, pos, allowSourceReload = true)
    doAssert ev.isErr and "changed files" in ev.error, "count " & $count
  echo "PASS: test_record_lengths_that_overflow_are_refused"

proc reloadRecord(count: uint64, present: int): seq[byte] =
  ## A SourceReload record that claims `count` changed files and holds
  ## `present` of them, all zeros.
  result.add(TagSourceReload)
  encodeVarint(1, result)
  encodeVarint(count, result)
  result.setLen(result.len + 3 * present)
  encodeVarint(0, result)

proc zeroRunFrame(head, tail: openArray[byte], zeros: int): seq[byte] =
  ## A zstd frame of `head`, `zeros` zero bytes and `tail`, from raw blocks
  ## and RLE blocks of at most 128 KiB, so the test never holds the content
  ## it describes.
  proc blockHeader(last: bool, kind, size: int): seq[byte] =
    let v = uint32(ord(last)) or (uint32(kind) shl 1) or (uint32(size) shl 3)
    @[byte(v and 0xFF), byte((v shr 8) and 0xFF), byte((v shr 16) and 0xFF)]
  result = @[0x28'u8, 0xB5, 0x2F, 0xFD, 0xE0] &
    le(uint64(head.len + zeros + tail.len), 8)
  result.add(blockHeader(false, 0, head.len))
  result.add(head)
  var left = zeros
  while left > 0:
    let n = min(left, 128 * 1024)
    result.add(blockHeader(false, 1, n))
    result.add(0'u8)
    left -= n
  result.add(blockHeader(true, 0, tail.len))
  result.add(tail)

proc test_source_reload_counts_are_bounded() =
  ## A SourceReload count is held to `MaxSourceReloadChanges` before the
  ## changes are allocated, even when the chunk holds that many: three zero
  ## bytes are a change, and decode to 24.
  let count = MaxSourceReloadChanges + 1
  var head = positionRecords(1)
  head.add(TagSourceReload)
  encodeVarint(1, head)
  encodeVarint(uint64(count), head)
  let frame = zeroRunFrame(head, [0'u8], 3 * count)  # then in_flight_frames
  doAssert inflate(zeroRunFrame(head, [0'u8], 6)) ==
    head & newSeq[byte](6) & @[0'u8], "zeroRunFrame inflates as described"
  let what = "a SourceReload record of " & $count & " changes in a " &
    $frame.len & "-byte frame"
  withinHeapBudget(what):
    let opened = openSteps(stream([frame], 4))
    doAssert opened.isErr and "marker claims" in opened.error and
      "MaxSourceReloadChanges" in opened.error,
      what & ": " & (if opened.isErr: opened.error else: "accepted")
  # Under the limit, a count is still held to the bytes behind it.
  let short = positionRecords(1) &
    reloadRecord(uint64(MaxSourceReloadChanges), 3)
  let what2 = "a SourceReload record claiming " & $MaxSourceReloadChanges &
    " changes with 3 present"
  withinHeapBudget(what2):
    let opened2 = openSteps(stream([zstdFrame(short)], 4))
    doAssert opened2.isErr and "bytes of the chunk can hold" in opened2.error,
      what2 & ": " & (if opened2.isErr: opened2.error else: "accepted")
  let under = positionRecords(1) & reloadRecord(2, 2)
  var pos = 2
  let decoded = decodeStepEvent(under, pos, allowSourceReload = true)
  doAssert decoded.isOk and decoded.get().changed.len == 2, $decoded
  echo "PASS: test_source_reload_counts_are_bounded"

proc test_truncated_chunks_and_indexes_are_refused() =
  ## A chunk cut short anywhere, or an index cut short, is refused — never
  ## read past, never sized from what is missing.
  let c0 = zstdFrame(positionRecords(4))
  let c1 = zstdFrame(positionRecords(3, 20) & raiseRecord(5, 5))
  let dat = c0 & c1
  let idx = stepsIdx(4, [0'u64, uint64(c0.len)])
  for cut in 1 ..< dat.len:
    let what = "steps.dat cut to " & $cut & " of " & $dat.len & " bytes"
    let opened = openSteps(fullContainer(dat.toOpenArray(0, cut - 1), idx))
    doAssert opened.isErr, what & ": accepted"
    if cut < c0.len:
      opened.refusedAs(eckOutOfBounds, what)
  for cut in 0 ..< idx.len:
    let what = "steps.idx cut to " & $cut & " bytes"
    if cut notin [4, 12]:  # [chunk_size], [chunk_size][offset 0]: whole
      openSteps(fullContainer(dat, idx.toOpenArray(0, cut - 1))).refusedAs(
        eckMalformed, what)
  # A message whose length runs past its chunk, by one byte.
  let short = zstdFrame(positionRecords(1) & raiseRecord(6, 5))
  let opened = openSteps(stream([short], 4))
  doAssert opened.isErr and "raise message truncated" in opened.error
  echo "PASS: test_truncated_chunks_and_indexes_are_refused"

proc test_position_arithmetic_is_checked() =
  ## A delta is applied to the cursor in uint64, checked: a cursor past
  ## `high(int64)` is not converted, and a result outside `0 .. 2^64 - 1` is
  ## refused by name.
  proc chunk(first: uint64, delta: int64): seq[byte] =
    var content: seq[byte]
    encodeStepEvent(StepEvent(kind: sekAbsoluteStep, globalLineIndex: first),
      content)
    encodeStepEvent(StepEvent(kind: sekDeltaStep, lineDelta: delta), content)
    zstdFrame(content)
  var r = openSteps(stream([chunk(high(uint64) - 1, 5)], 4)).get()
  let past = r.eventPosition(1)
  doAssert past.isErr and "largest position" in past.error, $past
  var positions: seq[uint64]
  doAssert r.chunkPositions(0, positions).isErr
  r = openSteps(stream([chunk((1'u64 shl 63) + 10, -3)], 4)).get()
  doAssert r.eventPosition(1).get() == (1'u64 shl 63) + 7
  r = openSteps(stream([chunk(2, low(int64))], 4)).get()
  let below = r.eventPosition(1)
  doAssert below.isErr and "negative position" in below.error, $below
  r = openSteps(stream([chunk(high(uint64) - 5, 5)], 4)).get()
  doAssert r.eventPosition(1).get() == high(uint64)
  echo "PASS: test_position_arithmetic_is_checked"

proc test_refresh_bounds_the_new_index() =
  ## A followed container's re-read index is held to the same bounds before
  ## it is compared with the one already read.
  let c0 = zstdFrame(positionRecords(4))
  var r = initExecStreamReader(newContainerImage(stream([c0], 4))).get()
  let c1 = zstdFrame(positionRecords(2, 9))
  for (what, dat, offsets, kind) in [
      ("an offset of 2^64 - 1", c0 & c1, @[0'u64, high(uint64)],
        eckOutOfBounds),
      ("an offset of 2^63", c0 & c1, @[0'u64, 1'u64 shl 63], eckOutOfBounds),
      ("a frame declaring 64 GiB", c0 & declaring(c1, 64'u64 shl 30),
        @[0'u64, uint64(c0.len)], eckTooLarge)]:
    let image = newContainerImage(fullContainer(dat, stepsIdx(4, offsets)))
    withinHeapBudget("refresh to " & what):
      r.refresh(image).refusedAs(kind, "refresh to " & what)
  doAssert r.totalEvents == 4
  let good = newContainerImage(fullContainer(c0 & c1,
    stepsIdx(4, [0'u64, uint64(c0.len)])))
  doAssert r.refresh(good).isOk
  doAssert r.totalEvents == 6 and r.readEvent(5).isOk
  echo "PASS: test_refresh_bounds_the_new_index"

# ---------------------------------------------------------------------------
# Fuzz
# ---------------------------------------------------------------------------

proc readAll(r: var ExecStreamReader, rng: var Rand) =
  ## Every read the reader offers, over every chunk and a sample of records.
  ## Any of them may refuse; none may raise.
  var events: seq[StepEvent]
  var positions: seq[uint64]
  for c in 0 ..< r.chunkCount:
    discard r.readChunkEvents(c, events)
    discard r.chunkPositions(c, positions)
  let total = r.totalEvents
  if total > 0:
    for k in 0 ..< 24:
      let i =
        if k == 0: 0'u64
        elif k == 1: total - 1
        else: uint64(rng.rand(int(min(total - 1, uint64(high(int32))))))
      discard r.readEvent(i)
      discard r.eventPosition(i)

proc mutate(dat, idx: var seq[byte], rng: var Rand) =
  ## One random change to a valid stream: bytes overwritten in the data or
  ## the index, an extreme `chunk_size` or offset, a truncation, or a chunk
  ## that declares an extreme content size.
  const extremes = [0'u64, 1, 2, 255, 32768, uint64(MaxExecChunkRecords),
    uint64(MaxExecChunkRecords) + 1, uint64(MaxExecChunkContentBytes),
    uint64(MaxExecChunkContentBytes) + 1, 1'u64 shl 31, high(uint32),
    1'u64 shl 32, 1'u64 shl 40, 1'u64 shl 63, uint64(high(int)) - 1,
    high(uint64) - 2, high(uint64)]
  let extreme = extremes[rng.rand(extremes.high)]
  case rng.rand(6)
  of 0:
    for _ in 0 .. rng.rand(3):
      if dat.len > 0:
        dat[rng.rand(dat.high)] = byte(rng.rand(255))
  of 1:
    for _ in 0 .. rng.rand(3):
      if idx.len > 0:
        idx[rng.rand(idx.high)] = byte(rng.rand(255))
  of 2:
    let le4 = le(extreme, 4)
    for k in 0 ..< min(4, idx.len): idx[k] = le4[k]
  of 3:
    let entries = (idx.len - 4) div 8
    if entries > 0:
      let at = 4 + 8 * rng.rand(entries - 1)
      let le8 = le(if rng.rand(1) == 0: extreme else: uint64(rng.rand(dat.len + 2)), 8)
      for k in 0 ..< 8: idx[at + k] = le8[k]
  of 4:
    if rng.rand(1) == 0: dat.setLen(rng.rand(dat.len))
    else: idx.setLen(rng.rand(idx.len))
  of 5:
    # The chunk at offset 0 re-declared: it is a zstd frame in a full
    # container.
    var first = 0
    let entries = (idx.len - 4) div 8
    if entries > 1:
      var o = 0'u64
      for k in 0 ..< 8: o = o or (uint64(idx[12 + k]) shl (8 * k))
      first = int(min(o, uint64(dat.len)))
    if first >= 6:
      let liar = declaring(dat.toOpenArray(0, first - 1),
        if rng.rand(1) == 0: extreme else: uint64(rng.rand(1 shl 30)))
      let grow = liar.len - first
      dat = liar & dat[first .. ^1]
      for e in 1 ..< entries:
        var o = 0'u64
        for k in 0 ..< 8: o = o or (uint64(idx[4 + 8 * e + k]) shl (8 * k))
        let le8 = le(o + uint64(grow), 8)
        for k in 0 ..< 8: idx[4 + 8 * e + k] = le8[k]
  else:
    # A Raise record with an extreme message length in the last chunk.
    let content = positionRecords(2) & raiseRecord(extreme, rng.rand(8))
    let entries = (idx.len - 4) div 8
    if entries > 0:
      var o = 0'u64
      for k in 0 ..< 8: o = o or (uint64(idx[4 + 8 * (entries - 1) + k]) shl (8 * k))
      if o <= uint64(dat.len):
        dat.setLen(int(o))
        dat.add(zstdFrame(content))

proc fuzz_exec_stream_reader() =
  ## 3000 seeded mutations of valid three-chunk streams, opened from a full
  ## and from a compact container and read every way the reader offers.
  ## Every refusal is an error value, never a defect, and the peak heap grows
  ## by no more than one chunk at the stated limits takes: its content, one
  ## decoded event per record, and its SourceReload changes (the limit, and
  ## the one record that crosses it).
  const iterations = 3000
  let bound = MaxExecChunkContentBytes +
    MaxExecChunkRecords * sizeof(StepEvent) +
    2 * MaxSourceReloadChanges * sizeof(SourceReloadChange) + HeapBudget
  var rng = initRand(0x650)
  var chunks: seq[seq[byte]]
  for c in 0 ..< 3:
    var content = positionRecords(6, uint64(c * 100))
    content.add(raiseRecord(3, 3))
    content.add(positionRecords(1, 7))
    chunks.add(content)
  var opened, refused = 0
  let peakBefore = getMaxMem()
  for it in 0 ..< iterations:
    let compact = it mod 2 == 1
    var dat: seq[byte]
    var offsets: seq[uint64]
    for c in chunks:
      offsets.add(uint64(dat.len))
      dat.add(if compact: c else: zstdFrame(c))
    var idx = stepsIdx(8, offsets)
    for _ in 0 .. rng.rand(2):
      mutate(dat, idx, rng)
    let bytes = if compact: compactContainer(dat, idx) else: fullContainer(dat, idx)
    try:
      var r = openSteps(bytes)
      if r.isOk:
        inc opened
        readAll(r.get(), rng)
      else:
        inc refused
    except Defect as e:
      doAssert false, "iteration " & $it & " (compact: " & $compact &
        ") raised " & $e.name & ": " & e.msg
  let grew = getMaxMem() - peakBefore
  doAssert grew < bound, "the fuzz pass grew the peak heap by " & $grew &
    " bytes, more than the " & $bound & " one chunk at the limits allows"
  doAssert opened > 0 and refused > 0, "opened " & $opened & ", refused " &
    $refused & ": the mutations must exercise both"
  echo "PASS: fuzz_exec_stream_reader (" & $iterations & " mutations: " &
    $opened & " opened, " & $refused & " refused; peak heap +" & $grew & " B)"

# ---------------------------------------------------------------------------
# Control: valid streams still read
# ---------------------------------------------------------------------------

proc test_valid_streams_still_read() =
  ## A stream the writer wrote reads back in full, from its own container
  ## and with its chunks stored as their content in a compact one.
  var ctfs = createCtfs()
  var w = initExecStreamWriter(ctfs, chunkSize = 64).get()
  var written: seq[StepEvent]
  for i in 0 ..< 1000:
    let ev =
      if i mod 97 == 5:
        StepEvent(kind: sekRaise, exceptionTypeId: uint64(i),
          message: bytesOf("raised at step " & $i))
      elif i mod 64 == 0: StepEvent(kind: sekAbsoluteStep,
        globalLineIndex: uint64(i * 3))
      else: StepEvent(kind: sekDeltaStep, lineDelta: 1)
    written.add(ev)
    doAssert ctfs.writeEvent(w, ev).isOk
  doAssert ctfs.flush(w).isOk
  let full = ctfs.toBytes()
  var expected: seq[uint64]
  var cursor = 0'u64
  for ev in written:
    case ev.kind
    of sekAbsoluteStep: cursor = ev.globalLineIndex
    of sekDeltaStep: cursor += 1
    else: discard
    expected.add(cursor)

  # The compact form: each chunk inflated, the offsets re-based on content.
  let dat = readInternalFile(full, "steps.dat").get()
  let idx = readInternalFile(full, "steps.idx").get()
  let index = parseStepsIndex(idx, dat.len, stored = false).get()
  var storedDat: seq[byte]
  var storedOffsets: seq[uint64]
  for c in 0 ..< index.offsets.len:
    let stop = if c + 1 < index.offsets.len: int(index.offsets[c + 1]) else: dat.len
    storedOffsets.add(uint64(storedDat.len))
    storedDat.add(inflate(dat.toOpenArray(int(index.offsets[c]), stop - 1)))
  let compactBytes = compactContainer(storedDat, stepsIdx(64, storedOffsets))

  for (name, bytes) in [("full", full), ("compact", compactBytes)]:
    var r = openSteps(bytes).get()
    doAssert r.totalEvents == 1000, name & ": " & $r.totalEvents
    doAssert r.chunkCount == 16, name & ": " & $r.chunkCount
    var events: seq[StepEvent]
    var positions: seq[uint64]
    var n = 0
    for c in 0 ..< r.chunkCount:
      doAssert r.readChunkEvents(c, events).isOk, name
      doAssert r.chunkPositions(c, positions).isOk, name
      for k, ev in events:
        # The writer re-encodes a position as absolute or delta by the
        # encoding rule; every other record is written as given.
        if written[n].kind in {sekAbsoluteStep, sekDeltaStep}:
          doAssert ev.kind in {sekAbsoluteStep, sekDeltaStep},
            name & " record " & $n
        else:
          doAssert ev.kind == written[n].kind, name & " record " & $n
          doAssert ev.message == written[n].message, name & " record " & $n
        doAssert positions[k] == expected[n], name & " record " & $n
        doAssert r.readEvent(uint64(n)).get().kind == ev.kind
        doAssert r.eventPosition(uint64(n)).get() == expected[n]
        inc n
    doAssert n == 1000, name & ": " & $n
  echo "PASS: test_valid_streams_still_read"

proc test_source_reload_changes_per_chunk_are_bounded() =
  ## The changes of one chunk's SourceReload records together are held to
  ## `MaxSourceReloadChanges`, as the last chunk opening the stream counts
  ## and as any other a read decodes: two records of just over half the
  ## limit each are refused, two of half are not. Runs after every check of
  ## the peak heap: a record of half the limit decodes to 12 MiB.
  let half = MaxSourceReloadChanges div 2
  let over = positionRecords(1) & reloadRecord(uint64(half + 1), half + 1) &
    reloadRecord(uint64(half + 1), half + 1)
  let opened = openSteps(stream([zstdFrame(over)], 4))
  opened.refusedAs(eckTooLarge, "a last chunk listing " & $(2 * half + 2) &
    " changes")
  doAssert "MaxSourceReloadChanges" in opened.error
  var r = openSteps(stream([zstdFrame(over), zstdFrame(positionRecords(2))],
    4)).get()
  var events: seq[StepEvent]
  r.readChunkEvents(0, events).refusedAs(eckTooLarge,
    "chunk 0 listing " & $(2 * half + 2) & " changes, readChunkEvents")
  let full = positionRecords(1) & reloadRecord(uint64(half), half) &
    reloadRecord(uint64(half), half)
  var fine = openSteps(stream([zstdFrame(full),
    zstdFrame(positionRecords(2))], 4)).get()
  doAssert fine.readChunkEvents(0, events).isOk and events.len == 3
  echo "PASS: test_source_reload_changes_per_chunk_are_bounded"

when isMainModule:
  # The malformed streams first, while the peak heap is low enough to show an
  # allocation; then the control.
  test_index_offsets_outside_the_data_are_refused()
  test_chunk_size_above_the_limit_is_refused()
  test_chunks_too_short_for_their_records_are_refused()
  test_declared_content_above_the_limit_is_refused()
  test_declared_content_out_of_proportion_is_refused()
  test_record_lengths_that_overflow_are_refused()
  test_source_reload_counts_are_bounded()
  test_truncated_chunks_and_indexes_are_refused()
  test_position_arithmetic_is_checked()
  test_refresh_bounds_the_new_index()
  test_chunks_with_more_records_than_chunk_size_are_refused()
  test_chunks_that_fail_to_inflate_hold_no_memory()
  test_reads_after_a_failed_chunk_are_right()
  fuzz_exec_stream_reader()
  test_valid_streams_still_read()
  # These allocate tens of MiB, so they run after every check of the peak
  # heap.
  test_source_reload_changes_per_chunk_are_bounded()
  test_stored_content_above_the_limit_is_refused()
  echo "ALL PASS: test_exec_stream_bounds"
