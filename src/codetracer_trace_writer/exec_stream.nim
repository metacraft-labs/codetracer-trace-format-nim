{.push raises: [].}

## Execution stream writer/reader for variable-length step events.
##
## Unlike ChunkedCompressedTable (which stores fixed-size records), the
## execution stream packs variable-length StepEvents into fixed-count chunks.
## Each chunk holds up to `chunkSize` events, compressed with Zstd.
##
## # Wire format (M24a-1: SPEC-canonical layout)
##
## The on-disk layout matches the canonical spec
## (``codetracer-trace-format-spec/seekable-zstd.md`` §"Chunk Format" +
## §"Companion Index Stream") and is BYTE-COMPATIBLE with the Rust
## ``codetracer_trace_writer::step_stream`` writer /
## ``codetracer_trace_reader::step_stream_reader`` reader.  A bundle written
## by this Nim writer can therefore be read directly by the Rust
## ``StepStreamReader`` (the property the db-backend seekable overlay relies
## on), and vice versa.
##
## Data layout (steps.dat):
##   [zstd(chunk 0)][zstd(chunk 1)]...
##
## Each chunk's uncompressed content is the bare concatenation of encoded
## step events — there is NO per-chunk inline header (no event count).  The
## first POSITION record of every chunk is an AbsoluteStep, whatever records
## precede it, so each chunk is independently decodable: a reader starts each
## chunk without a cursor and refuses a delta before the chunk's first
## AbsoluteStep (`trace-events.md` §"Encoding Rules").
##
## Index layout (steps.idx):
##   [chunk_size: u32 LE]           # max events per chunk
##   [offset_0: u64 LE]             # byte offset of chunk 0 in .dat
##   [offset_1: u64 LE]             # ...
##
## There is NO ``total_events`` header or trailer; the total record count is
## derived by decoding the last chunk (all chunks but the last hold exactly
## ``chunk_size`` records).  To read event N:
##   1. chunk = N / chunk_size (the last chunk may be partial)
##   2. Decompress chunk at offsets[chunk]
##   3. Decode forward, scanning N % chunk_size events to the target
##
## # Bounds
##
## Every size and count the reader takes from the file is checked before
## anything is sized from it, and a refusal is an `ExecChunkError` (in the
## `string` the public procs return, its `$`), never a defect:
##
## - ``chunk_size`` is at most `MaxExecChunkRecords`, and no chunk may hold
##   more records than it, so decoding one chunk allocates for at most that
##   many records;
## - every offset in ``steps.idx`` lies within ``steps.dat`` and none goes
##   backwards, and every chunk but the last is long enough to hold
##   ``chunk_size`` records, so the record count the index implies is bounded
##   by the bytes behind it;
## - a chunk's content — the size its zstd frame declares, or its length when
##   it is stored as its content — is at most `MaxExecChunkContentBytes`, the
##   limit this reader states (`internal-files.md` §"Chunking and compression
##   of the runtime streams"), and a declared size is at most what the
##   frame's own bytes can inflate to (`MaxZstdExpansion`);
## - the SourceReload records of one chunk list at most
##   `MaxSourceReloadChanges` changed files, one record included, so their
##   decoded changes stay within 24 MiB;
## - a chunk that fails to inflate gives its cache slot back without its
##   buffer, so failed chunks hold no memory however many are read.
##
import std/bitops
import results
import ../codetracer_ctfs/types
import ../codetracer_ctfs/container
import ../codetracer_ctfs/streaming
import ../codetracer_ctfs/zstd_bindings
import ../codetracer_ctfs/chunk_cache
import ../codetracer_ctfs/member_view
import ./record_chunk
import ./step_encoding
import ./gdh2_arms
import ./varint

const
  DefaultExecChunkSize* = 4096  ## events per chunk
  ExecCompressionLevel = 3

  MaxExecChunkRecords* = 1 shl 20
    ## The largest ``chunk_size`` a ``steps.idx`` may declare, and so the most
    ## records one chunk may hold: 256 times the 4096 the spec has writers
    ## use. Decoding a chunk allocates per record (`readChunkEvents`,
    ## `chunkPositions`), so this bounds what one chunk can make a reader
    ## allocate however its records are packed.

  MaxExecChunkContentBytes* = 64 * 1024 * 1024
    ## The limit this reader states on a ``steps.dat`` chunk's content: what
    ## a chunk's zstd frame may declare that it inflates to, and what a chunk
    ## stored as its content (a compact container) may hold. 4096 position
    ## steps take 8-16 KiB, so this leaves room for chunks of long raise
    ## messages. A chunk that declares more is refused, naming this limit,
    ## before anything is allocated for it.

  MinStepRecordBytes = 2
    ## The fewest bytes a step record takes: its tag and a one-byte varint.

  MaxZstdExpansion = 32768
    ## How many times its own size a zstd frame can inflate to, at most: a
    ## block holds at most 128 KiB of content and takes at least 4 bytes (a
    ## 3-byte header and the byte an RLE block repeats; RFC 8878 §3.1.1.2),
    ## and the frame header takes bytes of its own.

type
  ExecChunkErrorKind* = enum
    eckMalformed
      ## Not a steps stream: an index too short for its header or ending in
      ## a partial entry, a ``chunk_size`` of 0, a chunk that is not a zstd
      ## frame declaring its content size, or that does not inflate, a record
      ## that does not decode.
    eckOutOfBounds
      ## A size, offset or count the file gives that the bytes it describes
      ## cannot hold: an offset past the end of ``steps.dat`` or before the
      ## one before it, a chunk too short for the records the index says it
      ## holds, a declared content size out of proportion to its frame, a
      ## chunk holding more records than ``chunk_size``.
    eckTooLarge
      ## A resource error: a size above a limit this reader states
      ## (`MaxExecChunkRecords`, `MaxExecChunkContentBytes`), or a record
      ## count too large to address.

  ExecChunkError* = object
    ## Why a steps stream, or one of its chunks, is refused.
    kind*: ExecChunkErrorKind
    msg*: string

  StepsIndex* = object
    ## A ``steps.idx`` parsed by `parseStepsIndex`, every field checked
    ## against the ``steps.dat`` it indexes.
    chunkSize*: uint32
    offsets*: seq[uint64]

proc `$`*(e: ExecChunkError): string = $e.kind & ": " & e.msg

proc chunkErr(kind: ExecChunkErrorKind, msg: string): ExecChunkError {.noinline.} =
  ExecChunkError(kind: kind, msg: msg)

type
  ExecChunkMeta = object
    ## Per-chunk derived state cached alongside the decompressed payload,
    ## built as far as reads reach.
    ##
    ## Step records are variable-length varints, so the only way to reach
    ## record *k* is to decode records 0..k-1. Each record is decoded once on
    ## the way, which notes where every `StartStride`-th one starts, so a walk
    ## over the chunk decodes every record once, a read near the chunk's start
    ## decodes no further than it, and a read of a record already passed
    ## decodes fewer than `StartStride` records before it. The cursor position
    ## after each record is resolved when one is asked for (`eventPosition`,
    ## `chunkPositions`), as far as it is asked: a walk that reads records
    ## alone keeps no position per record.
    starts: seq[int32]
      ## Byte offset inside the decompressed chunk of record
      ## `k * StartStride`, for those below `known`.
    positions: seq[uint64]
      ## The cursor position after record `k` (`trace-events.md` §"Encoding
      ## Rules", "Reading"), `k < resolved`.
    known: int
      ## How many records have been decoded.
    resolved: int
      ## How many records' positions are in `positions`: the records before
      ## the first refused one, as far as positions have been asked for.
    resolvePos: int
      ## Where record `resolved` starts.
    nextPos: int
      ## Where record `known` starts.
    complete: bool
      ## Every record of the chunk has been decoded: `known` is its count.
    eventCount: uint32
      ## The chunk's record count, once `complete`.
    reloadChanges: int
      ## How many changed files the SourceReload records among the first
      ## `known` list, at most `MaxSourceReloadChanges`.
    cursor: uint64
    anchored: bool
    posRefusedAt: int
      ## The first record whose position is refused (a delta before the
      ## chunk's first `AbsoluteStep`, or a negative position); `high(int)`
      ## when none has been.
    posRefusal: string

  ExecStreamWriter* = object
    dataFile: CtfsInternalFile
    indexFile: CtfsInternalFile
    chunkSize: int
    buffer: seq[byte]          ## accumulated encoded events for current chunk
    eventCount: int            ## events in current buffer
    totalEvents: uint64
    dataOffset: uint64         ## running byte offset in data file
    lastGlobalLineIndex: uint64
      ## The position of the last position record written (the stream's
      ## cursor), used to resolve a caller's delta to a position.
    hasPosition: bool
      ## A position record has been written to this stream.
    chunkHasCursor: bool
      ## A position record has been written to the CURRENT chunk. Each chunk
      ## starts without a cursor (`trace-events.md` §"Encoding Rules").

  ExecStreamReader* = object
    data: MemberView           ## steps.dat, in place
    frameScratch: seq[byte]    ## a chunk's frame when it straddles two runs
    chunkSize*: uint32
    offsets: seq[uint64]       ## chunk byte offsets from steps.idx
    totalEventsVal: uint64
    cache: ChunkCache[ExecChunkMeta]
      ## Decompressed chunks, LRU by byte budget.  This used to be a single
      ## "last chunk" slot: a reader jumping between steps in different chunks
      ## — which is exactly what "navigate to step N" does — re-inflated a Zstd
      ## frame on nearly every call.
    chunkDecompressions: uint64
      ## Number of *distinct* Zstd chunk inflations performed since this
      ## reader was opened.  Mirrors the db-backend
      ## ``SeekableCallStream::chunk_decompressions`` bounded-decompression
      ## probe: a targeted ``readEvent`` / ``stepAbsoluteGlobalLineIndex``
      ## inflates at most one new chunk, and clustered reads inside one
      ## chunk inflate it at most once.  Consumers that must PROVE they
      ## only touched a bounded slice of the step stream (rather than
      ## scanning the whole stream) assert this counter stays small.  See
      ## ``chunkDecompressions`` / ``NewTraceReader.execChunkDecompressions``.
    allowSourceReload: bool
      ## GDH-M2: does the container declare ``FlagExtHasSourceReload``?
      ## Passed down to every ``decodeStepEvent`` call, so tag 0x08 is
      ## accepted only where the header says it may appear.  Default
      ## FALSE, so a caller that has not been taught about the flag
      ## refuses the tag rather than decoding it.
    stored: bool
      ## The chunks are stored as their content rather than as zstd frames:
      ## the container is compact (`ctfs-container.md` §1f).
    heldChunk: int
      ## One more than the chunk the last read reached, 0 before any read
      ## and while a chunk is being filled; `heldSlot` is its cache slot.
      ## Every slot is found through `chunkSlot`, which sets both, and the
      ## cache evicts only inside it, so the chunk named here is resident: a
      ## read in it skips the cache.
    heldSlot: int

proc initExecStreamWriter*(ctfs: var Ctfs,
    chunkSize: int = DefaultExecChunkSize): Result[ExecStreamWriter, string] =
  ## Create a new execution stream in the CTFS container.
  ## Creates steps.dat and steps.idx files.
  if chunkSize <= 0:
    return err("chunkSize must be positive")
  if chunkSize > MaxExecChunkRecords:
    # A reader refuses a larger chunk_size, so it is never written.
    return err("chunkSize " & $chunkSize & " is above MaxExecChunkRecords (" &
      $MaxExecChunkRecords & ")")

  let datRes = ctfs.addFile("steps.dat")
  if datRes.isErr:
    return err("failed to create steps.dat: " & datRes.unsafeError)

  let idxRes = ctfs.addFile("steps.idx")
  if idxRes.isErr:
    return err("failed to create steps.idx: " & idxRes.unsafeError)

  var writer = ExecStreamWriter(
    dataFile: datRes.get(),
    indexFile: idxRes.get(),
    chunkSize: chunkSize,
    buffer: @[],
    eventCount: 0,
    totalEvents: 0,
    dataOffset: 0,
    lastGlobalLineIndex: 0,
  )

  # Write index header: just the u32 chunk_size (SPEC layout — no
  # total_events placeholder, no trailer; matches the Rust step_stream writer).
  var hdr: array[4, byte]
  let csLE = toBytesLE(uint32(chunkSize))
  for i in 0 ..< 4:
    hdr[i] = csLE[i]
  let hdrRes = ctfs.writeToFile(writer.indexFile, hdr)
  if hdrRes.isErr:
    return err("failed to write idx header: " & hdrRes.unsafeError)
  ctfs.syncEntry(writer.indexFile)

  ok(writer)

proc flushChunk(ctfs: var Ctfs, w: var ExecStreamWriter): Result[void, string] =
  ## Compress and write the current buffer as one chunk.
  if w.eventCount == 0:
    return ok()

  # SPEC layout: the chunk's uncompressed payload is the bare concatenation
  # of encoded events — no per-chunk event-count header.  (The Rust
  # step_stream writer emits the same header-less chunks, so a chunk written
  # here is byte-for-byte decodable by the Rust StepStreamReader.)
  let bound = ZSTD_compressBound(csize_t(w.buffer.len))
  var compressed = newSeq[byte](int(bound))

  let compressedSize = ZSTD_compress(
    addr compressed[0], csize_t(bound),
    addr w.buffer[0], csize_t(w.buffer.len),
    cint(ExecCompressionLevel))

  if ZSTD_isError(compressedSize) != 0:
    return err("zstd compress failed: " & $ZSTD_getErrorName(compressedSize))

  let chunkStart = w.dataOffset

  # The chunk's bytes, then its offset in the companion index, then ONE
  # publish: every block written since the last seal (the chunk, its mapping,
  # the index, interning records), then the root entries that publish their
  # sizes (`ctfs-container.md` §6, "Durability", rule 2). A follow reader that
  # sees N index entries can assume chunks 0..N-1 are on disk.
  let datRes = ctfs.writeToFile(w.dataFile,
      compressed.toOpenArray(0, int(compressedSize) - 1))
  if datRes.isErr:
    return err("failed to write compressed chunk: " & datRes.unsafeError)

  var offBytes: array[8, byte]
  let offLE = toBytesLE(chunkStart)
  for i in 0 ..< 8:
    offBytes[i] = offLE[i]
  let idxRes = ctfs.writeToFile(w.indexFile, offBytes)
  if idxRes.isErr:
    return err("failed to write offset to idx: " & idxRes.unsafeError)
  ctfs.syncEntry(w.indexFile)

  w.dataOffset += uint64(compressedSize)
  w.eventCount = 0
  w.buffer.setLen(0)
  ok()

proc varintLen(v: uint64): int {.inline.} =
  ## Bytes an unsigned LEB128 varint of `v` takes.
  if v == 0: 1 else: (64 - countLeadingZeroBits(v) + 6) div 7

proc zigzag(d: int64): uint64 {.inline.} =
  cast[uint64](d shl 1) xor cast[uint64](ashr(d, 63))

proc writeEvent*(ctfs: var Ctfs, w: var ExecStreamWriter,
    event: StepEvent): Result[void, string] =
  ## Write a step event to the execution stream.
  ##
  ## A position event (`AbsoluteStep`, `DeltaStep` or `DeltaColumn`) is
  ## resolved to its position — a delta relative to the last position written
  ## — and then RE-ENCODED by the normative rule of `trace-events.md`
  ## §"Encoding Rules", so two writers given one recording write the same
  ## bytes:
  ##
  ## 1. the first position record of each chunk is an `AbsoluteStep`, whatever
  ##    records precede it in the chunk;
  ## 2. otherwise a delta when the varint of `zigzag(p - cursor)` is strictly
  ##    shorter than the varint of `p` — a `DeltaColumn` when the caller
  ##    registered a column step, a `DeltaStep` otherwise;
  ## 3. otherwise an `AbsoluteStep` (a tie goes to the absolute).
  ##
  ## Every other record is written as given and leaves the cursor alone.
  if w.eventCount == 0:
    w.chunkHasCursor = false

  var isPosition = true
  var pos: uint64
  var column = false
  case event.kind
  of sekAbsoluteStep:
    pos = event.globalLineIndex
  of sekDeltaStep, sekDeltaColumn:
    if not w.hasPosition:
      return err("a " & (if event.kind == sekDeltaStep: "DeltaStep" else:
        "DeltaColumn") & " was given before any position was written to " &
        "steps.dat, so it has nothing to be relative to")
    let d = if event.kind == sekDeltaStep: event.lineDelta else: event.columnDelta
    let p = int64(w.lastGlobalLineIndex) + d
    if p < 0:
      return err("a step delta of " & $d & " from position " &
        $w.lastGlobalLineIndex & " is a negative position")
    pos = uint64(p)
    column = event.kind == sekDeltaColumn
  else:
    isPosition = false

  if isPosition:
    # Encoded straight into the chunk buffer: this is the per-step hot path.
    var useAbsolute = true
    var d: int64 = 0
    if w.chunkHasCursor:
      d = int64(pos) - int64(w.lastGlobalLineIndex)
      useAbsolute = varintLen(pos) <= varintLen(zigzag(d))
    if useAbsolute:
      w.buffer.add(TagAbsoluteStep)
      encodeVarint(pos, w.buffer)
    else:
      w.buffer.add(if column: TagDeltaColumn else: TagDeltaStep)
      encodeVarint(zigzag(d), w.buffer)
    w.lastGlobalLineIndex = pos
    w.hasPosition = true
    w.chunkHasCursor = true
  else:
    encodeStepEvent(event, w.buffer)

  w.eventCount += 1
  w.totalEvents += 1

  if w.eventCount >= w.chunkSize:
    ?ctfs.flushChunk(w)

  ok()

proc flush*(ctfs: var Ctfs, w: var ExecStreamWriter): Result[void, string] =
  ## Flush any remaining buffered events as a partial final chunk.
  ## Must be called before serializing the CTFS.
  ##
  ## SPEC layout: ``steps.idx`` carries NO ``total_events`` trailer — the
  ## record count is recoverable from the chunk offsets plus the last chunk's
  ## decoded record count (all chunks but the last hold exactly ``chunk_size``
  ## records).  This matches the Rust ``step_stream`` writer, whose ``steps.idx``
  ## is exactly ``[chunk_size: u32][offset_0: u64]...``.
  ?ctfs.flushChunk(w)
  ok()

proc totalEvents*(w: ExecStreamWriter): uint64 = w.totalEvents

# ---------------------------------------------------------------------------
# Reader
# ---------------------------------------------------------------------------

proc parseStepsIndex*(idx: openArray[byte], dataLen: int,
    stored: bool): Result[StepsIndex, ExecChunkError] =
  ## Parse ``steps.idx`` (``[chunk_size: u32][offset_0: u64]...``) for a
  ## ``steps.dat`` of ``dataLen`` bytes, checking every field before anything
  ## is sized from it: ``chunk_size`` is 1 to `MaxExecChunkRecords`; no
  ## offset is past the end of ``steps.dat`` or before the one before it, so
  ## every offset converts to an ``int``; and every chunk but the last is long
  ## enough to hold ``chunk_size`` records — as its content when the chunks
  ## are ``stored`` as their content, as a zstd frame (`MaxZstdExpansion`)
  ## otherwise — so the record count the index implies (`totalEvents`) is
  ## bounded by the bytes behind it.
  if idx.len < 4:
    return err(chunkErr(eckMalformed,
      "steps.idx too small for chunk_size header"))
  let chunkSize = uint32(idx[0]) or (uint32(idx[1]) shl 8) or
    (uint32(idx[2]) shl 16) or (uint32(idx[3]) shl 24)
  if chunkSize == 0:
    return err(chunkErr(eckMalformed, "chunkSize in steps.idx is 0"))
  if chunkSize > uint32(MaxExecChunkRecords):
    return err(chunkErr(eckTooLarge, "steps.idx declares a chunk_size of " &
      $chunkSize & " records, above this reader's limit of " &
      $MaxExecChunkRecords & " (MaxExecChunkRecords)"))
  if (idx.len - 4) mod 8 != 0:
    return err(chunkErr(eckMalformed,
      "steps.idx has trailing bytes in offset region"))
  # The fewest bytes a chunk of `chunkSize` records takes in steps.dat.
  let minContent = uint64(chunkSize) * MinStepRecordBytes
  let minChunk =
    if stored: minContent
    else: (minContent + MaxZstdExpansion - 1) div MaxZstdExpansion
  let numChunks = (idx.len - 4) div 8
  var offsets = newSeqUninit[uint64](numChunks)  # every entry written below
  for i in 0 ..< numChunks:
    var v = 0'u64
    for j in 0 ..< 8:
      v = v or (uint64(idx[4 + i * 8 + j]) shl (8 * j))
    if v > uint64(dataLen):
      return err(chunkErr(eckOutOfBounds, "steps.idx: chunk " & $i &
        " starts at offset " & $v & ", past the " & $dataLen &
        " bytes of steps.dat"))
    if i > 0:
      if v < offsets[i - 1]:
        return err(chunkErr(eckOutOfBounds, "steps.idx: chunk " & $i &
          " starts at offset " & $v & ", before chunk " & $(i - 1) &
          " at " & $offsets[i - 1]))
      if v - offsets[i - 1] < minChunk:
        return err(chunkErr(eckOutOfBounds, "steps.idx: chunk " & $(i - 1) &
          " is " & $(v - offsets[i - 1]) & " bytes, too few to hold the " &
          $chunkSize & " records its chunk_size says every chunk but the " &
          "last holds"))
    offsets[i] = v
  ok(StepsIndex(chunkSize: chunkSize, offsets: move offsets))

proc chunkContentLen*(chunk: openArray[byte], stored: bool,
    chunkIdx: int): Result[int, ExecChunkError] =
  ## How many bytes chunk ``chunkIdx``'s content takes, checked before
  ## anything is allocated for it. A chunk ``stored`` as its content (a
  ## compact container) is its own length. Otherwise ``chunk`` is a zstd
  ## frame, which must declare its content size (`internal-files.md`
  ## §"Chunking and compression of the runtime streams"); the declaration is
  ## refused above `MaxExecChunkContentBytes`, and above `MaxZstdExpansion`
  ## times the frame's own bytes, which no zstd frame inflates to.
  if chunk.len == 0:
    return err(chunkErr(eckMalformed,
      "steps.dat chunk " & $chunkIdx & " has zero compressed size"))
  if stored:
    if chunk.len > MaxExecChunkContentBytes:
      return err(chunkErr(eckTooLarge, "steps.dat chunk " & $chunkIdx &
        " stores " & $chunk.len & " bytes of content, above this reader's " &
        "limit of " & $MaxExecChunkContentBytes &
        " (MaxExecChunkContentBytes)"))
    return ok(chunk.len)
  let declared = uint64(ZSTD_getFrameContentSize(unsafeAddr chunk[0],
    csize_t(chunk.len)))
  if declared == uint64(ZSTD_CONTENTSIZE_UNKNOWN) or
      declared == uint64(ZSTD_CONTENTSIZE_ERROR):
    return err(chunkErr(eckMalformed,
      "cannot determine decompressed size for steps.dat chunk " & $chunkIdx))
  if declared > uint64(MaxExecChunkContentBytes):
    return err(chunkErr(eckTooLarge, "steps.dat chunk " & $chunkIdx &
      " declares " & $declared & " bytes of content, above this reader's " &
      "limit of " & $MaxExecChunkContentBytes & " (MaxExecChunkContentBytes)"))
  if (declared + MaxZstdExpansion - 1) div MaxZstdExpansion > uint64(chunk.len):
    return err(chunkErr(eckOutOfBounds, "steps.dat chunk " & $chunkIdx &
      " declares " & $declared & " bytes of content, more than its " &
      $chunk.len & " bytes can inflate to (" & $MaxZstdExpansion &
      " times their size)"))
  ok(int(declared))

proc overfullChunk(chunkIdx: int, chunkSize: uint32): ExecChunkError {.noinline.} =
  ## The refusal of chunk ``chunkIdx`` once it is found to hold a record past
  ## its ``chunkSize``-th.
  chunkErr(eckOutOfBounds, "steps.dat chunk " & $chunkIdx &
    " holds more than the " & $chunkSize & " records chunk_size allows")

proc tooManyReloadChanges(chunkIdx: int): ExecChunkError {.noinline.} =
  ## The refusal of chunk ``chunkIdx`` once its SourceReload records are
  ## found to list more changed files than `MaxSourceReloadChanges`.
  chunkErr(eckTooLarge, "steps.dat chunk " & $chunkIdx &
    "'s SourceReload records list more than " & $MaxSourceReloadChanges &
    " changed files (MaxSourceReloadChanges)")

proc countSpecChunkRecords(raw: openArray[byte], chunkIdx: int,
    chunkSize: uint32, allowSourceReload: bool): Result[int, ExecChunkError] =
  var pos = 0
  var count = 0
  var decoded = 0
  var reloadChanges = 0
  while pos < raw.len:
    if decoded >= int(chunkSize):
      return err(overfullChunk(chunkIdx, chunkSize))
    inc decoded
    let ev = decodeStepEvent(raw, pos, allowSourceReload)
    if ev.isErr:
      return err(chunkErr(eckMalformed,
        "failed to count records in last step chunk: " & ev.unsafeError))
    if ev.unsafeGet().kind == sekSourceReload:
      reloadChanges += ev.unsafeGet().changed.len
      if reloadChanges > MaxSourceReloadChanges:
        return err(tooManyReloadChanges(chunkIdx))
    # FALSIFIER (``gdh2FalsifyUncountedMarker``,
    # gdh2_reload_marker_round_trips): treat the reload marker as "not a
    # record" while still consuming its bytes.  This is the SHORTER,
    # PLAUSIBLE step stream the strict-rejection contract exists to
    # prevent — no error, no diagnostic, just a total that disagrees with
    # the value stream's.  It is here to prove the gate's count
    # comparison has teeth: the naive skip arm cascades into a different
    # tag error and never reaches it.
    when gdh2Arm(gdh2FalsifyUncountedMarker):
      if ev.get().kind != sekSourceReload:
        inc count
    else:
      inc count
  ok(count)

proc decodeSpecChunkRecordCount(chunk: openArray[byte], chunkIdx: int,
    chunkSize: uint32, allowSourceReload: bool,
    stored: bool): Result[int, ExecChunkError] =
  ## Count a SPEC-layout chunk's (header-less payload) records by decoding
  ## forward to the end of the chunk, decompressing it first unless it is
  ## ``stored`` as its content (a compact container, `ctfs-container.md`
  ## §1f).  Used to recover the last chunk's record count (the SPEC
  ## ``steps.idx`` carries no ``total_events``), mirroring the Rust
  ## ``StepStreamReader::open`` logic. The content is sized by
  ## `chunkContentLen`, and a chunk holding more than ``chunkSize`` records
  ## is refused.
  let contentLen = ? chunkContentLen(chunk, stored, chunkIdx)
  if stored:
    return countSpecChunkRecords(chunk, chunkIdx, chunkSize, allowSourceReload)
  var raw = newSeqUninit[byte](contentLen)  # written by the inflate
  let decompSize = zstdDecompressShared(
    if raw.len > 0: addr raw[0] else: nil, csize_t(contentLen),
    unsafeAddr chunk[0], csize_t(chunk.len))
  if ZSTD_isError(decompSize) != 0:
    return err(chunkErr(eckMalformed,
      "zstd decompress failed for last step chunk: " &
      $ZSTD_getErrorName(decompSize)))
  raw.setLen(int(decompSize))
  countSpecChunkRecords(raw, chunkIdx, chunkSize, allowSourceReload)

proc lastChunkRecords(data: MemberView, offsets: openArray[uint64],
    chunkSize: uint32, stored, allowSourceReload: bool,
    scratch: var seq[byte]): Result[int, string] =
  ## How many records the last chunk ``offsets`` names holds, decoding it.
  ## The offsets have been checked by `parseStepsIndex`.
  let last = offsets.len - 1
  let startOff = int(offsets[last])
  let endOff = ? chunkEnd(data, offsets, last, stored, scratch)
  if startOff > endOff or endOff > data.len:
    return err("last chunk offset past end of steps.dat")
  var count = 0
  data.ensureLoaded(startOff, endOff - startOff)
  data.withSpan(startOff, endOff - startOff, scratch, frame):
    let counted = decodeSpecChunkRecordCount(frame, last, chunkSize,
      allowSourceReload, stored)
    if counted.isErr:
      return err($counted.error)
    count = counted.unsafeGet()
  ok(count)

proc totalRecords(lastChunk: int, chunkSize: uint32,
    lastCount: int): Result[uint64, string] =
  ## The record count of a stream whose chunks before ``lastChunk`` hold
  ## ``chunkSize`` records each and whose last holds ``lastCount``, refused
  ## when it does not fit an ``int``, which its readers index it with.
  if uint64(lastChunk) > (uint64(high(int)) - uint64(lastCount)) div
      uint64(chunkSize):
    return err($chunkErr(eckTooLarge, "steps.idx: " & $lastChunk &
      " chunks of " & $chunkSize & " records are more records than " &
      "this reader can address"))
  ok(uint64(lastChunk) * uint64(chunkSize) + uint64(lastCount))

proc openExecStream(datData: sink MemberView, idxData: seq[byte],
    stored: bool, cacheBytes: uint64,
    allowSourceReload: bool): Result[ExecStreamReader, string] =
  ## The reader of a `steps.dat` (held in place) and its parsed `steps.idx`.
  let parsed = parseStepsIndex(idxData, datData.len, stored)
  if parsed.isErr:
    return err($parsed.error)
  var index = parsed.get()

  # Recover total_events: all chunks but the last hold exactly chunk_size
  # records; the last holds whatever decodes out of it (Rust parity).
  var totalEvents = 0'u64
  if index.offsets.len > 0:
    var frameScratch: seq[byte]
    let lastCount = ? lastChunkRecords(datData, index.offsets,
      index.chunkSize, stored, allowSourceReload, frameScratch)
    totalEvents = ? totalRecords(index.offsets.len - 1, index.chunkSize,
      lastCount)

  # Sized before `offsets` is handed to the reader: a field initialiser that
  # reads `offsets` after the one that takes it may see it moved out, and a
  # cache sized for no chunks misses on every read.
  var cache = initChunkCache[ExecChunkMeta](index.offsets.len, cacheBytes)
  ok(ExecStreamReader(
    data: move datData,
    chunkSize: index.chunkSize,
    offsets: move index.offsets,
    totalEventsVal: totalEvents,
    cache: move cache,
    allowSourceReload: allowSourceReload,
    stored: stored,
  ))

proc initExecStreamReader*(ctfsBytes: openArray[byte],
    blockSize: int = 4096,
    maxEntries: int = 170,
    cacheBytes: uint64 = DefaultStreamChunkCacheBytes,
    allowSourceReload: bool = false): Result[ExecStreamReader, string] =
  ## Read an execution stream from CTFS bytes.
  ##
  ## `steps.idx` is ``[chunk_size: u32][offset_0: u64]...`` and each chunk's
  ## uncompressed payload is header-less.
  var datRes = readInternalFile(ctfsBytes, "steps.dat",
      uint32(blockSize), uint32(maxEntries))
  if datRes.isErr:
    return err("failed to read steps.dat: " & datRes.unsafeError)
  let idxRes = readInternalFile(ctfsBytes, "steps.idx",
      uint32(blockSize), uint32(maxEntries))
  if idxRes.isErr:
    return err("failed to read steps.idx: " & idxRes.unsafeError)
  openExecStream(viewBytes(move datRes.get()), idxRes.get(),
    isCompactContainer(ctfsBytes), cacheBytes, allowSourceReload)

proc initExecStreamReader*(image: ContainerImage,
    blockSize: int = 4096,
    maxEntries: int = 170,
    cacheBytes: uint64 = DefaultStreamChunkCacheBytes,
    allowSourceReload: bool = false): Result[ExecStreamReader, string] =
  ## As above, over a container image it shares: `steps.dat` is read in place.
  var datRes = viewMember(image, "steps.dat", uint32(blockSize),
    uint32(maxEntries))
  if datRes.isErr:
    return err("failed to read steps.dat: " & datRes.unsafeError)
  let idxRes = viewMember(image, "steps.idx", uint32(blockSize),
    uint32(maxEntries))
  if idxRes.isErr:
    return err("failed to read steps.idx: " & idxRes.unsafeError)
  openExecStream(move datRes.get(), ? idxRes.get().contents(),
    isCompactContainer(image.bytes), cacheBytes, allowSourceReload)

proc refresh*(r: var ExecStreamReader, image: ContainerImage,
    blockSize: int = 4096, maxEntries: int = 170): Result[void, string] =
  ## Extend the reader by the chunks the container in `image` has published
  ## since it was opened or last refreshed (`ctfs-container.md` §6). Only the
  ## new last chunk is decoded, to count its records; every chunk already
  ## inflated stays resident. An index that does not extend the one already
  ## read is refused.
  let dat = viewMember(image, "steps.dat", uint32(blockSize), uint32(maxEntries))
  if dat.isErr:
    return err("failed to read steps.dat: " & dat.unsafeError)
  let idxView = viewMember(image, "steps.idx", uint32(blockSize),
    uint32(maxEntries))
  if idxView.isErr:
    return err("failed to read steps.idx: " & idxView.unsafeError)
  let idx = ? idxView.unsafeGet().contents()
  var data = dat.unsafeGet()
  # Checked before `checkExtends`, which converts the last offset to an int.
  let parsed = parseStepsIndex(idx, data.len, r.stored)
  if parsed.isErr:
    return err($parsed.error)
  var index = parsed.get()
  let numChunks = index.offsets.len
  ? checkExtends("steps", int(r.chunkSize), r.offsets, int(index.chunkSize),
    index.offsets, data.len)
  if numChunks != r.offsets.len:
    let lastCount = ? lastChunkRecords(data, index.offsets, index.chunkSize,
      r.stored, r.allowSourceReload, r.frameScratch)
    inc r.chunkDecompressions
    r.totalEventsVal = ? totalRecords(numChunks - 1, index.chunkSize,
      lastCount)
    r.cache.grow(numChunks)
  r.data = move data
  r.offsets = move index.offsets
  ok()

proc totalEvents*(r: ExecStreamReader): uint64 = r.totalEventsVal

proc chunkDecompressions*(r: ExecStreamReader): uint64 = r.chunkDecompressions
  ## Distinct Zstd chunk inflations performed so far (bounded-decompression
  ## probe; see the ``chunkDecompressions`` field).

proc positionRefusal(chunkIdx, i: int, what: string): string {.noinline.} =
  ## A refusal of record `i` of a steps chunk's position, for `what`.
  "steps.dat chunk " & $chunkIdx & ": record " & $i & what

proc advanceCursor(ev: StepEvent, i: int, chunkIdx: int, cursor: var uint64,
    anchored: var bool, why: var string): bool =
  ## Move a chunk's cursor past record `i`, `ev` (`trace-events.md`
  ## §"Encoding Rules", "Reading"). False, with `why` set, where the record
  ## has no position to move to. Called once per record decoded, so it builds
  ## no `Result`.
  case ev.kind
  of sekAbsoluteStep:
    cursor = ev.globalLineIndex
    anchored = true
  of sekDeltaStep, sekDeltaColumn:
    if not anchored:
      why = positionRefusal(chunkIdx, i, " is a " &
        (if ev.kind == sekDeltaStep: "DeltaStep" else: "DeltaColumn") &
        " before the chunk's first AbsoluteStep, so it has no position to " &
        "be relative to")
      return false
    let d = if ev.kind == sekDeltaStep: ev.lineDelta else: ev.columnDelta
    # In uint64, checked: the cursor is whatever an AbsoluteStep carried, so
    # it need not fit an int64, and a delta from it may leave the u64 range.
    if d >= 0:
      if uint64(d) > high(uint64) - cursor:
        why = positionRefusal(chunkIdx, i,
          " resolves past the largest position, 2^64 - 1")
        return false
      cursor += uint64(d)
    else:
      let back = uint64(-(d + 1)) + 1  # |d|, also for low(int64)
      if back > cursor:
        why = positionRefusal(chunkIdx, i, " resolves to a negative position")
        return false
      cursor -= back
  else:
    discard
  true

proc commitChunk(r: var ExecStreamReader, slot: int,
    chunkIdx: int): Result[int, string] =
  ## Make the chunk just put in ``slot`` resident, nothing of it decoded yet.
  template m: untyped = r.cache.meta(slot)
  m.nextPos = 0
  m.resolvePos = 0
  m.posRefusedAt = high(int)
  m.complete = r.cache.data(slot).len == 0

  r.cache.commit(slot, chunkIdx)
  r.heldChunk = chunkIdx + 1
  r.heldSlot = slot
  ok(slot)

proc chunkSlot(r: var ExecStreamReader,
    chunkIdx: int): Result[int, string] =
  ## Return the cache slot holding chunk ``chunkIdx``, inflating it first if it
  ## is not resident, and note it as the chunk held.
  let hit = r.cache.find(chunkIdx)
  if hit >= 0:
    r.heldChunk = chunkIdx + 1
    r.heldSlot = hit
    return ok(hit)

  if chunkIdx < 0 or chunkIdx >= r.offsets.len:
    return err("chunk index out of range: " & $chunkIdx)

  let startOff = r.offsets[chunkIdx]
  let endOff = uint64(? chunkEnd(r.data, r.offsets, chunkIdx,
    r.stored, r.frameScratch))
  if startOff > endOff or endOff > uint64(r.data.len):
    return err("chunk " & $chunkIdx & " offsets out of range")
  let compressedLen = endOff - startOff
  if compressedLen == 0:
    return err("chunk " & $chunkIdx & " has zero compressed size")
  r.data.ensureLoaded(int(startOff), int(compressedLen))
  let frame = r.data.span(int(startOff), int(compressedLen), r.frameScratch)
  # Sized and checked against the reader's limit before any slot is filled.
  let sized = chunkContentLen(frame.toOpenArray(0, int(compressedLen) - 1),
    r.stored, chunkIdx)
  if sized.isErr:
    return err($sized.error)
  let contentLen = sized.unsafeGet()
  # `acquire` may recycle the held chunk's slot, so no chunk is held until
  # one is committed: a read after a failed fill goes through the cache.
  r.heldChunk = 0

  if r.stored:
    let slot = r.cache.acquire()
    r.cache.prepare(slot, contentLen)
    copyMem(addr r.cache.data(slot)[0], frame, contentLen)
    return r.commitChunk(slot, chunkIdx)

  if contentLen == 0:
    # The writer never emits an empty chunk, so this is a malformed stream.
    # Guard it explicitly: cache slots start empty, so taking `addr data[0]`
    # below would index past the end.
    return err("chunk " & $chunkIdx & " decompresses to zero bytes")

  let slot = r.cache.acquire()
  r.cache.prepare(slot, contentLen)
  let decompSize = zstdDecompressShared(
    addr r.cache.data(slot)[0], csize_t(contentLen),
    frame, csize_t(compressedLen))

  if ZSTD_isError(decompSize) != 0:
    # Given back with its buffer dropped: however many chunks fail to
    # inflate, none keeps its buffer or adds a slot.
    r.cache.abandon(slot)
    return err("zstd decompress failed for chunk " & $chunkIdx & ": " &
      $ZSTD_getErrorName(decompSize))

  r.cache.prepare(slot, int(decompSize))
  # Account a distinct chunk inflation: we only reach here on a cache miss, so
  # each increment is a genuinely new inflation.
  r.chunkDecompressions += 1
  r.commitChunk(slot, chunkIdx)

const StartStride = 16
  ## Every how many records a chunk notes where one starts.

proc decodeNext(r: var ExecStreamReader, slot: int,
    chunkIdx: int): Result[StepEvent, string] {.inline.} =
  ## Decode the next record of the chunk in ``slot`` — record ``known`` — and
  ## note where it starts. The chunk must not be ``complete``.
  let mp = addr r.cache.meta(slot)
  template m: untyped = mp[]
  let i = m.known
  if i >= int(r.chunkSize):
    # A record past the chunk_size-th: what a read of the chunk allocates
    # per record stays bounded by chunk_size.
    return err($overfullChunk(chunkIdx, r.chunkSize))
  var pos = m.nextPos
  # Decoded into the result, which is returned as it is.
  result = decodeStepEventHot(r.cache.data(slot), pos, r.allowSourceReload)
  if result.isErr:
    return err("failed to decode event " & $i & " of chunk " & $chunkIdx &
      ": " & result.unsafeError)
  if result.unsafeGet().kind == sekSourceReload:
    # Before the record is known, so a read never collects more changed
    # files from the chunk than the limit.
    let changes = m.reloadChanges + result.unsafeGet().changed.len
    if changes > MaxSourceReloadChanges:
      return err($tooManyReloadChanges(chunkIdx))
    m.reloadChanges = changes
  if i mod StartStride == 0:
    m.starts.add(int32(m.nextPos))
  m.nextPos = pos
  m.known = i + 1
  if pos >= r.cache.data(slot).len:
    m.complete = true
    m.eventCount = uint32(m.known)

proc decodeThrough(r: var ExecStreamReader, slot: int, chunkIdx: int,
    i: int): Result[void, string] =
  ## Decode the chunk in ``slot`` until record ``i`` has been, or the chunk
  ## ends first.
  while r.cache.meta(slot).known <= i and not r.cache.meta(slot).complete:
    discard ? r.decodeNext(slot, chunkIdx)
  ok()

proc resolveThrough(r: var ExecStreamReader, slot: int, chunkIdx: int,
    i: int): Result[void, string] {.noinline.} =
  ## Resolve the positions of the chunk in ``slot`` through record ``i``, or
  ## to the first refused one: each record is decoded again from where it was
  ## noted to start, and the cursor moved past it (`advanceCursor`). Record
  ## ``i`` must have been decoded.
  let mp = addr r.cache.meta(slot)
  template m: untyped = mp[]
  if m.positions.len <= i:
    m.positions.setLenUninit(max(i + 1, min(2 * m.positions.len, m.known)))
  while m.resolved <= i and m.posRefusedAt == high(int):
    let k = m.resolved
    var pos = m.resolvePos
    # Record `k` was decoded before, so it decodes again.
    let ev = decodeStepEvent(r.cache.data(slot), pos, r.allowSourceReload)
    if advanceCursor(ev.unsafeGet(), k, chunkIdx, m.cursor, m.anchored,
        m.posRefusal):
      m.positions[k] = m.cursor
      m.resolved = k + 1
      m.resolvePos = pos
    else:
      m.posRefusedAt = k
  ok()

proc chunkRecordCount(r: var ExecStreamReader, slot: int,
    chunkIdx: int): Result[int, string] =
  ## How many records the chunk in ``slot`` holds, decoding all of them.
  ? r.decodeThrough(slot, chunkIdx, high(int) - 1)
  ok(r.cache.meta(slot).known)

proc readEvent*(r: var ExecStreamReader,
    eventIndex: uint64): Result[StepEvent, string] =
  ## Read a single event by its global index.
  ##
  ## Decodes its chunk only as far as the event: a walk in order decodes each
  ## record once, and a read of a record already passed decodes that record
  ## alone, from where it was noted to start.
  if eventIndex >= r.totalEventsVal:
    return err("event index out of range: " & $eventIndex & " >= " & $r.totalEventsVal)

  let chunkIdx = int(eventIndex div uint64(r.chunkSize))
  let eventInChunk = int(eventIndex mod uint64(r.chunkSize))

  let slot =
    if r.heldChunk == chunkIdx + 1: r.heldSlot
    else: ? r.chunkSlot(chunkIdx)
  let mp = addr r.cache.meta(slot)
  template m: untyped = mp[]
  if eventInChunk < m.known:
    # From the nearest noted start, stepping over the records between.
    var pos = int(m.starts[eventInChunk div StartStride])
    for _ in 0 ..< eventInChunk mod StartStride:
      discard decodeStepEvent(r.cache.data(slot), pos, r.allowSourceReload)
    return decodeStepEvent(r.cache.data(slot), pos, r.allowSourceReload)
  if eventInChunk > m.known:
    ? r.decodeThrough(slot, chunkIdx, eventInChunk - 1)
  if m.complete:
    return err("event " & $eventIndex & " past the end of chunk " & $chunkIdx)
  r.decodeNext(slot, chunkIdx)

proc readChunkEvents*(r: var ExecStreamReader,
    chunkIdx: int,
    output: var seq[StepEvent]): Result[uint64, string] =
  ## Decode every event of chunk ``chunkIdx`` into ``output`` (cleared
  ## first), returning the chunk's first global event index.
  ##
  ## This is the streaming counterpart to [readEvent]: it yields a whole
  ## chunk's events in order in a single pass.  Bulk readers (FFI bulk
  ## accessors, postprocess-style streamers) should walk chunks via this
  ## helper rather than looping ``readEvent``, which materialises one
  ## ``StepEvent`` per call.
  if chunkIdx < 0 or chunkIdx >= r.offsets.len:
    return err("chunk index out of range: " & $chunkIdx)

  let slot = ?r.chunkSlot(chunkIdx)

  let firstEventIdx = uint64(chunkIdx) * uint64(r.chunkSize)
  let eventCount = ? r.chunkRecordCount(slot, chunkIdx)
  output.setLen(0)
  if eventCount == 0:
    return ok(firstEventIdx)
  output = newSeqOfCap[StepEvent](eventCount)

  var pos = 0
  for i in 0 ..< eventCount:
    let evRes = decodeStepEvent(r.cache.data(slot), pos, r.allowSourceReload)
    if evRes.isErr:
      return err("failed to decode event " & $i & " while streaming chunk " &
        $chunkIdx & ": " & evRes.unsafeError)
    output.add(evRes.get())

  ok(firstEventIdx)

proc resolveChunkPositions*(events: openArray[StepEvent], chunkIdx: int,
    output: var seq[uint64]): Result[void, string] =
  ## Resolve every record of one decoded chunk to the cursor position after
  ## it, starting without a cursor (`trace-events.md` §"Encoding Rules",
  ## "Reading"). A `DeltaStep` or `DeltaColumn` before the chunk's first
  ## `AbsoluteStep` has nothing to be relative to and is refused, naming the
  ## chunk; it is never resolved against 0 or a cursor carried over from the
  ## previous chunk. A non-position record before the anchor reports 0.
  output.setLen(events.len)
  var cursor = 0'u64
  var anchored = false
  var why: string
  for i in 0 ..< events.len:
    if not advanceCursor(events[i], i, chunkIdx, cursor, anchored, why):
      return err(why)
    output[i] = cursor
  ok()

proc eventPosition*(r: var ExecStreamReader,
    eventIndex: uint64): Result[uint64, string] =
  ## The cursor position after event ``eventIndex``: `resolveChunkPositions`
  ## over its chunk, as far as the event. A position refused at or before the
  ## event (a delta before its chunk's first `AbsoluteStep`) is refused.
  if eventIndex >= r.totalEventsVal:
    return err("step " & $eventIndex & " is past the end of its exec chunk")
  let chunkIdx = int(eventIndex div uint64(r.chunkSize))
  let i = int(eventIndex mod uint64(r.chunkSize))
  let slot = ?r.chunkSlot(chunkIdx)
  template m: untyped = r.cache.meta(slot)
  if i >= m.known:
    ? r.decodeThrough(slot, chunkIdx, i)
    if i >= m.known:
      return err("step " & $eventIndex & " is past the end of its exec chunk")
  ? r.resolveThrough(slot, chunkIdx, i)
  if i >= m.posRefusedAt:
    return err(m.posRefusal)
  ok(m.positions[i])

proc chunkPositions*(r: var ExecStreamReader, chunkIdx: int,
    output: var seq[uint64]): Result[void, string] =
  ## `resolveChunkPositions` over chunk `chunkIdx`'s records, decoded in one
  ## pass over the inflated chunk rather than collected into a sequence of
  ## events first.
  if chunkIdx < 0 or chunkIdx >= r.offsets.len:
    return err("chunk index out of range: " & $chunkIdx)
  let slot = ?r.chunkSlot(chunkIdx)
  let count = ? r.chunkRecordCount(slot, chunkIdx)
  if count > 0:
    ? r.resolveThrough(slot, chunkIdx, count - 1)
  template m: untyped = r.cache.meta(slot)
  if m.posRefusedAt < count:
    output.setLen(0)
    return err(m.posRefusal)
  output.setLenUninit(count)  # every entry is written below
  for i in 0 ..< count:
    output[i] = m.positions[i]
  ok()

proc chunkIndexFor*(r: ExecStreamReader, eventIndex: uint64): int =
  ## Map a global event index to its containing chunk index.  Useful
  ## for bulk readers that walk full chunks at a time and need to
  ## compute chunk boundaries without divmod-ing in callers.
  int(eventIndex div uint64(r.chunkSize))

proc chunkCount*(r: ExecStreamReader): int =
  ## Number of compressed chunks in this exec stream.
  r.offsets.len
