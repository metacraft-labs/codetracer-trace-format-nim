{.push raises: [].}

## Native MCR shard decoder for ct-print.
##
## The CodeTracer **native recorder** (`codetracer-native-recorder/ct_recorder/
## trace_writer.nim`) writes a *multi-thread CTFS shard* with a different
## internal layout from the regular v4 multi-stream traces this repo's
## `NewTraceReader` understands. Concretely, a native bundle contains:
##
##   - `meta.dat`              — binary metadata (program / args / workdir /
##                               MCR fields: platform / tickSource /
##                               hookProfile / hookStrategies / paths).  The
##                               legacy `meta.json` sidecar is retired and is
##                               not read: an MCR container may still carry a
##                               `meta.json`, but it holds only the portable
##                               trace format's `initial_state` field, which is
##                               a different document with the same name.
##   - `tNNNNNNNNNNN`          — one per-thread event stream, each a sequence
##                               of `EventHeader (26 bytes)` + payload records,
##                               stored as a concatenation of per-chunk zstd
##                               frames (seekable-zstd; companion index
##                               `iNNNNNNNNNNN`).  Uncompressed streams are
##                               accepted too (auto-detected).
##   - `eventlog.dat` + `.idx` (a bundle carrying the retired `event_log.*`
##     words is refused by name) —
##     chunk-indexed OS-event log with structured
##                               (geid, tick, tid, kind, fd, returnValue,
##                               metadata, content) entries.
##   - `cpidx.idx` + `cpdata.bin` (optional) — checkpoint records
##
## Without this decoder, `ct-print --full` on a native bundle silently produced
## an empty document with `-1` sentinel counts (the v4 reader simply did not
## find `meta.dat` / interning tables and returned a degenerate reader).
## That violates the user's "no silent skips" rule. This module decodes the
## native layout into the same JSON document shape used by `--full`/`--events`,
## with a `thread_id` field on each event so per-thread interleaving stays
## visible in the golden snapshot.
##
## Design notes:
## * We re-implement a small CTFS reader on top of `codetracer_ctfs/container`
##   helpers (`readCtfsFromFile`, `readInternalFile`, `hasCtfsMagic`) — the
##   sibling reader in `codetracer-native-recorder/ct_replayer/trace_loader.nim`
##   is the reference implementation but lives in another repo and is not a
##   public Nim package; reimplementing here keeps ct-print's dependency
##   footprint unchanged.
## * Thread stream names are `t` + 11-zero-padded uint32 TID (see writer's
##   `threadFileName`). We enumerate the root-block file entries directly to
##   discover them — `readInternalFile` looks up by base40-encoded name, so
##   we still go through it to read the bytes once we know the names.
## * Event headers use a 26-byte little-endian record (eventType:u16,
##   size:u32, ctTid:u32, geid:u64, tick:u64). Payload bytes follow until
##   `size` is reached. We surface a synthetic `event` JSON record per
##   header — type / size / geid / tick / thread_id / payload_bytes / payload
##   length — without trying to fully decode every event-type subform (that
##   would duplicate the native replayer's domain knowledge).
## * `eventlog.dat` is decoded into structured OS-event records (one entry
##   per write/read/open/close/...) using the writer's serializer format.
## * The document is produced as a header plus a stream of events
##   (`decodeNativeDocument`, `forEachNativeEvent`), so ct-print writes it
##   through `streamed_json` without holding the tree or its rendering; the
##   decoded records are held (bounded by the container), the per-event
##   `JsonNode`s are not. `buildNativeFullDocument` is the whole tree, for
##   in-process callers, built from the same two.
## * The output document is byte-deterministic given the same input bytes:
##   thread streams are emitted in ascending CtTid order, OS events in their
##   stored order, and counts are computed up front.
## * Mutation behaviour: any byte corruption that breaks CTFS magic, the
##   meta.dat document, or an event-stream header is reported via a hard
##   `quit("ct-print: native decode failed: ...")` from the caller — this
##   module returns `Result[..., string]` and the CLI treats `isErr` as a
##   user-visible error rather than a silent fallback.

import std/[json, base64, strutils, algorithm, options, tables]
import results
import stew/endians2
import codetracer_ctfs/base40
import codetracer_ctfs/container
import codetracer_ctfs/compact
import codetracer_ctfs/types
import codetracer_ctfs/zstd_bindings
import codetracer_trace_writer/meta_dat
import codetracer_trace_writer/interning_table
import codetracer_trace_writer/streamed_json
import codetracer_trace_writer/utf8_bytes

proc readContainerImage*(filePath: string): Result[seq[byte], string] =
  ## Probes and direct-member views inspect the same reconstructed image as
  ## NewTraceReader. Offsets in a stored whole-file compressed body do not
  ## address its members, and the reconstructed copy declares that fact.
  var data = ? readCtfsFromFile(filePath)
  if data.len > 5 and data[5] == CtfsVersionV6:
    let scheme = ? readWholeFileCompression(data)
    if scheme != wfcNone:
      data = ? reconstructImage(data)
      data[V6CompressionOffset] = uint8(ord(wfcNone))
  ok(move data)

# ---------------------------------------------------------------------------
# Wire-format constants (must match the native recorder)
# ---------------------------------------------------------------------------

const
  EventLogDat* = "eventlog.dat"
  EventLogIdx* = "eventlog.idx"
    ## The OS event log's members, as the native recorder names them.
  RetiredEventLogNames* = ["event_log.dat", "event_log.idx"]
    ## The names the recorder used before its rename, which base40 cannot
    ## pack (13 characters, and an underscore).  A recording made then
    ## carries the lossy words a writer stored for them; such a bundle is
    ## refused by name, never read.
  EventLogMaxKind* = 14'u8
    ## The last kind of the event log's own table
    ## (`MCR-Event-Log-Stream.md` §2.3: 0 `elkWrite` .. 14 `elkGetrandom`).

const
  HeaderSize = 8
  ExtHeaderSize = 8
  FileEntrySize = 24  # 8 (size) + 8 (mapBlock) + 8 (encoded name)

  ## Native event header (ct_events/header.nim — EventHeaderSize = 26):
  ##   off 0..1   : eventType (u16 LE)
  ##   off 2..5   : size      (u32 LE — total bytes including header)
  ##   off 6..9   : ctTid     (u32 LE)
  ##   off 10..17 : geid      (u64 LE)
  ##   off 18..25 : tick      (u64 LE)
  EventHeaderSize* = 26

  ## OS event log magic ("EIDX") — see ct_recorder/event_log_writer.nim.
  EventLogMagic* = [byte(0x45), byte(0x49), byte(0x44), byte(0x58)]

  ## One recorded ordered atomic stored as one event (`internal-files.md`
  ## §"Ordered-atomic event (`evSyncOrderedAtomic`)"). Only a recording whose
  ## `meta.dat` declares `FlagExtMcrOrderedAtomicEvents` may hold one
  ## (`CTFS-Binary-Format.md` §2.3):
  ##   off 0..25  : header: type 141, size 64, ctTid, geid g, tick t
  ##   off 26..55 : the v2 ordered acquire's payload: address @0, 'TATO' @8,
  ##                index @12, pre-value @16, siteMeta @24
  ##   off 56..63 : the release's turn, all 64 bits
  ## It stands for exactly two events, and is never surfaced itself:
  ##   acquire = header(evSyncLockAcquireSuccess, 56, ctTid, g, t)
  ##             + payload[0..29], 'TATO' written @8
  ##   release = header(evSyncLockRelease, 46, ctTid, g+1, t+1)
  ##             + address + 'TATO' + the turn as one u64 @12
  EvSyncLockAcquireSuccess* = 1'u16
  EvSyncLockRelease* = 2'u16
  EvSyncOrderedAtomic* = 141'u16
  OrderedAtomicEventSize* = 64
  OrderedAcquirePayloadSize* = 30
  OrderedReleasePayloadSize* = 20
  OrderedAtomicTagOffset* = 8
  OrderedReleaseTurnOffset* = 12
  OrderedAtomicTurnOffset* = OrderedAcquirePayloadSize
  OrderedAtomicTag* = 0x544F4154'u32
    ## 'TATO', stored as a little-endian u32.

when EventHeaderSize + OrderedAtomicTurnOffset + 8 !=
    OrderedAtomicEventSize or 2 * EventHeaderSize +
    OrderedAcquirePayloadSize + OrderedReleasePayloadSize != 102:
  {.error: "the ordered-atomic layout: a 64-byte stored event, a 102-byte pair".}

# ---------------------------------------------------------------------------
# Small endian helpers (kept local to avoid a stew dep at the call site).
# ---------------------------------------------------------------------------

proc readU16LE(data: openArray[byte], offset: int): uint16 =
  var arr: array[2, byte]
  arr[0] = data[offset]
  arr[1] = data[offset + 1]
  fromBytesLE(uint16, arr)

proc readU32LE(data: openArray[byte], offset: int): uint32 =
  var arr: array[4, byte]
  for i in 0 ..< 4: arr[i] = data[offset + i]
  fromBytesLE(uint32, arr)

proc readU64LE(data: openArray[byte], offset: int): uint64 =
  var arr: array[8, byte]
  for i in 0 ..< 8: arr[i] = data[offset + i]
  fromBytesLE(uint64, arr)

# ---------------------------------------------------------------------------
# Detection — is this a native MCR bundle?
# ---------------------------------------------------------------------------

type
  NativeBundleInfo* = object
    blockSize*: uint32
    maxRoot*: uint32
    metaDat*: seq[byte]
      ## Binary `meta.dat` bytes — the bundle's metadata document.
    threadStreams*: seq[(uint32, string)]  # (ctTid, encodedName-string)
    hasEventLog*: bool
    hasCheckpointIndex*: bool

proc isThreadStreamName(name: string): bool =
  ## Thread stream names are `t` followed by 1+ digits.
  if name.len < 2 or name[0] != 't':
    return false
  for i in 1 ..< name.len:
    if name[i] < '0' or name[i] > '9':
      return false
  true

proc parseTidFromName(name: string): uint32 =
  var v: uint32 = 0
  for i in 1 ..< name.len:
    v = v * 10 + uint32(ord(name[i]) - ord('0'))
  v

proc probeContainerLayout*(data: openArray[byte]): Result[NativeBundleInfo, string] =
  ## Inspect a readable CTFS directory to choose a decoder. Finding native
  ## stream names does not claim that the native decoder reads this version;
  ## detectNativeBundle keeps that decoder's independent version guard.
  if data.len < HeaderSize + ExtHeaderSize:
    return err("file too small to be a CTFS container")
  if not hasCtfsMagic(data):
    return err("invalid CTFS magic")
  ? checkReadableContainer(data)

  let compact = isCompactContainer(data)
  let blockSize = if compact: 0'u32 else: readU32LE(data, 8)
  # A declared `0` is the auto-filled root (`ctfs-container.md` §1,
  # "Auto-fill"), not a nonsensical header.
  let maxRoot = if compact: 0'u32 else: headerRootEntryCount(data)
  if not compact and (blockSize == 0 or maxRoot == 0 or
      not rootDirectoryFits(data)):
    return err(
      "nonsensical CTFS root header (blockSize=" & $blockSize &
      " maxRoot=" & $maxRoot & ")")

  var info = NativeBundleInfo(blockSize: blockSize, maxRoot: maxRoot)

  # Pull the metadata document.  `meta.dat` is the only one read: a native
  # bundle may also carry a `meta.json`, but that is the portable trace
  # format's `initial_state` document, NOT metadata — reading it here would
  # yield an empty program and no args.
  let metaDatR = readInternalFile(data, "meta.dat", blockSize, maxRoot)
  if metaDatR.isErr:
    return err("meta.dat missing: " & metaDatR.error)
  info.metaDat = metaDatR.get()

  # The native stream names discriminate the layouts, independently of the
  # container profile. Compact containers have a directory instead of a root
  # block; full containers start their entries after their version's header.
  var names: seq[uint64]
  if compact:
    let directory = ? readCompactDirectory(data)
    for entry in directory.entries:
      names.add(entry.encodedName)
  else:
    for i in 0 ..< int(maxRoot):
      let off = containerHeaderSize(data) + i * FileEntrySize
      if off + FileEntrySize > data.len:
        break
      names.add(readU64LE(data, off + 16))
  for nameVal in names:
    if nameVal == 0:
      continue
    let name = base40Decode(nameVal)
    if isThreadStreamName(name):
      info.threadStreams.add((parseTidFromName(name), name))
    elif nameVal == base40Encode(EventLogDat) or
        nameVal == base40Encode(EventLogIdx):
      info.hasEventLog = true
    elif nameVal == base40Encode(RetiredEventLogNames[0]) or
        nameVal == base40Encode(RetiredEventLogNames[1]):
      let retired =
        if nameVal == base40Encode(RetiredEventLogNames[0]): RetiredEventLogNames[0]
        else: RetiredEventLogNames[1]
      return err("this recording stores its event log as `" & retired &
        "`, a name CTFS cannot address (more than 12 characters, and `_`); " &
        "the event log is read as `" & EventLogDat & "` / `" & EventLogIdx &
        "` only: re-record the trace")
    elif nameVal == base40Encode("cpidx.idx"):
      info.hasCheckpointIndex = true

  # The interning tables are carried all four or none (`internal-files.md`
  # "Interning Tables"); `paths.dat` is read below only when the set is whole.
  let partialSet = interningSetRefusal(data, maxRoot)
  if partialSet.len > 0:
    return err(partialSet)

  # Sort thread streams by ctTid for deterministic output.
  info.threadStreams.sort(proc(a, b: (uint32, string)): int =
    cmp(a[0], b[0]))

  ok(info)

proc detectNativeBundle*(data: openArray[byte]): Result[NativeBundleInfo, string] =
  ## The native event decoder implements version 5 only. The CLI's generic
  ## directory probe must not impose this limit on split-stream recordings.
  if data.len >= HeaderSize + ExtHeaderSize and hasCtfsMagic(data):
    let versionErr = ctfsVersionError(data)
    if versionErr.len > 0:
      return err(versionErr)
  probeContainerLayout(data)

proc isNativeBundle*(data: openArray[byte]): bool =
  ## True when the container carries per-thread `tNNN` streams, which is
  ## what distinguishes a native MCR shard from the v4 multi-stream layout
  ## (that one splits by kind: steps.dat / calls.dat / values.dat /
  ## events.dat).  Both carry `meta.dat`, so the metadata document does not
  ## discriminate.
  let infoR = detectNativeBundle(data)
  if infoR.isErr:
    return false
  let info = infoR.get()
  # A `tNNN` per-thread stream is the discriminator: the v4 multi-stream
  # layout never has one (it splits by kind: steps.dat / calls.dat /
  # values.dat / events.dat), so a container carrying at least one `tNNN` is
  # an MCR bundle and nothing else is.
  info.threadStreams.len > 0

# ---------------------------------------------------------------------------
# Per-thread event stream decoding
# ---------------------------------------------------------------------------

type
  NativeEvent* = object
    threadId*: uint32
    eventType*: uint16
    size*: uint32
    ctTid*: uint32
    geid*: uint64
    tick*: uint64
    payload*: seq[byte]   ## bytes after the 26-byte header (size - 26)
    streamOffset*: int    ## byte offset into the per-thread stream

proc decompressZstdFrame(raw: openArray[byte]): Result[seq[byte], string] =
  ## Decompress a per-thread stream that is a CONCATENATION of zstd frames.
  ##
  ## A `tNNN` stream is seekable-zstd: `[zstd(chunk_0)][zstd(chunk_1)]...`,
  ## each chunk holding `ThreadStreamChunkSize` (256) whole event records
  ## (`internal-files.md` §"Per-file thread streams (MCR recorder) are
  ## seekable-zstd").  A single `ZSTD_decompress` over the whole buffer is not
  ## enough: `ZSTD_getFrameContentSize` reports only the FIRST frame's decoded
  ## size, so a multi-chunk stream would fail with `dstSize_tooSmall`.  We
  ## therefore walk frame by frame with `ZSTD_findFrameCompressedSize` and
  ## concatenate.  Records never straddle a chunk boundary, so the
  ## concatenation is a valid `EventHeader.size`-walkable record stream.
  if raw.len == 0:
    var empty: seq[byte] = @[]
    return ok(empty)
  var decoded: seq[byte] = @[]
  var pos = 0
  while pos < raw.len:
    let srcPtr = unsafeAddr raw[pos]
    let remaining = csize_t(raw.len - pos)
    let frameSize = ZSTD_findFrameCompressedSize(srcPtr, remaining)
    if ZSTD_isError(frameSize) != 0:
      return err("zstd: frame at offset " & $pos & " is invalid: " &
                 $ZSTD_getErrorName(frameSize))
    if frameSize == 0.csize_t or int(frameSize) > raw.len - pos:
      return err("zstd: nonsensical frame size " & $frameSize &
                 " at offset " & $pos)
    let cs = ZSTD_getFrameContentSize(srcPtr, csize_t(frameSize))
    var dstSize: int
    if cs == ZSTD_CONTENTSIZE_ERROR:
      return err("zstd: not a valid frame at offset " & $pos)
    elif cs == ZSTD_CONTENTSIZE_UNKNOWN:
      dstSize = int(frameSize) * 16
      if dstSize < 4096: dstSize = 4096
    else:
      dstSize = int(cs)
    var dst = newSeq[byte](dstSize)
    if dstSize > 0:
      let n = ZSTD_decompress(addr dst[0], csize_t(dstSize),
                              srcPtr, csize_t(frameSize))
      if ZSTD_isError(n) != 0:
        return err("zstd decompress failed at offset " & $pos & ": " &
                   $ZSTD_getErrorName(n))
      dst.setLen(int(n))
      decoded.add(dst)
    pos += int(frameSize)
  ok(decoded)

proc readThreadStream(data: openArray[byte], blockSize, maxRoot: uint32,
                      streamName: string): Result[seq[byte], string] =
  ## Read bytes for a single per-thread stream and zstd-decompress if needed.
  let r = readInternalFile(data, streamName, blockSize, maxRoot)
  if r.isErr:
    return err("thread stream `" & streamName & "` read failed: " & r.error)
  let raw = r.get()
  if raw.len >= 4:
    # zstd frame magic 0xFD2FB528 LE
    if raw[0] == 0x28'u8 and raw[1] == 0xB5'u8 and raw[2] == 0x2F'u8 and
        raw[3] == 0xFD'u8:
      let dec = decompressZstdFrame(raw)
      if dec.isErr:
        return err("thread stream `" & streamName & "` " & dec.error)
      return ok(dec.get())
  ok(raw)

proc expandOrderedAtomic(threadId: uint32, stream: openArray[byte], pos: int,
                         ctTid: uint32, geid, tick: uint64):
    array[2, NativeEvent] =
  ## The acquire and the release the `evSyncOrderedAtomic` stored at
  ## `stream[pos]` stands for, byte for byte as
  ## `internal-files.md` §"Ordered-atomic event (`evSyncOrderedAtomic`)"
  ## gives them. The stored tag bytes (payload @8)
  ## are not read: the tag is written. The halves'
  ## geid and tick add one with u64 wrap-around.
  let p = pos + EventHeaderSize
  var acquire = newSeq[byte](OrderedAcquirePayloadSize)
  for i in 0 ..< OrderedAcquirePayloadSize:
    acquire[i] = stream[p + i]
  var release = newSeq[byte](OrderedReleasePayloadSize)
  for i in 0 ..< 8:   # the operand address, then the turn
    release[i] = stream[p + i]
    release[OrderedReleaseTurnOffset + i] =
      stream[p + OrderedAtomicTurnOffset + i]
  let tag = toBytesLE(OrderedAtomicTag)
  for i in 0 ..< tag.len:
    acquire[OrderedAtomicTagOffset + i] = tag[i]
    release[OrderedAtomicTagOffset + i] = tag[i]
  [NativeEvent(threadId: threadId, eventType: EvSyncLockAcquireSuccess,
     size: uint32(EventHeaderSize + OrderedAcquirePayloadSize),
     ctTid: ctTid, geid: geid, tick: tick, payload: acquire,
     streamOffset: pos),
   NativeEvent(threadId: threadId, eventType: EvSyncLockRelease,
     size: uint32(EventHeaderSize + OrderedReleasePayloadSize),
     ctTid: ctTid, geid: geid + 1'u64, tick: tick + 1'u64, payload: release,
     streamOffset: pos)]

proc decodeThreadEvents(threadId: uint32, stream: seq[byte],
                        orderedAtomicDeclared: bool):
    Result[seq[NativeEvent], string] =
  ## Walk a per-thread stream, slicing on the size field of each event header.
  ## Any header whose `size` would overrun the buffer is treated as a hard
  ## decode error — we never silently skip past corrupt regions.
  ##
  ## An `evSyncOrderedAtomic` (type 141) is expanded into the acquire and the
  ## release it stands for; both halves keep the stored event's
  ## `streamOffset`. It is refused, naming it, when the recording's
  ## `meta.dat` does not declare `FlagExtMcrOrderedAtomicEvents`
  ## (`orderedAtomicDeclared`), and when its size is not 64.
  # Count first, so the records are allocated once at their final size: a
  # seq grown by doubling holds up to three times its contents while it
  # reallocates, which on a large bundle is most of the decoder's peak.
  var total = 0
  var probe = 0
  while probe + EventHeaderSize <= stream.len:
    let size = int(readU32LE(stream, probe + 2))
    if size < EventHeaderSize:
      break
    inc total
    if readU16LE(stream, probe) == EvSyncOrderedAtomic:
      inc total
    probe += size
  var events = newSeqOfCap[NativeEvent](total)
  var pos = 0
  while pos < stream.len:
    if pos + EventHeaderSize > stream.len:
      return err(
        "thread " & $threadId &
        ": truncated event header at offset " & $pos &
        " (need " & $EventHeaderSize & " bytes, have " &
        $(stream.len - pos) & ")")
    let etype = readU16LE(stream, pos)
    let size = readU32LE(stream, pos + 2)
    if size < uint32(EventHeaderSize):
      return err(
        "thread " & $threadId & ": event size " & $size &
        " < EventHeaderSize at offset " & $pos)
    if etype == EvSyncOrderedAtomic:
      if not orderedAtomicDeclared:
        return err(
          "thread " & $threadId & ": evSyncOrderedAtomic (event type " &
          $EvSyncOrderedAtomic & ") at offset " & $pos & " in a recording " &
          "whose meta.dat does not declare flags_ext bit 1 " &
          "(FlagExtMcrOrderedAtomicEvents, 0x00000002)")
      if size != uint32(OrderedAtomicEventSize):
        return err(
          "thread " & $threadId & ": evSyncOrderedAtomic (event type " &
          $EvSyncOrderedAtomic & ") of size " & $size & " at offset " & $pos &
          ", not " & $OrderedAtomicEventSize)
    if pos + int(size) > stream.len:
      return err(
        "thread " & $threadId & ": event size " & $size &
        " overruns stream end at offset " & $pos &
        " (stream len " & $stream.len & ")")
    let ctTid = readU32LE(stream, pos + 6)
    let geid = readU64LE(stream, pos + 10)
    let tick = readU64LE(stream, pos + 18)
    if etype == EvSyncOrderedAtomic:
      for half in expandOrderedAtomic(threadId, stream, pos, ctTid, geid, tick):
        events.add(half)
      pos += int(size)
      continue
    var payload: seq[byte] = @[]
    let payloadLen = int(size) - EventHeaderSize
    if payloadLen > 0:
      payload = newSeq[byte](payloadLen)
      for i in 0 ..< payloadLen:
        payload[i] = stream[pos + EventHeaderSize + i]
    events.add(NativeEvent(
      threadId: threadId,
      eventType: etype,
      size: size,
      ctTid: ctTid,
      geid: geid,
      tick: tick,
      payload: payload,
      streamOffset: pos,
    ))
    pos += int(size)
  ok(events)

# ---------------------------------------------------------------------------
# Event-type name table — kept here so we don't drag a dep on `ct_events`.
# Mirrors codetracer-native-recorder/ct_events/event_types.nim. Unknown
# values surface as the integer string so corrupted streams stay diff-stable.
# ---------------------------------------------------------------------------

proc nativeEventTypeName*(et: uint16): string =
  case et
  of 0: "evSyncLockAcquireBegin"
  of 1: "evSyncLockAcquireSuccess"
  of 2: "evSyncLockRelease"
  of 3: "evSyncCvWaitBegin"
  of 4: "evSyncCvWaitEnd"
  of 5: "evSyncCvSignal"
  of 6: "evSyncCvBroadcast"
  of 7: "evSyncSemWaitBegin"
  of 8: "evSyncSemWaitEnd"
  of 9: "evSyncSemPost"
  of 10: "evSyncEventWaitBegin"
  of 11: "evSyncEventWaitEnd"
  of 12: "evSyncEventSet"
  of 13: "evSyncEventReset"
  of 14: "evSyncAtomicRmw"
  of 15: "evSyncAtomicFence"
  of 16: "evSyncAtomicLoadAcquire"
  of 17: "evSyncAtomicStoreRelease"
  of 18: "evOsSyscall"
  of 19: "evOsRead"
  of 20: "evOsWrite"
  of 21: "evOsOpen"
  of 22: "evOsClose"
  of 23: "evOsMmap"
  of 24: "evOsPoll"
  of 25: "evOsSelect"
  of 26: "evOsSocket"
  of 27: "evOsConnect"
  of 28: "evOsAccept"
  of 29: "evOsSend"
  of 30: "evOsRecv"
  of 31: "evTimeClockGettime"
  of 32: "evTimeGettimeofday"
  of 33: "evRandGetrandom"
  of 34: "evRandGetentropy"
  of 35: "evThreadStart"
  of 36: "evThreadEnd"
  of 37: "evThreadJoin"
  of 38: "evCheckpointPeriodic"
  of 39: "evCheckpointCrash"
  of 40: "evCheckpointUser"
  of 41: "evProcessFork"
  of 42: "evProcessExec"
  of 43: "evData"
  of 44: "evRegisterSnapshot"
  of 45: "evOsLoadLibrary"
  of 46: "evOsGetCurrentProcessor"
  of 47: "evSyncTryLockAcquire"
  of 48: "evOsCreateEvent"
  of 49: "evOsCreateFileMapping"
  of 50: "evVerifyArgHash"
  of 51: "evVerifyMemHash"
  of 52: "evVerifyRegSnapshot"
  of 53: "evOsWait"
  of 54: "evOsSleep"
  of 55: "evOsIocp"
  of 56: "evOsGetAffinity"
  of 60: "evGfxGeneric"
  of 61: "evGfxDrawCall"
  of 62: "evGfxPresent"
  of 63: "evGfxResourceCreate"
  of 64: "evGfxDataUpload"
  of 70: "evVkGeneric"
  of 71: "evVkDraw"
  of 72: "evVkPresent"
  of 73: "evVkResourceCreate"
  of 74: "evVkDataUpload"
  of 80: "evTraceContextSpanStart"
  of 81: "evTraceContextSpanEnd"
  of 90: "evReplayBlockForever"
  of 141: "evSyncOrderedAtomic"
  else: "ev_unknown_" & $et

# ---------------------------------------------------------------------------
# eventlog.dat / .idx decoding
# ---------------------------------------------------------------------------

type
  OsEventLogEntry* = object
    geid*: uint64
    tick*: uint64
    tid*: uint32
    kind*: uint8
    fd*: int32
    returnValue*: int64
    metadata*: string
    content*: seq[byte]

proc osEventKindName*(k: uint8): string =
  case k
  of 0: "elkWrite"
  of 1: "elkWriteFile"
  of 2: "elkRead"
  of 3: "elkReadFile"
  of 4: "elkOpen"
  of 5: "elkClose"
  of 6: "elkMmap"
  of 7: "elkSocket"
  of 8: "elkConnect"
  of 9: "elkAccept"
  of 10: "elkSend"
  of 11: "elkRecv"
  of 12: "elkPoll"
  of 13: "elkClockGettime"
  of 14: "elkGetrandom"
  else: "elk_unknown_" & $k

const
  EventLogPreviewKinds* = {2'u8, 3'u8, 11'u8}
    ## `elkRead`, `elkReadFile`, `elkRecv`: the kinds whose `eventlog.dat`
    ## content may be a PREVIEW, a prefix of the bytes read
    ## (MCR-Event-Log-Stream.md §2.2).  A preview is told apart by its length:
    ## shorter than the call's return value, the number of bytes read.
  OsEventFixedBytes = 20
    ## An OS event's fixed record after the 26-byte header: returnValue u64,
    ## errorCode u32, dataLen u32, savedErrno u32; the data follows.

proc fillPreviewContent*(entries: var seq[OsEventLogEntry],
                         perThread: openArray[seq[NativeEvent]]):
    Result[void, string] =
  ## Replace each preview entry's content with the full bytes of the
  ## thread-stream record it was made from: the record on thread `tid` with
  ## the same geid.  The event log is a derived stream; the thread stream is
  ## the recording.  So ct-print shows a preview entry's whole read, as it
  ## did when the event log carried every byte.  A preview with no such
  ## record, or one that is not a prefix of the record's data, is refused by
  ## name: printing the preview as the content would be a silent loss.
  var wanted = initTable[uint64, int]()   # geid -> entry index
  for i, e in entries:
    if e.kind in EventLogPreviewKinds and e.returnValue > 0 and
        int64(e.content.len) < e.returnValue:
      wanted[e.geid] = i
  if wanted.len == 0: return ok()
  var found = 0
  for t in 0 ..< perThread.len:
    for ev in perThread[t]:
      let i = wanted.getOrDefault(ev.geid, -1)
      if i < 0 or ev.ctTid != entries[i].tid: continue
      if ev.payload.len < OsEventFixedBytes:
        return err("eventlog.dat: the preview at geid " & $ev.geid &
                   " names a thread-stream record too short for an OS event")
      let dataLen = int(readU32LE(ev.payload, 12))
      if OsEventFixedBytes + dataLen > ev.payload.len:
        return err("eventlog.dat: the preview at geid " & $ev.geid &
                   "'s thread-stream record is truncated")
      let pre = entries[i].content
      if dataLen < pre.len:
        return err("eventlog.dat: the preview at geid " & $ev.geid &
                   " is longer than its thread-stream record's data")
      for k in 0 ..< pre.len:
        if ev.payload[OsEventFixedBytes + k] != pre[k]:
          return err("eventlog.dat: the preview at geid " & $ev.geid &
                     " differs from its thread-stream record at byte " & $k)
      entries[i].content =
        ev.payload[OsEventFixedBytes ..< OsEventFixedBytes + dataLen]
      inc found
  if found != wanted.len:
    for g, i in wanted:
      var seen = false
      for t in 0 ..< perThread.len:
        for ev in perThread[t]:
          if ev.geid == g and ev.ctTid == entries[i].tid: seen = true
      if not seen:
        return err("eventlog.dat: the preview entry at geid " & $g &
                   " (thread " & $entries[i].tid & ") has no thread-stream " &
                   "record to take its full content from")
  ok()

proc decodeOsEventLog(data: openArray[byte], blockSize, maxRoot: uint32):
    Result[seq[OsEventLogEntry], string] =
  ## Decode `eventlog.dat` (chunk-prefixed records) using `eventlog.idx`
  ## for the chunk count and offsets. Returns entries in stored order.
  let hasDat = hasInternalFile(data, EventLogDat, maxRoot)
  let hasIdx = hasInternalFile(data, EventLogIdx, maxRoot)
  if not hasDat and not hasIdx:
    var empty: seq[OsEventLogEntry] = @[]
    return ok(empty)  # a bundle without an event log
  if not hasIdx:
    return err(EventLogDat & " present but " & EventLogIdx & " missing")
  if not hasDat:
    return err(EventLogIdx & " present but " & EventLogDat & " missing")
  let datR = readInternalFile(data, EventLogDat, blockSize, maxRoot)
  if datR.isErr:
    return err(EventLogDat & ": " & datR.error)
  let idxR = readInternalFile(data, EventLogIdx, blockSize, maxRoot)
  if idxR.isErr:
    return err(EventLogIdx & ": " & idxR.error)
  let dat = datR.get()
  let idx = idxR.get()
  if idx.len < 4 + 2 + 4 + 4 + 4:
    return err("eventlog.idx truncated (len=" & $idx.len & ")")
  for i in 0 ..< 4:
    if idx[i] != EventLogMagic[i]:
      return err("eventlog.idx: bad magic at byte " & $i)
  let entryCount = readU32LE(idx, 4 + 2)
  let chunkCount = readU32LE(idx, 4 + 2 + 4 + 4)
  let chunkOffsetsStart = 4 + 2 + 4 + 4 + 4
  if idx.len < chunkOffsetsStart + int(chunkCount) * 8:
    return err("eventlog.idx: truncated chunk-offsets table")

  var entries: seq[OsEventLogEntry] = @[]
  for c in 0 ..< int(chunkCount):
    let chunkOff = readU64LE(idx, chunkOffsetsStart + c * 8)
    if int(chunkOff) + 4 > dat.len:
      return err("eventlog.dat: chunk " & $c & " offset out of bounds")
    let chunkRawSize = readU32LE(dat, int(chunkOff))
    let bodyStart = int(chunkOff) + 4
    if bodyStart + int(chunkRawSize) > dat.len:
      return err("eventlog.dat: chunk " & $c & " size overruns end")
    if chunkRawSize < 4:
      return err("eventlog.dat: chunk " & $c & " too small for entry count")
    let nEntries = readU32LE(dat, bodyStart)
    var pos = bodyStart + 4
    let bodyEnd = bodyStart + int(chunkRawSize)
    for e in 0 ..< int(nEntries):
      if pos + 8 + 8 + 4 + 1 + 4 + 8 + 2 > bodyEnd:
        return err(
          "eventlog.dat: chunk " & $c & " entry " & $e &
          " truncated header")
      let geid = readU64LE(dat, pos); pos += 8
      let tick = readU64LE(dat, pos); pos += 8
      let tid = readU32LE(dat, pos); pos += 4
      let kind = dat[pos]; pos += 1
      if kind > EventLogMaxKind:
        return err(
          "eventlog.dat: chunk " & $c & " entry " & $e &
          " carries unassigned event log kind " & $kind &
          " (assigned: 0-" & $EventLogMaxKind & ")")
      let fdRaw = readU32LE(dat, pos); pos += 4
      let rvRaw = readU64LE(dat, pos); pos += 8
      let mdLen = int(readU16LE(dat, pos)); pos += 2
      if pos + mdLen + 4 > bodyEnd:
        return err(
          "eventlog.dat: chunk " & $c & " entry " & $e &
          " truncated metadata")
      var md = newString(mdLen)
      for i in 0 ..< mdLen:
        md[i] = char(dat[pos + i])
      pos += mdLen
      let ctLen = int(readU32LE(dat, pos)); pos += 4
      if pos + ctLen > bodyEnd:
        return err(
          "eventlog.dat: chunk " & $c & " entry " & $e &
          " truncated content (len=" & $ctLen & ")")
      var content = newSeq[byte](ctLen)
      for i in 0 ..< ctLen:
        content[i] = dat[pos + i]
      pos += ctLen
      entries.add(OsEventLogEntry(
        geid: geid, tick: tick, tid: tid, kind: kind,
        fd: cast[int32](fdRaw),
        returnValue: cast[int64](rvRaw),
        metadata: md,
        content: content,
      ))
  if uint32(entries.len) != entryCount:
    return err(
      "eventlog: index says " & $entryCount &
      " entries, decoded " & $entries.len)
  ok(entries)

# ---------------------------------------------------------------------------
# Top-level decode + JSON document
# ---------------------------------------------------------------------------

type
  NativeOpts* = object
    stripPaths*: bool

proc bytesToUtf8(data: openArray[byte]): string =
  result = newString(data.len)
  for i in 0 ..< data.len:
    result[i] = char(data[i])

proc isPrintable(data: openArray[byte]): bool =
  ## Conservative ASCII check: every byte must be in the 0x20..0x7E range
  ## (or one of the standard control whitespace bytes \t \n \r). High-bit
  ## bytes are rejected so the JSON string we emit is always valid UTF-8.
  for b in data:
    if b >= 0x80:
      return false
    if b < 0x20 and b != 0x0A and b != 0x0D and b != 0x09:
      return false
  true

proc payloadJson(payload: seq[byte]): JsonNode =
  ## Surface the per-event payload bytes in a diff-friendly form: base64
  ## for exact fidelity, plus a UTF-8 best-effort string when printable.
  var node = newJObject()
  node["len"] = newJInt(int64(payload.len))
  node["b64"] = newJString(base64.encode(payload))
  if payload.len > 0 and isPrintable(payload):
    node["text"] = newJString(bytesToUtf8(payload))
  return node

type NativeDocument* = object
  ## A decoded native bundle, ready to be printed without being held whole:
  ## ``header`` is every key of the ``--full`` document except ``events``,
  ## in order, and the decoded records are kept to produce the events one at
  ## a time (``forEachNativeEvent``). The records are bounded by the
  ## container's decompressed contents; the ``JsonNode`` per event, at
  ## several times that, is not held. See ``streamed_json``.
  header*: JsonNode
  threadEvents: seq[seq[NativeEvent]]  ## per thread stream, in stream order
  order: seq[(int, int)]               ## (thread, position), geid-ordered
  osEvents: seq[OsEventLogEntry]   ## stored order

proc decodeNativeDocument*(data: openArray[byte], opts: NativeOpts):
    Result[NativeDocument, string] =
  ## Decode a native MCR bundle into the header of the same shape document
  ## the v4 `--full` mode emits, and the records its events are made from,
  ## with per-thread events interleaved by (geid, tid).
  let infoR = detectNativeBundle(data)
  if infoR.isErr:
    return err(infoR.error)
  let info = infoR.get()

  var root = newJObject()

  # ----- metadata -----
  var meta = newJObject()
  var program = ""
  var args: seq[string] = @[]
  var platform = ""
  var recordingMode = ""
  var tickSource = ""
  var tickDef = ""
  var hookProfile = ""
  var metaVersion = ""
  var hookStrats: seq[string] = @[]
  var workdir = ""
  var metaDatPaths: seq[string] = @[]

  # `meta.dat` is the metadata document.
  let mdR = readMetaDat(info.metaDat)
  if mdR.isErr:
    return err("meta.dat parse failed: " & mdR.error)
  let md = mdR.get()
  program = md.program
  args = md.args
  workdir = md.workdir
  metaVersion = $md.version
  # Source paths are `paths.dat`'s records (meta.dat v6 carries no list).
  if hasInternalFile(data, "paths.dat", info.maxRoot):
    let prR = initInterningTableReader(data, "paths", info.blockSize,
      info.maxRoot)
    if prR.isErr:
      return err("paths.dat: " & prR.error)
    let pr = prR.get()
    for i in 0'u64 ..< pr.count():
      let pathR = pr.readById(i)
      if pathR.isErr:
        return err("paths.dat[" & $i & "]: " & pathR.error)
      let splitR = decodeInterningPayload(pathR.get())
      if splitR.isErr:
        return err("paths.dat[" & $i & "]: " & splitR.error)
      metaDatPaths.add(splitR.get().name)
  if md.mcrFields.isSome:
    let mcr = md.mcrFields.get()
    recordingMode = md.recorderId
    platform = mcr.platform
    tickSource = mcr.tickSourceStr
    tickDef = mcr.tickGranularity
    hookProfile = mcr.hookProfile
    hookStrats = mcr.hookStrategies
  meta["program"] = newJString(
    if opts.stripPaths and program.len > 0: "<program>" else: program)
  var argsArr = newJArray()
  for a in args:
    let av =
      if opts.stripPaths and a.len > 0 and (a.startsWith("/") or a.startsWith("C:")):
        "<arg>"
      else:
        a
    argsArr.add(newJString(av))
  meta["args"] = argsArr
  meta["workdir"] = newJString(
    if opts.stripPaths and workdir.len > 0: "<workdir>" else: workdir)
  meta["recorder"] = newJString("native-mcr")
  meta["recording_mode"] = newJString(recordingMode)
  meta["platform"] = newJString(platform)
  meta["tick_source"] = newJString(tickSource)
  meta["tick_definition"] = newJString(tickDef)
  meta["hook_profile"] = newJString(hookProfile)
  meta["ctfs_version"] = newJString(metaVersion)
  var hsArr = newJArray()
  for h in hookStrats: hsArr.add(newJString(h))
  meta["hook_strategies"] = hsArr
  root["metadata"] = meta

  # paths: `meta.dat` carries the recorder's registered --source paths (and
  # DWARF-discovered companions).  The legacy CTFS-internal `paths.json` this
  # used to read first is retired.
  #
  # functions/varnames/types are not interning-tabled by the native
  # bundle's M1 writer (it streams them inline in the per-thread event
  # payloads instead of building separate interning tables); surface
  # as empty arrays for schema parity.
  var pathsArr = newJArray()
  for p in metaDatPaths:
    pathsArr.add(newJString(p))
  root["paths"] = pathsArr
  root["functions"] = newJArray()
  root["varnames"] = newJArray()
  root["types"] = newJArray()

  # ----- decode each thread stream into events -----
  var perThread: seq[seq[NativeEvent]]
  var eventTotal = 0
  for (tid, name) in info.threadStreams:
    var evR: Result[seq[NativeEvent], string]
    block:
      # The stream bytes are dropped as soon as they are decoded.
      let streamR = readThreadStream(data, info.blockSize, info.maxRoot, name)
      if streamR.isErr:
        return err(streamR.error)
      evR = decodeThreadEvents(tid, streamR.get(), md.mcrOrderedAtomicEvents)
    if evR.isErr:
      return err(evR.error)
    perThread.add(move evR.get())
    eventTotal += perThread[^1].len
  # Stable interleave: by (geid, threadId, streamOffset). geid is the
  # global event ID assigned at recording time, so this matches replay order.
  # The records stay where each thread's decode put them, and an order over
  # (thread, position) pairs is sorted: merging them into one sequence, or
  # sorting the records themselves, held or copied every record twice.
  var order = newSeqOfCap[(int, int)](eventTotal)
  for t in 0 ..< perThread.len:
    for i in 0 ..< perThread[t].len:
      order.add((t, i))
  let evp = addr perThread
  order.sort(proc(x, y: (int, int)): int =
    let a = addr evp[][x[0]][x[1]]
    let b = addr evp[][y[0]][y[1]]
    if a.geid != b.geid:
      cmp(a.geid, b.geid)
    elif a.threadId != b.threadId:
      cmp(a.threadId, b.threadId)
    else:
      cmp(a.streamOffset, b.streamOffset))

  # ----- decode OS event log -----
  let osR = decodeOsEventLog(data, info.blockSize, info.maxRoot)
  if osR.isErr:
    return err(osR.error)
  var osEvents = osR.get()
  let fillR = fillPreviewContent(osEvents, perThread)
  if fillR.isErr:
    return err(fillR.error)

  # ----- counts -----
  var counts = newJObject()
  counts["paths"] = newJInt(int64(metaDatPaths.len))
  counts["functions"] = newJInt(0)
  counts["varnames"] = newJInt(0)
  counts["types"] = newJInt(0)
  counts["steps"] = newJInt(0)
  counts["calls"] = newJInt(0)
  counts["values"] = newJInt(0)
  counts["io_events"] = newJInt(int64(osEvents.len))
  counts["thread_events"] = newJInt(int64(eventTotal))
  counts["thread_streams"] = newJInt(int64(info.threadStreams.len))
  root["counts"] = counts

  # ----- thread list -----
  var threadsArr = newJArray()
  for (tid, name) in info.threadStreams:
    var tObj = newJObject()
    tObj["thread_id"] = newJInt(int64(tid))
    tObj["stream_name"] = newJString(name)
    threadsArr.add(tObj)
  root["threads"] = threadsArr

  ok(NativeDocument(header: root, threadEvents: move perThread,
    order: move order, osEvents: osEvents))

proc forEachNativeEvent*(doc: NativeDocument, emit: EventSink) =
  ## The ``events`` of the native ``--full`` document, in order, handed to
  ## ``emit`` one at a time: thread_event records first (geid-ordered), then
  ## the OS events in their stored order.
  for (t, i) in doc.order:
    template ev: untyped = doc.threadEvents[t][i]
    var obj = newJObject()
    obj["kind"] = newJString("thread_event")
    obj["thread_id"] = newJInt(int64(ev.threadId))
    obj["event_type"] = newJString(nativeEventTypeName(ev.eventType))
    obj["event_type_id"] = newJInt(int64(ev.eventType))
    obj["geid"] = newJInt(int64(ev.geid))
    obj["tick"] = newJInt(int64(ev.tick))
    obj["ct_tid"] = newJInt(int64(ev.ctTid))
    obj["size"] = newJInt(int64(ev.size))
    obj["payload"] = payloadJson(ev.payload)
    emit(obj)

  for e in doc.osEvents:
    var obj = newJObject()
    obj["kind"] = newJString("os_event")
    obj["os_kind"] = newJString(osEventKindName(e.kind))
    obj["os_kind_id"] = newJInt(int64(e.kind))
    obj["thread_id"] = newJInt(int64(e.tid))
    obj["geid"] = newJInt(int64(e.geid))
    obj["tick"] = newJInt(int64(e.tick))
    obj["fd"] = newJInt(int64(e.fd))
    obj["return_value"] = newJInt(e.returnValue)
    # Recorded bytes: text when well-formed UTF-8, else exact bytes as hex.
    if isWellFormedUtf8(e.metadata.toOpenArrayByte(0, e.metadata.high)):
      obj["metadata"] = newJString(e.metadata)
    else:
      var hex = newStringOfCap(e.metadata.len * 2)
      for c in e.metadata:
        hex.add(toHex(ord(c), 2).toLowerAscii())
      obj["metadata_hex"] = newJString(hex)
    obj["content_len"] = newJInt(int64(e.content.len))
    obj["content_b64"] = newJString(base64.encode(e.content))
    if e.content.len > 0 and isPrintable(e.content):
      obj["content_text"] = newJString(bytesToUtf8(e.content))
    emit(obj)

proc buildNativeFullDocument*(data: openArray[byte], opts: NativeOpts):
    Result[JsonNode, string] =
  ## The whole native ``--full`` document as one tree: the header plus the
  ## collected events. For in-process callers on bundles small enough to
  ## afford it; ``ct-print`` streams ``decodeNativeDocument`` instead.
  let doc = ?decodeNativeDocument(data, opts)
  var eventsArr = newJArray()
  doc.forEachNativeEvent(proc(event: JsonNode) {.raises: [].} =
    eventsArr.add(event))
  let root = doc.header
  root["events"] = eventsArr
  ok(root)

proc decodeNativeFromFile*(path: string, opts: NativeOpts):
    Result[JsonNode, string] =
  ## Read the file, then build the whole document (``buildNativeFullDocument``).
  let dataR = readContainerImage(path)
  if dataR.isErr:
    return err(dataR.error)
  buildNativeFullDocument(dataR.get(), opts)

proc decodeNativeDocumentFromFile*(path: string, opts: NativeOpts):
    Result[NativeDocument, string] =
  ## Read the file, then decode it for streaming (``decodeNativeDocument``);
  ## what the CLI uses.
  let dataR = readContainerImage(path)
  if dataR.isErr:
    return err(dataR.error)
  decodeNativeDocument(dataR.get(), opts)
