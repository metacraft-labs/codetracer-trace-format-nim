## The native decoder expands `evSyncOrderedAtomic` (type 141) into the
## acquire and the release it stands for (`Multi-Core-Recorder.md` §9.2.1,
## "Ordered-atomic trace event", _Expansion — normative_), in a recording
## whose `meta.dat` declares `flags_ext` bit 1 (`CTFS-Binary-Format.md` §2.3,
## §2.12).
##
## The bundle: `meta.dat` with the MCR fields and bit 1, and one thread stream
## `t00000000001` holding [the stored event at geid 10, tick 10; an ordinary
## `evSyncLockAcquireBegin` at geid 12]. The document lists geids 10, 11 and
## 12, and each half, header and payload, equals the two-event form.
##
## The expected halves are NOT produced by the decoder's expander: they are
## written here from the specified layouts (acquire: address @0, 'TATO' @8,
## index u32 @12, pre-value @16, siteMeta 6 B @24; release: address @0,
## 'TATO' @8, turn u64 @12; headers: acquire `evSyncLockAcquireSuccess` (1) at
## g, t, release `evSyncLockRelease` (2) at g+1, t+1). The stored event holds
## the acquire's 30 payload bytes, then the turn as one u64, except that its 4
## bytes at payload +8 are `00 00 00 00` instead of 'TATO': the expansion does
## not read them and writes the tag into both halves, so an expander that
## copied them would pass on a stored event carrying the tag.
##
## Negative controls: the same stream in a bundle whose `meta.dat` does not
## declare bit 1 is refused, naming the event type and the bit; a type-141
## event of 63 bytes is refused, naming its size, and one whose size is below
## the 26-byte header is refused; a bundle declaring bit 1 with no type-141
## event decodes as it is.
##
## Mutations: without the expansion the stored event passes through as one
## event, so geid 11 is missing (the geid check below fails); copying the
## stored bytes at payload +8 instead of writing the tag fails both byte
## comparisons.

import std/[base64, json, options, strutils]
import results
import stew/endians2
import codetracer_trace_types
import codetracer_ctfs
import codetracer_trace_writer/meta_dat
import native_decoder
import native_bundle_encoding

var failures: seq[string]

proc check(cond: bool, what: string) =
  if cond:
    echo "ok:   ", what
  else:
    failures.add(what)
    echo "FAIL: ", what

const
  Tid = 1'u32
  G = 10'u64
  T = 10'u64
  Address = 0x0000_7F12_3456_7890'u64
  Index = 7'u64
  PreValue = 0x1122_3344_5566_7788'u64
  SitePc = 0x0000_5555_1234_5678'u64
  PreValidBit = 0x0000_8000_0000_0000'u64
  Turn = 0x0000_0001_DEAD_BEEF'u64        # past 2^32: both halves of the turn
  Tag = 0x544F4154'u32                     # 'TATO'

proc acquirePayload(): seq[byte] =
  ## `encodeOrderedSiteAcquirePayload(Address, Index, SitePc, PreValue, true)`.
  let siteMeta = SitePc or PreValidBit
  result.add toBytesLE(Address)
  result.add toBytesLE(Tag)
  result.add toBytesLE(uint32(Index))
  result.add toBytesLE(PreValue)
  result.add toBytesLE(uint32(siteMeta and 0xFFFF_FFFF'u64))
  result.add toBytesLE(uint16((siteMeta shr 32) and 0xFFFF'u64))
  doAssert result.len == 30

proc releasePayload(): seq[byte] =
  ## `encodeOrderedReleasePayload(Address, Turn)`.
  result.add toBytesLE(Address)
  result.add toBytesLE(Tag)
  result.add toBytesLE(uint32(Turn and 0xFFFF_FFFF'u64))
  result.add toBytesLE(uint32(Turn shr 32))
  doAssert result.len == 20

let
  pairAcquire = encodeEventHeader(1'u16, 56'u32, Tid, G, T) & acquirePayload()
  pairRelease = encodeEventHeader(2'u16, 46'u32, Tid, G + 1, T + 1) &
                releasePayload()
  storedPayload = block:
    var p = acquirePayload()
    for i in 8 ..< 12: p[i] = 0     # the expander writes the tag, not this
    p
  stored = encodeEventHeader(141'u16, 64'u32, Tid, G, T) & storedPayload &
           @(toBytesLE(Turn))
  ordinaryPayload = @[1'u8, 2, 3, 4, 5, 6, 7, 8]
  ordinary = encodeEventHeader(0'u16, 26'u32 + uint32(ordinaryPayload.len),
                               Tid, G + 2, T + 2) & ordinaryPayload

doAssert stored.len == 64 and pairAcquire.len == 56 and pairRelease.len == 46

proc bundle(declared: bool, stream: seq[byte]): seq[byte] =
  var ctfs = createCtfs()
  let meta = writeMetaDatToBuffer(
    TraceMetadata(recordingId: "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb",
                  workdir: "/synthetic", program: "/synthetic/program"),
    recorderId = "mcr",
    mcrFields = some(McrMetaFields(
      tickSource: tsMonotonic, totalThreads: 1, atomicMode: amRelaxed,
      totalEvents: 3, platform: "linux", tickGranularity: "edge",
      tickSourceStr: "none", atomicModeStr: "relaxed", hookProfile: "test",
      hookStrategies: @["ldpreload"])),
    mcrOrderedAtomicEvents = declared)
  var metaFile = ctfs.addFile("meta.dat").get()
  doAssert ctfs.writeToFile(metaFile, meta).isOk
  var tFile = ctfs.addFile(threadFileName(Tid)).get()
  doAssert ctfs.writeToFile(tFile, stream).isOk
  result = ctfs.toBytes()
  ctfs.closeCtfs()

proc eventBytes(ev: JsonNode): seq[byte] =
  ## The whole event the document shows: its header fields re-encoded, then
  ## its payload.
  encodeEventHeader(uint16(ev["event_type_id"].getInt),
    uint32(ev["size"].getInt), uint32(ev["ct_tid"].getInt),
    uint64(ev["geid"].getInt), uint64(ev["tick"].getInt)) &
    cast[seq[byte]](base64.decode(ev["payload"]["b64"].getStr))

proc threadEvents(doc: JsonNode): seq[JsonNode] =
  for ev in doc["events"].elems:
    if ev["kind"].getStr == "thread_event":
      result.add ev

# --- The expansion ---------------------------------------------------------

block:
  let docR = buildNativeFullDocument(bundle(true, stored & ordinary),
                                     NativeOpts())
  check(docR.isOk, "a bundle declaring bit 1 with a type-141 event decodes" &
    (if docR.isErr: " (refused: " & docR.error & ")" else: ""))
  if docR.isOk:
    let doc = docR.get()
    let evs = threadEvents(doc)
    var geids: seq[int]
    var names: seq[string]
    for ev in evs:
      geids.add ev["geid"].getInt
      names.add ev["event_type"].getStr
    echo "      geids: ", geids, " types: ", names
    check(geids == @[10, 11, 12], "the document lists geids 10, 11 and 12")
    check(names == @["evSyncLockAcquireSuccess", "evSyncLockRelease",
                     "evSyncLockAcquireBegin"],
      "the halves are the acquire and the release; no stored event is shown")
    check(doc["counts"]["thread_events"].getInt == 3,
      "counts.thread_events counts the stored event as two")
    if evs.len == 3:
      check(eventBytes(evs[0]) == pairAcquire,
        "the acquire half equals the two-event form's acquire, byte for byte")
      check(eventBytes(evs[1]) == pairRelease,
        "the release half equals the two-event form's release, byte for byte")
      check(eventBytes(evs[2]) == ordinary,
        "the event after it is unchanged")
      check(evs[1]["tick"].getInt == 11, "the release's tick is t+1")

# --- Negative control: the bit is not declared -----------------------------

block:
  let docR = buildNativeFullDocument(bundle(false, stored & ordinary),
                                     NativeOpts())
  check(docR.isErr, "type 141 in a bundle not declaring bit 1 is refused")
  if docR.isErr:
    echo "      refusal: ", docR.error
    check("evSyncOrderedAtomic" in docR.error and "141" in docR.error,
      "the refusal names the event type")
    check("flags_ext bit 1" in docR.error and
      "FlagExtMcrOrderedAtomicEvents" in docR.error,
      "the refusal names the bit")

# --- Negative control: a type-141 event of the wrong size ------------------

block:
  var short = stored[0 ..< 63]
  let sz = toBytesLE(63'u32)
  for i in 0 ..< 4: short[2 + i] = sz[i]
  let docR = buildNativeFullDocument(bundle(true, short & ordinary),
                                     NativeOpts())
  check(docR.isErr, "a 63-byte type-141 event is refused")
  if docR.isErr:
    echo "      refusal: ", docR.error
    check("evSyncOrderedAtomic" in docR.error and "size 63" in docR.error,
      "the refusal names the event and its size")

# --- Negative control: a type-141 event smaller than its header ------------

block:
  let tiny = encodeEventHeader(141'u16, 20'u32, Tid, G, T)
  let docR = buildNativeFullDocument(bundle(true, tiny & ordinary),
                                     NativeOpts())
  check(docR.isErr, "a type-141 event of size 20, below the 26-byte header, " &
    "is refused")
  if docR.isErr:
    echo "      refusal: ", docR.error

# --- Control: declared, none written ---------------------------------------

block:
  let docR = buildNativeFullDocument(bundle(true, ordinary), NativeOpts())
  check(docR.isOk and threadEvents(docR.get()).len == 1,
    "a bundle declaring bit 1 that holds no type-141 event decodes as it is")

if failures.len > 0:
  echo failures.len, " check(s) failed"
  quit(1)
echo "all checks passed"
