## Every JSON mode of `ct-print` must print valid UTF-8, and the recorded
## bytes it copies into strings must survive the trip.
##
## A value's CBOR blob, an I/O payload, an I/O event's metadata slot and a
## raise's exception message are recorded bytes. They used to be copied into
## JSON strings byte for byte (`bytesToUtf8`), and `escapeJson` writes every
## byte at or above 0x20 through unchanged. A CBOR map header is 0xA0 or
## higher and an I/O payload may be any byte string, so the documents were not
## valid UTF-8: a strict parser (`serde_json::from_slice`, for one) rejects
## them, and the original bytes cannot be recovered from the text.
##
## The contract, for `--json-events`, `--json`, `--follow`, `--full` and
## `--events`:
##
## * the output is well-formed UTF-8 (RFC 3629) and parses as JSON;
## * `--json-events` / `--json` / `--follow`: every value blob and I/O
##   payload is also `data_hex`, which decodes to the exact bytes, and `data`
##   is present exactly when those bytes are well-formed UTF-8, holding them;
## * `--full` / `--events`: an I/O event's `bytes_b64` decodes to the exact
##   bytes and `text` is present only when they are well-formed UTF-8;
## * an I/O event's metadata slot is `metadata` when it is well-formed UTF-8,
##   and `metadata_hex` (exact bytes) otherwise;
## * a raise's message is `exception_message` when it is well-formed UTF-8,
##   and `exception_message_hex` (exact bytes) otherwise.
##
## "Well-formed" is decided by `strictUtf8Error` below, written from the
## code-point definition rather than the byte-range table the library uses,
## and checked against the library's `isWellFormedUtf8` over every one-, two-
## and three-byte sequence. `std/unicode.validateUtf8` is not an acceptable
## oracle: it accepts surrogates, overlong three- and four-byte forms and code
## points above U+10FFFF, which is why the payloads below include each.
##
## The container is written by the production writer and printed by the
## shipped `ct-print` binary (`tests/ct_print_binary.nim`).
##
## Falsifiability: putting `bytesToUtf8` back at any of the sites, or gating
## one on `validateUtf8`, fails the UTF-8 check and names the byte. Dropping a
## hex field, or writing other bytes into it, fails its round trip. Dropping a
## text field for well-formed bytes fails the controls.

import std/[os, osproc, strutils, json, base64, tempfiles]
import results
import codetracer_trace_types
import codetracer_trace_writer/cbor
import codetracer_trace_writer/multi_stream_writer
import codetracer_trace_writer/new_trace_reader
import codetracer_trace_writer/value_stream
import codetracer_trace_writer/full_document_json  # valuesForStep, isWellFormedUtf8
import ct_print_binary

proc toBytes(s: string): seq[byte] =
  result = newSeq[byte](s.len)
  for i, c in s:
    result[i] = byte(c)

proc strictUtf8Error(data: openArray[byte]): int =
  ## The offset of the first byte that does not start a well-formed UTF-8
  ## sequence, or -1. Decodes each sequence to its code point and then rejects
  ## overlong forms, surrogates and code points above U+10FFFF.
  var i = 0
  while i < data.len:
    let b = int(data[i])
    var need, cp, minCp: int
    if b < 0x80: need = 0; cp = b; minCp = 0
    elif (b and 0xE0) == 0xC0: need = 1; cp = b and 0x1F; minCp = 0x80
    elif (b and 0xF0) == 0xE0: need = 2; cp = b and 0x0F; minCp = 0x800
    elif (b and 0xF8) == 0xF0: need = 3; cp = b and 0x07; minCp = 0x10000
    else: return i
    if i + need >= data.len:
      return i  # truncated
    for k in 1 .. need:
      let t = int(data[i + k])
      if (t and 0xC0) != 0x80: return i
      cp = (cp shl 6) or (t and 0x3F)
    if cp < minCp or cp > 0x10FFFF or (cp >= 0xD800 and cp <= 0xDFFF):
      return i
    i += need + 1
  -1

proc test_gate_agrees_with_the_code_point_definition() =
  ## Every sequence of one, two and three bytes, and the four-byte sequences
  ## at the edges the table encodes. A disagreement names the bytes.
  var checked = 0
  template agree(s: openArray[byte]) =
    let want = strictUtf8Error(s) < 0
    doAssert isWellFormedUtf8(s) == want,
      "isWellFormedUtf8 says " & $(not want) & " for " & $(@s)
    inc checked
  for a in 0 .. 255:
    agree([byte(a)])
    for b in 0 .. 255:
      agree([byte(a), byte(b)])
      for c in 0 .. 255:
        agree([byte(a), byte(b), byte(c)])
  for a in 0xF0 .. 0xFF:
    for b in 0 .. 255:
      for d in [0x7F, 0x80, 0xBF, 0xC0]:
        agree([byte(a), byte(b), 0x80'u8, byte(d)])
        agree([byte(a), byte(b), byte(d), 0x80'u8])
  # Known points, so the oracle itself is held to something.
  doAssert strictUtf8Error([0xED'u8, 0x9F, 0xBF]) < 0   # U+D7FF
  doAssert strictUtf8Error([0xED'u8, 0xA0, 0x80]) == 0  # U+D800
  doAssert strictUtf8Error([0xE0'u8, 0x80, 0xAF]) == 0  # overlong "/"
  doAssert strictUtf8Error([0xF0'u8, 0x90, 0x80, 0x80]) < 0  # U+10000
  doAssert strictUtf8Error([0xF0'u8, 0x8F, 0xBF, 0xBF]) == 0  # overlong
  doAssert strictUtf8Error([0xF4'u8, 0x8F, 0xBF, 0xBF]) < 0  # U+10FFFF
  doAssert strictUtf8Error([0xF4'u8, 0x90, 0x80, 0x80]) == 0  # U+110000
  doAssert strictUtf8Error([0x61'u8, 0xC3]) == 1  # truncated
  doAssert strictUtf8Error(toBytes("caf\xC3\xA9")) < 0
  echo "PASS: isWellFormedUtf8 agrees with the code-point definition (",
    checked, " sequences)"

# ---------------------------------------------------------------------------
# The recording
# ---------------------------------------------------------------------------

const
  ## "é" as UTF-8, inside a CBOR text string. The map header in front of it
  ## is a byte >= 0x80 and not a valid UTF-8 lead: every real value blob has
  ## that shape.
  snow = "\xC3\xA9"
  ## Well-formed UTF-8 with a byte >= 0x80 and a newline JSON must escape.
  utf8Text = "caf\xC3\xA9\n"

let
  ## One I/O payload per way of not being UTF-8, then a well-formed control.
  ## The surrogate, overlong and above-U+10FFFF payloads all pass
  ## `std/unicode.validateUtf8`.
  payloads = @[
    @[0x80'u8, 0xFF, 0xFE],          # no lead byte; never-used bytes
    @[0x61'u8, 0xED, 0xA0, 0x80],    # "a" + UTF-16 surrogate U+D800
    @[0xE0'u8, 0x80, 0xAF],          # overlong "/"
    @[0xF4'u8, 0x90, 0x80, 0x80],    # U+110000
    toBytes(utf8Text),
  ]
  textIo = payloads.high
  ## The metadata slots, by I/O event: a surrogate on the first, the sink
  ## name on the control.
  badMetadata = @[0xED'u8, 0xB0, 0x80]
  goodMetadata = toBytes("stdout")
  badMessage = @[0x6F'u8, 0x6F, 0x70, 0x73, 0xED, 0xA0, 0x80]  # "oops" + U+D800
  goodMessage = toBytes("boom " & snow)

proc encodeValue(v: ValueRecord): seq[byte] =
  var enc = CborEncoder.init()
  enc.encodeCborValueRecord(v)
  enc.getBytes()

proc record(path: string) =
  var w = initMultiStreamWriter(path, "json_recorded_bytes").get()
  let p0 = w.registerPath("/wd/main.txt").get()
  let vnBlob = w.registerVarname("blob").get()
  let vnNote = w.registerVarname("note").get()
  doAssert w.registerStep(p0, 1'u64, @[
    VariableValue(varnameId: vnBlob, data: encodeValue(
      ValueRecord(kind: vrkString, text: snow, strTypeId: TypeId(1)))),
    # A value blob that is itself well-formed UTF-8, so `data` must stay.
    VariableValue(varnameId: vnNote, data: toBytes(utf8Text)),
  ]).isOk
  for i, p in payloads:
    let md = if i == 0: badMetadata elif i == textIo: goodMetadata else: @[]
    doAssert w.registerIOEvent(elkWrite, p, md).isOk
  doAssert w.registerRaise(7'u64, badMessage).isOk
  doAssert w.registerRaise(8'u64, goodMessage).isOk
  doAssert w.registerStep(p0, 2'u64, @[]).isOk
  doAssert w.close().isOk
  w.closeCtfs()

# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------

proc wellFormed(b: seq[byte]): bool = strictUtf8Error(b) < 0

proc unhex(s: string, what: string): seq[byte] =
  doAssert s.len mod 2 == 0, what & ": odd-length hex " & s
  for c in s:
    doAssert c in {'0' .. '9', 'a' .. 'f'}, what & ": not lowercase hex " & s
  result = newSeq[byte](s.len div 2)
  for i in 0 ..< result.len:
    result[i] = byte(parseHexInt(s[i * 2 .. i * 2 + 1]))

proc runCtPrint(args: string): string =
  let (output, code) = execCmdEx(
    quoteShell(ctPrintBin) & " " & args, options = {poUsePath})
  doAssert code == 0, "ct-print " & args & " exited " & $code & ":\n" & output
  let bad = strictUtf8Error(output.toOpenArrayByte(0, output.high))
  doAssert bad < 0,
    "ct-print " & args & " is not well-formed UTF-8 at byte " & $bad &
    " (0x" & toHex(int(output[bad]), 2) & "): ..." &
    output[max(0, bad - 60) .. min(output.high, bad + 20)].escape()
  output

proc ndjson(output: string): seq[JsonNode] =
  for line in output.splitLines():
    if line.strip().len > 0:
      result.add(parseJson(line))

proc expectTextOrHex(ev: JsonNode, textKey, hexKey: string,
    bytes: seq[byte], what: string) =
  ## Exactly one of the two keys: the text when `bytes` is well-formed,
  ## the hex of `bytes` otherwise.
  if wellFormed(bytes):
    doAssert ev.hasKey(textKey) and not ev.hasKey(hexKey),
      what & ": well-formed bytes must be `" & textKey & "` only: " & $ev
    doAssert toBytes(ev[textKey].getStr()) == bytes,
      what & ": `" & textKey & "` changed the bytes: " & $ev
  else:
    doAssert ev.hasKey(hexKey) and not ev.hasKey(textKey),
      what & ": bytes that are not UTF-8 must be `" & hexKey & "` only: " & $ev
    doAssert unhex(ev[hexKey].getStr(), what) == bytes,
      what & ": `" & hexKey & "` does not round-trip " & $bytes & ": " & $ev

proc expectDataFields(ev: JsonNode, bytes: seq[byte], what: string) =
  ## `--json-events` / `--json` / `--follow`: `data_hex` always, `data` when
  ## well-formed.
  doAssert ev.hasKey("data_hex"), what & ": no data_hex: " & $ev
  doAssert unhex(ev["data_hex"].getStr(), what) == bytes,
    what & ": data_hex does not round-trip " & $bytes & ": " & $ev
  doAssert ev.hasKey("data") == wellFormed(bytes),
    what & ": data must be present exactly when the bytes are UTF-8: " & $ev
  if wellFormed(bytes):
    doAssert toBytes(ev["data"].getStr()) == bytes,
      what & ": data changed the bytes: " & $ev

proc expectMetadata(ev: JsonNode, i: int, what: string) =
  let md = if i == 0: badMetadata elif i == textIo: goodMetadata else: @[]
  if md.len == 0:
    doAssert not ev.hasKey("metadata") and not ev.hasKey("metadata_hex"),
      what & ": metadata for an empty slot: " & $ev
  else:
    expectTextOrHex(ev, "metadata", "metadata_hex", md, what & " metadata")

proc expectIoCount(got: seq[JsonNode], what: string) =
  doAssert got.len == payloads.len,
    what & ": expected " & $payloads.len & " I/O events, got " & $got.len

proc test_json_events(bundle: string, blob, note: seq[byte]) =
  let doc = parseJson(runCtPrint("--json-events " & quoteShell(bundle)))
  var ios: seq[JsonNode]
  var values = 0
  for ev in doc:
    case ev{"type"}.getStr()
    of "value":
      let name = ev["varname"].getStr()
      expectDataFields(ev, if name == "blob": blob else: note,
        "--json-events value " & name)
      inc values
    of "io": ios.add(ev)
    else: discard
  doAssert values == 2, "--json-events printed " & $values & " values"
  doAssert not wellFormed(blob) and wellFormed(note)
  expectIoCount(ios, "--json-events")
  for i, ev in ios:
    expectDataFields(ev, payloads[i], "--json-events io " & $i)
    expectMetadata(ev, i, "--json-events io " & $i)
  echo "PASS: --json-events"

proc test_json(bundle: string) =
  let doc = parseJson(runCtPrint("--json " & quoteShell(bundle)))
  let ios = doc["ioEvents"].getElems()
  expectIoCount(ios, "--json")
  for i, ev in ios:
    expectDataFields(ev, payloads[i], "--json io " & $i)
  echo "PASS: --json"

proc test_follow(bundle: string) =
  ## A closed trace: `--follow` prints it and stops after its idle polls.
  var ios: seq[JsonNode]
  for ev in ndjson(runCtPrint("--follow --poll-interval=1 " &
      quoteShell(bundle))):
    if ev{"type"}.getStr() == "io": ios.add(ev)
  expectIoCount(ios, "--follow")
  for i, ev in ios:
    expectDataFields(ev, payloads[i], "--follow io " & $i)
  echo "PASS: --follow"

proc checkFullEvents(events: seq[JsonNode], what: string) =
  var ios, raises: seq[JsonNode]
  for ev in events:
    case ev{"kind"}.getStr()
    of "io": ios.add(ev)
    of "raise": raises.add(ev)
    else: discard
  expectIoCount(ios, what)
  for i, ev in ios:
    let w = what & " io " & $i
    doAssert toBytes(base64.decode(ev["bytes_b64"].getStr())) == payloads[i],
      w & ": bytes_b64 does not round-trip: " & $ev
    doAssert ev.hasKey("text") == wellFormed(payloads[i]),
      w & ": text must be present exactly when the bytes are UTF-8: " & $ev
    if i == textIo:
      doAssert ev["text"].getStr() == utf8Text, w & ": text changed: " & $ev
    expectMetadata(ev, i, w)
  doAssert raises.len == 2, what & ": expected two raises, got " & $raises.len
  expectTextOrHex(raises[0], "exception_message", "exception_message_hex",
    badMessage, what & " raise 0")
  expectTextOrHex(raises[1], "exception_message", "exception_message_hex",
    goodMessage, what & " raise 1")

proc test_full(bundle: string) =
  let doc = parseJson(runCtPrint("--full " & quoteShell(bundle)))
  checkFullEvents(doc["events"].getElems(), "--full")
  echo "PASS: --full"

proc test_events(bundle: string) =
  let lines = ndjson(runCtPrint("--events " & quoteShell(bundle)))
  doAssert lines.len > 1, "--events printed no events"
  checkFullEvents(lines[1 .. ^1], "--events")
  echo "PASS: --events"

proc main() =
  test_gate_agrees_with_the_code_point_definition()

  let dir = createTempDir("ct_print_json_recorded_bytes_", "")
  defer: removeDir(dir)
  let bundle = dir / "recorded_bytes.ct"
  record(bundle)

  # The recording holds what the checks assume it holds.
  var reader = openNewTrace(bundle).get()
  var blob, note: seq[byte]
  for v in reader.valuesForStep(0).get():
    let name = reader.varname(v.varnameId).get()
    if name == "blob": blob = v.data
    elif name == "note": note = v.data
  doAssert blob.len > 0 and note.len > 0, "a value was not read back"
  doAssert not wellFormed(blob),
    "the value CBOR is UTF-8, so it does not exercise the defect"
  doAssert reader.ioEventCount().get() == uint64(payloads.len)
  for i, p in payloads:
    doAssert reader.ioEvent(uint64(i)).get().data == p
    doAssert wellFormed(p) == (i == textIo)

  ensureCtPrint()
  test_json_events(bundle, blob, note)
  test_json(bundle)
  test_follow(bundle)
  test_full(bundle)
  test_events(bundle)

main()
echo "ALL PASS: test_ct_print_json_recorded_bytes"
