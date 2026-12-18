## `ct-print --json-events` must be valid UTF-8 JSON, and the raw bytes of a
## value's CBOR blob and of an I/O payload must survive the trip.
##
## Those two fields were copied into the JSON string `data` by `bytesToUtf8`,
## which does not encode anything, and `escapeJson` then writes every byte
## at or above 0x20 through unchanged. A CBOR map header is 0xA0 or higher,
## and an I/O payload may be any byte string, so the document on stdout was
## not valid UTF-8. A strict parser (`serde_json::from_slice`, for one)
## rejects it, and the original bytes cannot be recovered from the text.
##
## The contract:
##
## * the whole `--json-events` document is valid UTF-8 and parses as JSON;
## * every value blob and every I/O payload is also published as lowercase
##   hex in `data_hex`, and decoding that hex yields the exact bytes;
## * `data` is still that UTF-8 string when the bytes are valid UTF-8;
## * `data` is absent when they are not. It is never invalid UTF-8.
##
## The container is written by the production writer and printed by the
## shipped `ct-print` binary (`tests/ct_print_binary.nim`).
##
## Falsifiability: putting `bytesToUtf8` back into `data` for a value or an
## I/O payload makes this fail the UTF-8 check, naming the byte. Omitting
## `data_hex`, or writing any hex other than the recorded bytes, fails the
## round trip. Dropping `data` for the valid UTF-8 payload fails the control.

import std/[os, osproc, strutils, json, unicode, tempfiles]
import results
import codetracer_trace_types
import codetracer_trace_writer/cbor
import codetracer_trace_writer/multi_stream_writer
import codetracer_trace_writer/new_trace_reader
import codetracer_trace_writer/value_stream
import codetracer_trace_writer/full_document_json
import ct_print_binary

const
  ## "é" as UTF-8, inside a CBOR text string. The map header in front of it
  ## is a byte >= 0x80 and is not a valid UTF-8 lead, which is the shape
  ## every real value blob has.
  snow = "\xC3\xA9"
  ## Valid UTF-8 that still contains a byte >= 0x80, plus a newline that
  ## JSON must escape. `data` has to come back as this string, not as a
  ## hex dump and not with the newline or the é dropped.
  utf8Payload = "caf\xC3\xA9\n"

let binaryPayload = @[0x80'u8, 0xFF'u8, 0xFE'u8]

proc toBytes(s: string): seq[byte] =
  result = newSeq[byte](s.len)
  for i, c in s:
    result[i] = byte(c)

proc asString(data: seq[byte]): string =
  result = newString(data.len)
  for i, b in data:
    result[i] = char(b)

proc encodeValue(v: ValueRecord): seq[byte] =
  var enc = CborEncoder.init()
  enc.encodeCborValueRecord(v)
  enc.getBytes()

proc hasHighByte(data: seq[byte]): bool =
  for b in data:
    if b >= 0x80'u8:
      return true

proc unhex(s: string): seq[byte] =
  doAssert s.len mod 2 == 0, "data_hex has an odd length: " & s
  for i in countup(0, s.len - 2, 2):
    doAssert s[i] in {'0' .. '9', 'a' .. 'f'} and
      s[i + 1] in {'0' .. '9', 'a' .. 'f'},
      "data_hex is not lowercase hex: " & s
  result = newSeq[byte](s.len div 2)
  for i in 0 ..< result.len:
    result[i] = byte(parseHexInt(s[i * 2 .. i * 2 + 1]))

proc record(path: string) =
  var w = initMultiStreamWriter(path, "json_events_binary").get()
  let p0 = w.registerPath("/wd/main.txt").get()
  let vnBlob = w.registerVarname("blob").get()
  let vnNote = w.registerVarname("note").get()
  doAssert w.registerStep(p0, 1'u64, @[
    VariableValue(varnameId: vnBlob, data: encodeValue(
      ValueRecord(kind: vrkString, text: snow, strTypeId: TypeId(1)))),
    # A value blob that is itself valid UTF-8, so `data` must stay.
    VariableValue(varnameId: vnNote, data: toBytes(utf8Payload)),
  ]).isOk
  doAssert w.registerIOEvent(elkWrite, binaryPayload).isOk
  doAssert w.registerIOEvent(elkRead, toBytes(utf8Payload)).isOk
  doAssert w.close().isOk
  w.closeCtfs()

proc valueNamed(doc: JsonNode, name: string): JsonNode =
  for ev in doc:
    if ev.kind == JObject and ev.hasKey("type") and
        ev["type"].getStr() == "value" and ev.hasKey("varname") and
        ev["varname"].getStr() == name:
      return ev
  doAssert false, "no value event named " & name & " in\n" & $doc

proc ioEvents(doc: JsonNode): seq[JsonNode] =
  for ev in doc:
    if ev.kind == JObject and ev.hasKey("type") and ev["type"].getStr() == "io":
      result.add(ev)

proc expectHex(ev: JsonNode, bytes: seq[byte], what: string) =
  doAssert ev.hasKey("data_hex"),
    what & " has no data_hex field: " & $ev
  let got = unhex(ev["data_hex"].getStr())
  doAssert got == bytes,
    what & " data_hex does not round-trip the recorded bytes:\n  got " &
    $got & "\n  expected " & $bytes

proc expectAbsentData(ev: JsonNode, what: string) =
  doAssert not ev.hasKey("data"),
    what & " kept a data string for bytes that are not valid UTF-8: " & $ev

proc expectData(ev: JsonNode, text, what: string) =
  doAssert ev.hasKey("data"),
    what & " dropped data for a valid UTF-8 payload: " & $ev
  doAssert ev["data"].getStr() == text,
    what & " changed data: " & ev["data"].getStr().escape() &
    " expected " & text.escape()

proc test_json_events_hex_encodes_binary_and_keeps_utf8_data() =
  let dir = createTempDir("ct_print_json_events_binary_", "")
  defer: removeDir(dir)
  let bundle = dir / "binary.ct"
  record(bundle)

  var reader = openNewTrace(bundle).get()
  let vals = reader.valuesForStep(0).get()
  doAssert vals.len == 2, "expected two values, got " & $vals.len
  var blob, note: seq[byte]
  for v in vals:
    let name = reader.varname(v.varnameId).get()
    if name == "blob": blob = v.data
    elif name == "note": note = v.data
  doAssert blob.len > 0 and note.len > 0, "a value was not read back"
  doAssert hasHighByte(blob),
    "the value CBOR has no byte >= 0x80, so it does not exercise the defect"
  doAssert validateUtf8(asString(blob)) >= 0,
    "the value CBOR is valid UTF-8, so copying it into data would not " &
    "produce an invalid document"
  let ios = reader.ioEventCount().get()
  doAssert ios == 2, "expected two I/O events, got " & $ios
  let binary = reader.ioEvent(0).get().data
  let text = reader.ioEvent(1).get().data
  doAssert binary == binaryPayload
  doAssert text == toBytes(utf8Payload)
  doAssert validateUtf8(asString(binary)) >= 0,
    "the binary I/O payload is valid UTF-8"
  doAssert validateUtf8(utf8Payload) < 0,
    "the control payload is not valid UTF-8"

  ensureCtPrint()
  let (output, code) = execCmdEx(
    quoteShell(ctPrintBin) & " --json-events " & quoteShell(bundle))
  doAssert code == 0,
    "ct-print --json-events exited " & $code & ":\n" & output
  let badAt = validateUtf8(output)
  doAssert badAt < 0,
    "ct-print --json-events is not valid UTF-8 at byte " & $badAt &
    " (0x" & toHex(int(output[badAt]), 2) & ")"
  let doc = parseJson(output)

  let blobEv = valueNamed(doc, "blob")
  expectHex(blobEv, blob, "value blob")
  expectAbsentData(blobEv, "value blob")

  let noteEv = valueNamed(doc, "note")
  expectHex(noteEv, note, "value note")
  expectData(noteEv, utf8Payload, "value note")

  let printed = ioEvents(doc)
  doAssert printed.len == 2,
    "expected two I/O events in the document, got " & $printed.len
  expectHex(printed[0], binary, "binary I/O")
  expectAbsentData(printed[0], "binary I/O")
  expectHex(printed[1], text, "UTF-8 I/O")
  expectData(printed[1], utf8Payload, "UTF-8 I/O")
  echo "PASS: --json-events hex-encodes binary blobs and keeps valid UTF-8 data"

test_json_events_hex_encodes_binary_and_keeps_utf8_data()
echo "ALL PASS: test_ct_print_json_events_binary"
