when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions]

{.push raises: [].}

## Tests for the fully-qualified interning-key primitive (IC-M1).
##
## Spec: codetracer-specs/Planned-Features/Interning-Table-Coexistence.md §§2,3,5.
##
## No mocks: every assertion runs against a real Ctfs container, the real
## VariableRecordTable backing, and the real reader read-path.

import std/json
import results
import codetracer_trace_types
import codetracer_ctfs
import codetracer_trace_writer/interning_table
import codetracer_trace_writer/meta_dat
import native_decoder
import native_bundle_encoding

# ---------------------------------------------------------------------------
# test_qualified_ids_are_distinct_by_construction
# ---------------------------------------------------------------------------

proc test_qualified_ids_are_distinct_by_construction() {.raises: [].} =
  var ctfs = createCtfs()
  let writerRes = initInterningTableWriter(ctfs, "funcs")
  doAssert writerRes.isOk, "initInterningTableWriter failed: " & writerRes.error
  var w = writerRes.get()

  # Two producers minting the same bare name under different qualifiers.
  let nativeRes = ctfs.ensureQualifiedId(w, "native", "main")
  doAssert nativeRes.isOk, "ensureQualifiedId(native) failed: " & nativeRes.error
  let nativeId = nativeRes.get()

  let gdscriptRes = ctfs.ensureQualifiedId(w, "gdscript", "main")
  doAssert gdscriptRes.isOk, "ensureQualifiedId(gdscript) failed: " & gdscriptRes.error
  let gdscriptId = gdscriptRes.get()

  doAssert nativeId != gdscriptId,
    "two qualifiers of the same bare name must be distinct ids: " &
    $nativeId & " vs " & $gdscriptId

  # A genuine repeat of (native, main) dedups to the FIRST id.
  let nativeAgainRes = ctfs.ensureQualifiedId(w, "native", "main")
  doAssert nativeAgainRes.isOk
  doAssert nativeAgainRes.get() == nativeId,
    "repeat of (native,main) must dedup to the first id: got " &
    $nativeAgainRes.get() & " expected " & $nativeId

  doAssert w.count() == 2,
    "only two distinct entries expected, got " & $w.count()

  echo "PASS: test_qualified_ids_are_distinct_by_construction"

# ---------------------------------------------------------------------------
# test_empty_qualifier_is_byte_identical
# ---------------------------------------------------------------------------

proc internedBytes(baseName: string,
    fill: proc(ctfs: var Ctfs, w: var InterningTableWriter) {.raises: [].}):
    seq[byte] {.raises: [].} =
  var ctfs = createCtfs()
  let writerRes = initInterningTableWriter(ctfs, baseName)
  doAssert writerRes.isOk, "initInterningTableWriter failed: " & writerRes.error
  var w = writerRes.get()
  fill(ctfs, w)
  ctfs.toBytes()

proc test_empty_qualifier_is_byte_identical() {.raises: [].} =
  # The composite payload for an empty qualifier is the BARE name, without
  # the qualified marker.
  let payload = qualifiedPayload("", "main")
  doAssert payload == "main",
    "empty-qualifier payload must be the bare name, got '" & payload & "'"

  # ensureId(name) and ensureQualifiedId("", name) must intern identically.
  let entries = ["main", "foo", "bar", "helper", "res://x.gd"]

  proc fillBare(ctfs: var Ctfs, w: var InterningTableWriter) {.raises: [].} =
    for e in entries:
      let r = ctfs.ensureId(w, e)
      doAssert r.isOk, "ensureId failed: " & r.error

  proc fillEmptyQualified(ctfs: var Ctfs, w: var InterningTableWriter) {.raises: [].} =
    for e in entries:
      let r = ctfs.ensureQualifiedId(w, "", e)
      doAssert r.isOk, "ensureQualifiedId failed: " & r.error

  let bareBytes = internedBytes("funcs", fillBare)
  let emptyQualBytes = internedBytes("funcs", fillEmptyQualified)

  # Back-compat proof: a table built only with empty-qualifier interns is
  # byte-identical to the table built with the pre-change bare `ensureId`.
  doAssert bareBytes == emptyQualBytes,
    "empty-qualifier container must be byte-identical to the bare-name container: " &
    $bareBytes.len & " vs " & $emptyQualBytes.len & " bytes"

  echo "PASS: test_empty_qualifier_is_byte_identical"

# ---------------------------------------------------------------------------
# test_split_interning_payload
# ---------------------------------------------------------------------------

proc splitOk(payload: string): tuple[qualifier, name: string] {.raises: [].} =
  let r = decodeInterningPayload(payload)
  doAssert r.isOk, "decodeInterningPayload refused " & $payload.len &
    " byte(s): " & r.error
  r.get()

proc test_split_interning_payload() {.raises: [].} =
  # The qualified form: 0x00, the qualifier length (LEB128), the qualifier,
  # the name.
  let p1 = qualifiedPayload("native", "main")
  doAssert p1 == "\x00\x06nativemain", "qualified layout: " & $p1.len
  let q1 = splitOk(p1)
  doAssert q1.qualifier == "native", "qualifier: '" & q1.qualifier & "'"
  doAssert q1.name == "main", "name: '" & q1.name & "'"

  let q2 = splitOk("main")
  doAssert q2.qualifier == "", "bare payload must yield empty qualifier"
  doAssert q2.name == "main", "bare payload name: '" & q2.name & "'"

  # A qualifier with a sub-origin, and a name that is itself empty.
  let q3 = splitOk(qualifiedPayload("native:libfoo", ""))
  doAssert q3.qualifier == "native:libfoo"
  doAssert q3.name == ""

  # No byte is reserved: 0x1f is part of a bare name, and of a qualifier or
  # name in the qualified form.
  let q4 = splitOk("dir/a\x1fb.c")
  doAssert q4.qualifier == "" and q4.name == "dir/a\x1fb.c",
    "a bare name containing 0x1f must not be split"
  let q5 = splitOk(qualifiedPayload("na\x1ftive", "x\x1fy.c"))
  doAssert q5.qualifier == "na\x1ftive" and q5.name == "x\x1fy.c"

  # A bare name beginning with 0x00 is stored qualified, with an empty
  # qualifier, and reads back as itself.
  let nulName = "\x00leading-nul"
  let p6 = qualifiedPayload("", nulName)
  doAssert p6 == "\x00\x00" & nulName, "leading-0x00 name layout"
  let q6 = splitOk(p6)
  doAssert q6.qualifier == "" and q6.name == nulName

  # A qualifier longer than 127 bytes takes a multi-byte length.
  var longQual = newString(200)
  for i in 0 ..< longQual.len: longQual[i] = char(ord('a') + i mod 26)
  let p7 = qualifiedPayload(longQual, "n")
  doAssert p7[1] == '\xC8' and p7[2] == '\x01', "two-byte LEB128 length"
  let q7 = splitOk(p7)
  doAssert q7.qualifier == longQual and q7.name == "n"

  # Malformed qualified payloads are refused, not guessed at.
  doAssert decodeInterningPayload("\x00").isErr,
    "a marker with no length must be refused"
  doAssert decodeInterningPayload("\x00\x80").isErr,
    "a truncated length must be refused"
  doAssert decodeInterningPayload("\x00\x05abc").isErr,
    "a qualifier length past the end must be refused"

  echo "PASS: test_split_interning_payload"

# ---------------------------------------------------------------------------
# test_split_interning_payload_keeps_its_tuple_signature
# ---------------------------------------------------------------------------

proc test_split_interning_payload_keeps_its_tuple_signature() {.raises: [].} =
  # Downstream callers destructure the result and compare it with a tuple;
  # both forms must keep compiling against the old signature.
  let (q, n) = splitInterningPayload(qualifiedPayload("gdscript", "res://x.gd"))
  doAssert q == "gdscript" and n == "res://x.gd"
  doAssert splitInterningPayload("dir/a\x1fb.c") ==
    (qualifier: "", name: "dir/a\x1fb.c")
  # A payload decodeInterningPayload refuses comes back whole, as a bare name.
  doAssert splitInterningPayload("\x00\x05abc") ==
    (qualifier: "", name: "\x00\x05abc")
  echo "PASS: test_split_interning_payload_keeps_its_tuple_signature"

# ---------------------------------------------------------------------------
# test_roundtrip_through_variable_record_table
# ---------------------------------------------------------------------------

proc test_roundtrip_through_variable_record_table() {.raises: [].} =
  var ctfs = createCtfs()
  let writerRes = initInterningTableWriter(ctfs, "funcs")
  doAssert writerRes.isOk, "initInterningTableWriter failed: " & writerRes.error
  var w = writerRes.get()

  # A mix of qualified and unqualified keys, in intern order.
  let keys = @[
    ("native", "main"),
    ("gdscript", "main"),
    ("native:libfoo", "main"),
    ("", "standalone"),
    ("gdscript:autoload/Game", "_ready"),
  ]
  var ids: seq[uint64] = @[]
  for (qual, name) in keys:
    let r = ctfs.ensureQualifiedId(w, qual, name)
    doAssert r.isOk, "ensureQualifiedId failed for (" & qual & "," & name & "): " & r.error
    ids.add(r.get())

  # Serialize and read back through the real VariableRecordTable read-path.
  let rawBytes = ctfs.toBytes()
  let readerRes = initInterningTableReader(rawBytes, "funcs")
  doAssert readerRes.isOk, "initInterningTableReader failed: " & readerRes.error
  let reader = readerRes.get()

  doAssert reader.count() == uint64(keys.len),
    "reader count: " & $reader.count() & " expected " & $keys.len

  for i in 0 ..< keys.len:
    let readRes = reader.readById(ids[i])
    doAssert readRes.isOk, "readById failed for id " & $ids[i] & ": " & readRes.error
    let payload = readRes.get()

    # The stored payload must equal the composite payload we intended.
    let (expectedQual, expectedName) = keys[i]
    doAssert payload == qualifiedPayload(expectedQual, expectedName),
      "payload mismatch at id " & $ids[i] & ": got '" & payload & "'"

    # And splitting it must recover the original (qualifier, name).
    let (gotQual, gotName) = splitOk(payload)
    doAssert gotQual == expectedQual,
      "recovered qualifier mismatch at id " & $ids[i] & ": '" & gotQual & "'"
    doAssert gotName == expectedName,
      "recovered name mismatch at id " & $ids[i] & ": '" & gotName & "'"

  echo "PASS: test_roundtrip_through_variable_record_table"

# ---------------------------------------------------------------------------
# test_qualified_wrappers_on_trace_interning_tables
# ---------------------------------------------------------------------------

proc test_qualified_wrappers_on_trace_interning_tables() {.raises: [].} =
  var ctfs = createCtfs()
  let tablesRes = initTraceInterningTables(ctfs)
  doAssert tablesRes.isOk, "initTraceInterningTables failed: " & tablesRes.error
  var tables = tablesRes.get()

  let a = ctfs.ensureQualifiedFunctionId(tables, "native", "main")
  doAssert a.isOk
  let b = ctfs.ensureQualifiedFunctionId(tables, "gdscript", "main")
  doAssert b.isOk
  doAssert a.get() != b.get(),
    "qualified wrapper must keep the two mains distinct"

  # Bare wrapper stays available and shares the same table/id space.
  let c = ctfs.ensureFunctionId(tables, "main")
  doAssert c.isOk
  doAssert c.get() != a.get() and c.get() != b.get(),
    "bare 'main' is a third, empty-qualifier entry"

  doAssert tables.funcs.count() == 3

  echo "PASS: test_qualified_wrappers_on_trace_interning_tables"

# ---------------------------------------------------------------------------
# test_path_containing_0x1f_reads_back_whole
# ---------------------------------------------------------------------------

const PathWithUnitSeparator = "dir/a\x1fb.c"
  ## A legal POSIX file name: every byte but `/` and NUL may appear in one.

proc nativeDecoderPaths(entries: openArray[(string, string)]): seq[string]
    {.raises: [].} =
  ## Write a standalone native bundle whose `paths.dat` interns `entries`
  ## (qualifier, path) in order, and return the path list `native_decoder`
  ## reads back from it.
  var ctfs = createCtfs()
  let meta = writeMetaDatToBuffer(
    TraceMetadata(recordingId: "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb",
      workdir: "/w", program: "/w/prog", args: @[]),
    recorderId = "mcr")
  var metaFile = ctfs.addFile("meta.dat").get()
  doAssert ctfs.writeToFile(metaFile, meta).isOk
  var tables = initTraceInterningTables(ctfs).get()
  for (qualifier, path) in entries:
    let r = ctfs.ensureQualifiedPathId(tables, qualifier, path)
    doAssert r.isOk, "interning (" & qualifier & ", " & path & "): " & r.error
  var t0 = ctfs.addFile(threadFileName(0'u32)).get()
  doAssert ctfs.writeToFile(t0,
    encodeEventHeader(0'u16, 26'u32, 0'u32, 1'u64, 100'u64)).isOk
  let image = ctfs.toBytes()
  ctfs.closeCtfs()

  let docR = decodeNativeDocument(image, NativeOpts())
  doAssert docR.isOk, "decodeNativeDocument: " & docR.error
  try:
    for p in docR.get().header["paths"]:
      result.add(p.getStr())
  except KeyError:
    doAssert false, "the decoded document has no `paths`"

proc test_path_containing_0x1f_reads_back_whole() {.raises: [].} =
  # Controls first, so that a red subject is known not to be a broken
  # bundle: a path without 0x1f, and a qualified entry, whose path-list
  # entry is its name.
  let controls = nativeDecoderPaths([("", "dir/plain.c"),
    ("native", "dir/x.c")])
  doAssert controls == @["dir/plain.c", "dir/x.c"],
    "controls read back as " & $controls
  echo "ok:   controls (a plain path; (native, dir/x.c)) read back unchanged"

  # The subject: an unqualified path whose bytes include 0x1f.
  let got = nativeDecoderPaths([("", PathWithUnitSeparator)])
  doAssert got == @[PathWithUnitSeparator],
    "a path containing 0x1f must read back whole; got " & $got

  # All three in one table.
  let mixed = nativeDecoderPaths([
    ("", "dir/plain.c"),
    ("native", "dir/x.c"),
    ("", PathWithUnitSeparator),
  ])
  doAssert mixed == @["dir/plain.c", "dir/x.c", PathWithUnitSeparator],
    "mixed table read back as " & $mixed

  echo "PASS: test_path_containing_0x1f_reads_back_whole"

# Run all tests
test_qualified_ids_are_distinct_by_construction()
test_empty_qualifier_is_byte_identical()
test_split_interning_payload()
test_split_interning_payload_keeps_its_tuple_signature()
test_roundtrip_through_variable_record_table()
test_qualified_wrappers_on_trace_interning_tables()
test_path_containing_0x1f_reads_back_whole()
