## Every zstd frame this library inflates out of a container has its declared
## content size checked against the limit the reader states, before a buffer
## is sized from it (codetracer-trace-format-spec `internal-files.md`
## §"Chunking and compression of the runtime streams": "a frame that declares
## more is refused by name as a resource error, never decompressed into memory
## the declaration chose").
##
## The containers are real ones, written by this library's own writers, with
## one frame replaced by an eighteen-byte frame that declares 64 GiB of
## content (`frameDeclaring`). Each is refused, and the refusal names the
## declared size and the limit (`ctfs-container.md` §1c); the process's peak
## resident memory stays under 64 MiB throughout. Before the limit, the
## reader sized its buffer from the declaration and allocated what the frame
## said it held. Control: each container a case damages is first read whole,
## unchanged. A chunk whose frame declares no content size at all, and holds
## 96 MiB in 3 KiB, is refused the same way, before any of it is decoded; so
## is a chunk of several frames that declare more than the limit together,
## and a chunk whose frame declares more than a frame of its length can hold
## (RFC 8878 §3.1.1.2), though within the limit.
##
## **The decode sites are a two-sided set** (`DecodeSites`). The routines of
## `src/` that call a zstd decode primitive or read a frame's declared size
## are found by reading the sources, and must be exactly the listed ones: a
## new decode site fails here until it is listed (and given a case below), and
## a listed routine that no longer decodes fails too. A routine that inflates
## zstd data that is not a container's frame (a storage-query response) is
## listed apart, in `OtherInputSites`, with the ceiling it holds instead.
## Each listed routine must call `checkFrameContentSize`, or `checkChunkFrames`
## (a chunk's frames), and each has a case that drives a frame over the limit
## through it.
##
## **A case first offers its site a frame one byte over the limit**, which a
## site without the check allocates harmlessly (a gibibyte, untouched or
## zeroed); only a site that refuses that frame by name is then given the
## 64 GiB one. A regression therefore fails here on the small frame, rather
## than allocating 64 GiB on the machine that runs the test.

import std/[os, osproc, strutils, sets, algorithm]
import results
import codetracer_trace_types
import codetracer_ctfs/[types, container, compact, frame_limit,
  chunked_compressed_table, seekable_zstd, live_reader, page_store,
  zstd_bindings]
import codetracer_trace_writer/[multi_stream_writer, new_trace_reader,
  call_stream, value_stream,
  step_map_builder, span_stream, compact_profile]
import native_decoder
import ct_print_binary
import peak_resident_memory

const
  Declared = 64'u64 shl 30
    ## The content the damaged frames declare: 64 GiB.
  OneOver = MaxFrameContentSize + 1
    ## One byte over the limit: what a case offers its site first.
  RssBound = 64'i64 * 1024 * 1024
  SmallBlocks = 1024'u32
    ## The block size the damaged containers are rebuilt with, the smallest
    ## `ctfs-container.md` §1 allows: it is what keeps them a few kilobytes.
  FewKilobytes = 8192
  SrcDir = currentSourcePath().parentDir.parentDir / "src"

var failures: seq[string]

proc check(cond: bool, what: string) =
  if cond:
    echo "ok:   ", what
  else:
    failures.add(what)
    echo "FAIL: ", what

# ---------------------------------------------------------------------------
# The damaged frame, and containers to put it in
# ---------------------------------------------------------------------------

proc frameDeclaring(size: uint64): seq[byte] =
  ## A complete zstd frame (RFC 8878 §3.1.1) that declares `size` bytes of
  ## content: the magic number, a descriptor with an 8-byte
  ## `Frame_Content_Size` and no single-segment flag, a 1 KiB window, the
  ## size, and one last RLE block of one byte. `ZSTD_getFrameContentSize`
  ## reads `size` off it and `ZSTD_findFrameCompressedSize` its 18 bytes. It
  ## holds one byte, so inflating it would fail -- but a reader that sized a
  ## buffer from it has already allocated what it declares.
  result = @[0x28'u8, 0xB5, 0x2F, 0xFD, 0xC0, 0x00]
  for i in 0 ..< 8:
    result.add byte((size shr (8 * i)) and 0xff)
  result.add [0x0B'u8, 0x00, 0x00, 0x2A]

proc putU32(s: var seq[byte], v: uint32) =
  for i in 0 ..< 4: s.add byte((v shr (8 * i)) and 0xff)

proc putU64(s: var seq[byte], v: uint64) =
  for i in 0 ..< 8: s.add byte((v shr (8 * i)) and 0xff)

proc memberOf(full: openArray[byte], name: string): seq[byte] =
  for m in collectFullProfileMembers(full).get():
    if m.name == name:
      return m.payload
  doAssert false, "the container carries no " & name

proc rebuilt(full: openArray[byte],
    replace: openArray[(string, seq[byte])],
    keep: openArray[string] = []): seq[byte] =
  ## The container `full` in 1 KiB blocks, every member (or every one named
  ## in `keep`) in its order and under its name, with the members named in
  ## `replace` carrying the given bytes instead.
  var c = createCtfs(SmallBlocks, DefaultMaxRootEntries)
  for m in collectFullProfileMembers(full).get():
    if keep.len > 0 and m.name notin keep:
      continue
    var payload = m.payload
    for (name, bytes) in replace:
      if name == m.name:
        payload = bytes
    var f = c.addFile(m.name).get()
    doAssert c.writeToFile(f, payload).isOk
  c.toBytes()

proc recording(steps: int): seq[byte] =
  ## A real recording: `steps` steps with values, one call, two IO events
  ## and a span, as the split-stream writer writes them.
  var w = initMultiStreamWriter("", "frame-limit").get()
  let p = w.registerPath("/src/frame_limit.py").get()
  let f = w.registerFunction("main").get()
  let v = w.registerVarname("i").get()
  doAssert w.registerCall(f, [CallArg(varnameId: v, value: @[0x01'u8])]).isOk
  for i in 0 ..< steps:
    doAssert w.registerStep(p, uint64(1 + i mod 7),
      [VariableValue(varnameId: v, data: @[byte(i and 0x7f)])]).isOk
    if i == 1:
      doAssert w.registerIOEvent(elkWrite, "hello\n".toOpenArrayByte(0, 5)).isOk
      doAssert w.registerIOEvent(elkWrite, "world\n".toOpenArrayByte(0, 5)).isOk
  doAssert w.registerReturn(@[0x00'u8]).isOk
  doAssert w.registerSpan(SpanRecord(spanId: 1, spanType: "request",
    label: "GET /", status: spanStatusOk, startStep: 0,
    endStep: uint64(steps - 1))).isOk
  doAssert w.close().isOk
  result = w.toBytes()
  discard w.closeCtfs()

proc readsWhole(bytes: seq[byte]): string =
  ## "" when the trace reader reads every stream of `bytes` to its end, else
  ## why it does not: the control each case's container must pass.
  var r = openNewTraceFromBytes(bytes)
  if r.isErr: return "open: " & r.unsafeError
  var t = r.get()
  let steps = t.stepCount()
  if steps.isErr: return "steps: " & steps.unsafeError
  for n in 0'u64 ..< steps.get():
    let s = t.step(n)
    if s.isErr: return "step " & $n & ": " & s.unsafeError
  let values = t.valueCount()
  if values.isErr: return "values: " & values.unsafeError
  for n in 0'u64 ..< values.get():
    let s = t.values(n)
    if s.isErr: return "values " & $n & ": " & s.unsafeError
  let calls = t.callCount()
  if calls.isErr: return "calls: " & calls.unsafeError
  for n in 0'u64 ..< calls.get():
    let s = t.call(n)
    if s.isErr: return "call " & $n & ": " & s.unsafeError
  let events = t.ioEventCount()
  if events.isErr: return "events: " & events.unsafeError
  for n in 0'u64 ..< events.get():
    let s = t.ioEvent(n)
    if s.isErr: return "event " & $n & ": " & s.unsafeError
  let (blockSize, maxEntries) = declaredGeometry(bytes)
  let spanReader = initSpanStreamReader(bytes, blockSize, maxEntries)
  if spanReader.isErr: return "spans: " & spanReader.unsafeError
  var spans = spanReader.get()
  for n in 0'u64 ..< spans.count():
    let s = spans.readSpan(n)
    if s.isErr: return "span " & $n & ": " & s.unsafeError
  var map = openStepMapIn(bytes)
  if map.isErr: return "step-map.ns: " & map.unsafeError
  let lines = map.get().loadAll()
  if lines.isErr: return "step-map.ns: " & lines.unsafeError
  ""

proc failureOf[T](r: Result[T, string]): string =
  ## The refusal a reader returned, or "" when it read the input.
  if r.isErr: r.unsafeError else: ""

# ---------------------------------------------------------------------------
# The two-sided set of decode sites
# ---------------------------------------------------------------------------

const
  DecodeSites = [
    ("codetracer_ctfs/chunked_compressed_table.nim",
      "initChunkedCompressedTableReader"),
    ("codetracer_ctfs/chunked_compressed_table.nim", "chunkSlot"),
    ("codetracer_ctfs/compact.nim", "appendFrameContent"),
    ("codetracer_ctfs/page_store.nim", "frameBytes"),
    ("codetracer_ctfs/seekable_zstd.nim", "decompressFrame"),
    ("codetracer_ctfs/seekable_zstd.nim", "decompressAllInto"),
    ("codetracer_ctfs/seekable_zstd.nim", "decompressAll"),
    ("codetracer_trace_writer/exec_stream.nim", "decodeSpecChunkRecordCount"),
    ("codetracer_trace_writer/exec_stream.nim", "chunkSlot"),
    ("codetracer_trace_writer/exec_stream.nim", "checkChunkSize"),
    ("codetracer_trace_writer/record_chunk.nim", "load"),
    ("codetracer_trace_writer/span_stream.nim", "decompressChunkRecords"),
    ("codetracer_trace_writer/step_map_builder.nim", "inflateChunk"),
    ("native_decoder.nim", "decompressZstdFrame"),
  ]
    ## Every routine of `src/` that inflates a zstd frame out of a container
    ## or reads the content size one declares. `zstd_bindings.nim` declares
    ## the primitives and is not a site.
  OtherInputSites = [
    ("codetracer_ctfs/query_protocol.nim", "unwrapResponse"),
  ]
    ## Routines that inflate zstd data that is not a container's frame, and
    ## hold it to a ceiling of their own instead of the frame limit:
    ## `unwrapResponse` inflates a storage-query response, never into more
    ## than the caller's `maxBytes` (`DefaultMaxResponseBytes`, 64 MiB). They
    ## are found by the same reading of the sources, and an entry that no
    ## longer decodes fails like a listed site.
  DecodePrimitives =["ZSTD_decompress", "ZSTD_getFrameContentSize",
    "ZSTD_getDecompressedSize", "ZSTD_findDecompressedSize",
    "ZSTD_getFrameHeader", "zstdDecompressShared", "checkChunkFrames"]
    ## Prefixes, compared as Nim compares identifiers (`nimIdentKey`):
    ## `ZSTD_decompress` covers `ZSTD_decompressDCtx`,
    ## `ZSTD_decompressStream` and every other entry point of that family,
    ## however a call spells them. `checkChunkFrames` reads what a chunk's
    ## frames declare, through the primitives, in `frame_limit.nim`.
  RoutineKeywords = ["proc", "func", "iterator", "template", "method",
    "converter", "macro"]

proc codeOf(line: string, inString: var bool): string =
  ## `line` without its comment, and "" for a line inside a triple-quoted
  ## string; `inString` carries that state from line to line.
  var i = 0
  var quoted = false
  while i < line.len:
    if line.continuesWith("\"\"\"", i):
      inString = not inString
      i += 3
      continue
    if inString:
      inc i
      continue
    let c = line[i]
    if c == '"':
      quoted = not quoted
    elif c == '#' and not quoted:
      break
    result.add c
    inc i
  if inString: result = ""

proc routineStartedBy(code: string): string =
  ## The name of the routine `code` declares, or "".
  let s = code.strip(trailing = false)
  for kw in RoutineKeywords:
    if s.startsWith(kw & " "):
      var name = ""
      for c in s[kw.len + 1 .. ^1].strip(trailing = false):
        if c in {'A'..'Z', 'a'..'z', '0'..'9', '_', '`'}: name.add c
        else: break
      return name.strip(chars = {'`'})
  ""

type Site = tuple[file, routine: string]

proc nimIdentKey(s: string): string =
  ## An identifier as Nim compares it: the first character as written, the
  ## rest lowercased, underscores dropped. `ZSTD_decompressDCtx` and
  ## `ZSTDdecompressdctx` are one routine, and a substring test sees one of
  ## them.
  if s.len == 0: return ""
  result.add s[0]
  for c in s[1 .. ^1]:
    if c != '_': result.add toLowerAscii(c)

proc identifiers(code: string): seq[string] =
  ## The identifier tokens of `code`, each whole: a name that merely contains
  ## a primitive's is not that primitive.
  var token = ""
  for c in code & " ":
    if c in {'A'..'Z', 'a'..'z', '0'..'9', '_', '\x80'..'\xFF'}:
      token.add c
    else:
      if token.len > 0 and token[0] notin {'0'..'9'}: result.add token
      token = ""

proc isPrimitive(token: string): bool =
  let key = nimIdentKey(token)
  for p in DecodePrimitives:
    if key.startsWith(nimIdentKey(p)): return true
  false

proc sitesIn(rel, text: string, found, checked: var HashSet[Site]) =
  ## Add to `found` every `(rel, routine)` of `text` whose code calls a
  ## decode primitive, and to `checked` those whose code calls
  ## `checkFrameContentSize` or `checkChunkFrames`.
  var stack: seq[(int, string)]
  var inString = false
  for raw in text.splitLines():
    let code = codeOf(raw, inString)
    if code.strip().len == 0: continue
    let indent = code.len - code.strip(trailing = false).len
    # `): T =` closes a signature whose parameters ran over several lines;
    # it is still the routine's own line, not the end of it.
    while stack.len > 0 and stack[^1][0] >= indent and
        not code.strip().startsWith(")"):
      discard stack.pop()
    let started = routineStartedBy(code)
    if started.len > 0:
      stack.add((indent, started))
    let routine = if stack.len > 0: stack[^1][1] else: "<module>"
    var tokens = identifiers(code)
    # A routine of that name being declared is not a call of it.
    let declared = tokens.find(started)
    if started.len > 0 and declared >= 0: tokens.delete(declared)
    for t in tokens:
      if isPrimitive(t):
        found.incl((rel, routine))
      if nimIdentKey(t) in [nimIdentKey("checkFrameContentSize"),
          nimIdentKey("checkChunkFrames")]:
        checked.incl((rel, routine))

proc decodeSitesInSources(): tuple[sites: seq[Site], checked: HashSet[Site]] =
  ## Every `(file, routine)` of `src/` whose code calls a decode primitive,
  ## and those of them whose code calls `checkFrameContentSize` or
  ## `checkChunkFrames`.
  var found: HashSet[Site]
  for path in walkDirRec(SrcDir):
    if not path.endsWith(".nim"): continue
    let rel = path.relativePath(SrcDir).replace('\\', '/')
    if rel in ["codetracer_ctfs/zstd_bindings.nim",
        "codetracer_ctfs/frame_limit.nim"]:
      continue
    sitesIn(rel, readFile(path), found, result.checked)
  for s in found: result.sites.add s
  result.sites.sort()

block the_census_compares_identifiers_as_nim_does:
  # Both directions: a call the compiler resolves to a primitive is seen
  # however it is spelled, and a name that only contains a primitive's, or a
  # comment that names one, is not a call.
  check(nimIdentKey("ZSTD_decompressDCtx") == nimIdentKey("ZSTDdecompressdctx"),
    "the identifier key ignores underscores and case after the first letter")
  var found, checked: HashSet[Site]
  sitesIn("probe.nim", "proc spelled(ctx: pointer) =\n" &
    "  discard ZSTDdecompressdctx(ctx, nil, 0, nil, 0)\n" &
    "  discard checkFrame_ContentSize(1, \"x\")\n" &
    "proc contained() =\n" &
    "  discard myZSTD_decompressHelper()\n" &
    "  # ZSTD_decompress is named here and not called\n" &
    "proc ZSTD_getFrameContentSize*(src: pointer): culonglong\n",
    found, checked)
  check(("probe.nim", "spelled") in found,
    "a call spelled without the underscore is a decode site")
  check(("probe.nim", "spelled") in checked,
    "a check spelled with an underscore is the check")
  check(("probe.nim", "contained") notin found,
    "a name that contains a primitive's is not a decode site")
  check(found.len == 1, "a declaration of a primitive is not a call of it")
  var more, moreChecked: HashSet[Site]
  sitesIn("probe.nim", "proc header(src: pointer) =\n" &
    "  discard ZSTD_getFrameHeader(nil, src, 18)\n" &
    "proc summed(src: pointer) =\n" &
    "  discard ZSTD_findDecompressedSize(src, 36)\n" &
    "  discard checkChunkFrames(src, 36, \"x\")\n", more, moreChecked)
  check(("probe.nim", "header") in more and ("probe.nim", "summed") in more,
    "reading a frame header, or summing frames' declarations, is a decode site")
  check(("probe.nim", "summed") in moreChecked,
    "checkChunkFrames is the check of a chunk's frames")

block the_decode_sites_are_the_listed_ones_and_each_checks_the_limit:
  let (inSources, checked) = decodeSitesInSources()
  var listed: seq[Site]
  for (f, r) in DecodeSites: listed.add((f, r))
  listed.sort()
  var other: seq[Site]
  for (f, r) in OtherInputSites: other.add((f, r))
  for s in inSources:
    check(s in listed or s in other, "decode site " & s.file & " " &
      s.routine & " is listed in DecodeSites")
  for s in other:
    check(s in inSources, "other-input decode site " & s.file & " " &
      s.routine & " still decodes")
    check(s notin listed, s.file & " " & s.routine &
      " is listed once, as a container site or as another input's")
  for s in listed:
    check(s in inSources, "listed decode site " & s.file & " " & s.routine &
      " still decodes")
    check(s in checked, s.file & " " & s.routine &
      " calls checkFrameContentSize or checkChunkFrames")

# ---------------------------------------------------------------------------
# The cases: one per decode site, each over a real container
# ---------------------------------------------------------------------------

proc namesTheLimit(refusal: string, declared: uint64): bool =
  "frame content limit" in refusal and $declared in refusal and
    $MaxFrameContentSize in refusal

proc refused(site: string, run: proc (declared: uint64): string,
    large = Declared) =
  ## Drive `site` with a frame one byte over the limit, then -- only if that
  ## was refused by name -- with one that declares `large`.
  let small = run(OneOver)
  check(namesTheLimit(small, OneOver), site & ": a frame declaring " &
    $OneOver & " bytes is refused by name (got: " & small & ")")
  if not namesTheLimit(small, OneOver):
    echo "      (", site, ": the ", large, "-byte frame is not tried)"
    return
  let big = run(large)
  check(namesTheLimit(big, large), site & ": a frame declaring " & $large &
    " bytes is refused by name (got: " & big & ")")
  check(peakResidentBytes() < RssBound, site & ": peak resident memory " &
    $peakResidentBytes() & " bytes is under " & $RssBound)

let base = recording(5)
let twoChunks = recording(4100)
  ## 4,100 steps: two `steps.dat` chunks of the normative 4,096 records.

block the_containers_the_cases_damage_read_whole:
  check(readsWhole(base) == "", "the recording reads whole: " &
    readsWhole(base))
  check(readsWhole(twoChunks) == "", "the two-chunk recording reads whole: " &
    readsWhole(twoChunks))
  # ...and so do they rebuilt in 1 KiB blocks, as every case rebuilds them:
  # a refusal below is the damaged frame's, not the rebuild's.
  check(readsWhole(rebuilt(base, [])) == "",
    "the recording rebuilt in 1 KiB blocks reads whole: " &
    readsWhole(rebuilt(base, [])))
  check(readsWhole(rebuilt(twoChunks, [])) == "",
    "the two-chunk recording rebuilt in 1 KiB blocks reads whole: " &
    readsWhole(rebuilt(twoChunks, [])))

# The headline case: a container of a few kilobytes whose one steps.dat
# chunk declares 64 GiB.
const StepStreamMembers = ["meta.dat", "steps.dat", "steps.idx"]
block a_container_of_a_few_kilobytes_declaring_64_GiB:
  let intact = rebuilt(base, [], StepStreamMembers)
  var r = openNewTraceFromBytes(intact)
  check(r.isOk and r.get().stepCount().get() == 5,
    "the step stream alone, in 1 KiB blocks, reads its 5 steps")
  let bomb = rebuilt(base, [("steps.dat", frameDeclaring(Declared))],
    StepStreamMembers)
  check(bomb.len <= FewKilobytes, "the container whose one chunk declares " &
    "64 GiB is a few kilobytes: " & $bomb.len & " bytes")

# exec_stream.decodeSpecChunkRecordCount: the last steps.dat chunk, which the
# reader inflates at open to count its records.
refused("steps.dat, its last chunk (opening the step stream)",
  proc (declared: uint64): string =
    let bytes = rebuilt(base, [("steps.dat", frameDeclaring(declared))],
      StepStreamMembers)
    var r = openNewTraceFromBytes(bytes)
    if r.isErr: return r.unsafeError
    failureOf(r.get().stepCount()))

# exec_stream.chunkSlot: a chunk before the last, inflated when read.
refused("steps.dat, a chunk before the last (reading step 0)",
  proc (declared: uint64): string =
    let idx = memberOf(twoChunks, "steps.idx")
    let dat = memberOf(twoChunks, "steps.dat")
    let second = int(readU64LE(idx, 12))
    var newDat = frameDeclaring(declared)
    newDat.add dat[second .. ^1]
    var newIdx = idx[0 ..< 4]
    newIdx.putU64(0)
    newIdx.putU64(uint64(frameDeclaring(declared).len))
    let bytes = rebuilt(twoChunks, [("steps.dat", newDat), ("steps.idx", newIdx)])
    var r = openNewTraceFromBytes(bytes)
    if r.isErr: return r.unsafeError
    var t = r.get()
    let n = t.stepCount()
    if n.isErr: return n.unsafeError
    failureOf(t.step(0)))

# record_chunk.load: values.dat, calls.dat and events.dat.
for (stream, member) in [("values", "values.dat"), ("calls", "calls.dat"),
    ("events", "events.dat")]:
  refused(member & ", its last chunk",
    proc (declared: uint64): string =
      let bytes = rebuilt(base, [(member, frameDeclaring(declared))])
      var r = openNewTraceFromBytes(bytes)
      if r.isErr: return r.unsafeError
      var t = r.get()
      case stream
      of "values": failureOf(t.valueCount())
      of "calls": failureOf(t.callCount())
      else: failureOf(t.ioEventCount()))

# span_stream.decompressChunkRecords.
refused("spans.dat, a chunk (reading span 0)",
  proc (declared: uint64): string =
    let bytes = rebuilt(base, [("spans.dat", frameDeclaring(declared))])
    let r = initSpanStreamReader(bytes, SmallBlocks)
    if r.isErr: return r.unsafeError
    var spans = r.get()
    failureOf(spans.readSpan(0)))

# step_map_builder.inflateChunk: a step-map.ns chunk, in a whole-map load and
# in a lookup.
proc stepMapWithFrame(declared: uint64): seq[byte] =
  ## `base`'s step map with its one chunk's frame replaced.
  let m = memberOf(base, StepMapFileName)
  doAssert readU32LE(m, 6) == 1, "the recording's step map has one chunk"
  result = m[0 ..< StepMapHeaderSize + StepMapChunkEntrySize]
  result.add frameDeclaring(declared)

refused("step-map.ns, a chunk (loading the whole map)",
  proc (declared: uint64): string =
    let bytes = rebuilt(base, [(StepMapFileName, stepMapWithFrame(declared))])
    var r = openStepMapIn(bytes)
    if r.isErr: return r.unsafeError
    failureOf(r.get().loadAll()))

refused("step-map.ns, a chunk (looking one line up)",
  proc (declared: uint64): string =
    let bytes = rebuilt(base, [(StepMapFileName, stepMapWithFrame(declared))])
    var r = openStepMapIn(bytes)
    if r.isErr: return r.unsafeError
    var map = r.get()
    failureOf(map.lookup(0, 1)))

# compact.appendFrameContent: the body of a container stored under the
# whole-file zstd scheme, which every reader reconstructs before it reads.
proc wholeFileBody(declared: uint64): string =
  let (profile, compactImage, _) = selectProfile(base, 1'u64 shl 20).get()
  doAssert profile == cpCompact, "the recording converts to compact"
  var stored = storeImage(compactImage, wfcZstd).get()
  doAssert openNewTraceFromBytes(stored).isOk,
    "the container under whole-file zstd reads"
  stored.setLen(V6HeaderSize)
  stored.add frameDeclaring(declared)
  failureOf(openNewTraceFromBytes(stored))

refused("a whole-file zstd body (opening the container)", wholeFileBody)

# compact.appendFrameContent again: converting a full container to compact.
proc convertedToCompact(declared: uint64): string =
  let bytes = rebuilt(base, [("steps.dat", frameDeclaring(declared))])
  failureOf(compactMembersOf(bytes))

refused("steps.dat, converting the container to compact", convertedToCompact)

# chunked_compressed_table: the reader of a table of fixed-size records.
proc tableOf(records: int, chunkSize: uint32): seq[byte] =
  var c = createCtfs()
  var w = initChunkedCompressedTableWriter(c, "table", 8, chunkSize).get()
  for i in 0 ..< records:
    var rec: array[8, byte]
    rec[0] = byte(i)
    doAssert c.append(w, rec).isOk
  doAssert c.flush(w).isOk
  c.toBytes()

refused("a chunked table, its last chunk (opening it)",
  proc (declared: uint64): string =
    let table = tableOf(3, 4)
    doAssert initChunkedCompressedTableReader(table, "table", 8).isOk
    let bytes = rebuilt(table, [("table.dat", frameDeclaring(declared))])
    failureOf(initChunkedCompressedTableReader(bytes, "table", 8,
      SmallBlocks)))

refused("a chunked table, a chunk before the last (reading record 0)",
  proc (declared: uint64): string =
    let table = tableOf(3, 2)
    let idx = memberOf(table, "table.idx")
    let dat = memberOf(table, "table.dat")
    let second = int(readU64LE(idx, 12))
    var newDat = frameDeclaring(declared)
    newDat.add dat[second .. ^1]
    var newIdx = idx[0 ..< 4]
    newIdx.putU64(0)
    newIdx.putU64(uint64(frameDeclaring(declared).len))
    let bytes = rebuilt(table, [("table.dat", newDat), ("table.idx", newIdx)])
    var r = initChunkedCompressedTableReader(bytes, "table", 8, SmallBlocks)
    if r.isErr: return r.unsafeError
    var t = r.get()
    var rec: array[8, byte]
    failureOf(t.read(0, rec)))

# page_store.frameBytes: a frame of the page store's heap, whose size the
# heap index declares too.
proc pageStoreFrame(declared: uint64): string =
  var c = createCtfs(maxRootEntries = 0)
  var ps = createPageStore(c).get()
  var digest: PageDigest
  digest[15] = 1
  var page = newSeq[byte](4096)
  page[0] = 7
  doAssert ps.storePage(digest, page).get().isNew
  doAssert ps.seal(c).isOk
  let store = c.toBytes()
  let hzi = memberOf(store, PageStoreHzi)
  var newHzi = hzi[0 ..< HziHeaderSize]
  newHzi.putU64(0)
  newHzi.putU64(declared)
  var image = new seq[byte]
  image[] = rebuilt(store, [(PageStoreHzd, frameDeclaring(declared)),
    (PageStoreHzi, newHzi)])
  var rd = openImageReader(image)
  if rd.isErr: return rd.unsafeError
  var r = rd.get()
  var reader = openPageStoreReader(r)
  failureOf(reader.pageBytes(r, 0))

refused("cppages.hzd, a frame (reading page 0)", pageStoreFrame)

# seekable_zstd: a frame whose seek-table entry declares its size. The entry
# is a u32, so the large arm declares 4 GiB - 1 rather than 64 GiB.
proc seekableDeclaring(declared: uint64): seq[byte] =
  var enc = newSeekableZstdEncoder(frameThreshold = 64)
  enc.write([1'u8, 2, 3, 4, 5, 6, 7, 8])
  result = enc.finish()
  doAssert initSeekableZstdDecoder(result).get().decompressAll().isOk
  # One frame: its entry (compressed u32, decompressed u32) is just before
  # the 9-byte footer.
  doAssert initSeekableZstdDecoder(result).get().frameCount() == 1
  let at = result.len - 9 - 8 + 4
  for i in 0 ..< 4:
    result[at + i] = byte((uint32(declared) shr (8 * i)) and 0xff)

proc seekableFrame(declared: uint64): string =
  let dec = initSeekableZstdDecoder(seekableDeclaring(declared))
  if dec.isErr: return dec.unsafeError
  failureOf(dec.get().decompressFrame(0))

proc seekableAll(declared: uint64): string =
  let dec = initSeekableZstdDecoder(seekableDeclaring(declared))
  if dec.isErr: return dec.unsafeError
  failureOf(dec.get().decompressAll())

proc seekableAllInto(declared: uint64): string =
  let dec = initSeekableZstdDecoder(seekableDeclaring(declared))
  if dec.isErr: return dec.unsafeError
  # The buffer is a few bytes; the length claims what the table declares,
  # so nothing but the checks stands between the frame and the write.
  var buf: array[16, byte]
  failureOf(dec.get().decompressAllInto(addr buf[0], int(declared)))

refused("a seekable-zstd frame (decompressFrame)", seekableFrame,
  large = uint64(high(uint32)))
refused("a seekable-zstd frame (decompressAll)", seekableAll,
  large = uint64(high(uint32)))
refused("a seekable-zstd frame (decompressAllInto a caller's buffer)",
  seekableAllInto, large = uint64(high(uint32)))

# native_decoder.decompressZstdFrame: an MCR thread stream's frame.
proc mcrThreadFrame(declared: uint64): string =
  var c = createCtfs()
  var meta = c.addFile("meta.dat").get()
  doAssert c.writeToFile(meta, memberOf(base, "meta.dat")).isOk
  var stream = c.addFile("t00000000000").get()
  doAssert c.writeToFile(stream, frameDeclaring(declared)).isOk
  failureOf(decodeNativeDocument(c.toBytes(), NativeOpts()))

refused("an MCR thread stream's frame (decoding the bundle)", mcrThreadFrame)

# ---------------------------------------------------------------------------
# A frame outside a chunk that declares more than its length can hold
# ---------------------------------------------------------------------------

# A site that inflates one frame that is not a runtime stream's chunk holds
# it to its length as well: a frame of `n` bytes holds less than
# `n * MaxContentPerFrameByte` bytes (RFC 8878 §3.1.1.2), and a site that
# sized its buffer from a larger declaration within the limit allocated, and
# zeroed, what the declaration chose -- 256 MiB from one 18-byte frame in an
# MCR thread stream. The canary declares 4 MiB, which a site without the
# check allocates harmlessly; only once it is refused by name is the site
# given a frame that declares the limit itself.
proc refusedOutOfProportion(site: string,
    run: proc (declared: uint64): string) =
  const Canary = 4'u64 shl 20
  proc named(refusal: string, declared: uint64): bool =
    ("declares " & $declared & " bytes of content in ") in refusal and
      "can hold" in refusal
  let small = run(Canary)
  check(named(small, Canary), site & ": a frame declaring " & $Canary &
    " bytes, more than its length holds, is refused by name (got: " & small &
    ")")
  if not named(small, Canary):
    echo "      (", site, ": the frame declaring the limit is not tried)"
    return
  let big = run(MaxFrameContentSize)
  check(named(big, MaxFrameContentSize), site & ": a frame declaring " &
    $MaxFrameContentSize & " bytes, the limit, is refused by name (got: " &
    big & ")")
  check(peakResidentBytes() < RssBound, site & ": peak resident memory " &
    $peakResidentBytes() & " bytes is under " & $RssBound)

refusedOutOfProportion("a whole-file zstd body (opening the container)",
  wholeFileBody)
refusedOutOfProportion("steps.dat, converting the container to compact",
  convertedToCompact)
refusedOutOfProportion("cppages.hzd, a frame (reading page 0)",
  pageStoreFrame)
refusedOutOfProportion("a seekable-zstd frame (decompressFrame)",
  seekableFrame)
refusedOutOfProportion("a seekable-zstd frame (decompressAll)", seekableAll)
refusedOutOfProportion(
  "a seekable-zstd frame (decompressAllInto a caller's buffer)",
  seekableAllInto)
refusedOutOfProportion("an MCR thread stream's frame (decoding the bundle)",
  mcrThreadFrame)

# ---------------------------------------------------------------------------
# A chunk's frame that declares no content size
# ---------------------------------------------------------------------------

# Every chunk is one frame "so that the frame declares its content size
# (`Frame_Content_Size` present)", and a reader sizes the chunk's buffer from
# that declaration after checking it against the limit: a frame that declares
# none leaves nothing to check, and is refused before any of it is decoded.
# The frame below holds 96 MiB of content in 3 KiB, which a reader that
# decoded it to find its size would hold. The control for each case is its
# container intact, read whole above.

proc undeclaredFrame(blocks: int): seq[byte] =
  ## A zstd frame with no `Frame_Content_Size` field and no single-segment
  ## flag, a 128 KiB window, and `blocks` RLE blocks of 128 KiB in four bytes
  ## each: 96 MiB of content at 768 blocks.
  result = @[0x28'u8, 0xB5, 0x2F, 0xFD, 0x00, 7'u8 shl 3]
  for b in 0 ..< blocks:
    let last = if b + 1 == blocks: 1'u32 else: 0'u32
    let header = (uint32(128 * 1024) shl 3) or (1'u32 shl 1) or last
    result.add [byte(header and 0xff), byte((header shr 8) and 0xff),
      byte((header shr 16) and 0xff), 0x2A'u8]

let undeclared = undeclaredFrame(768)

proc declaresNoSize(refusal: string): bool =
  "declares no Frame_Content_Size" in refusal

proc refusedUndeclared(site, names: string, run: proc (): string) =
  ## `run` reads a container whose chunk is `undeclared`; its refusal must
  ## say the frame declares no size and name the chunk with `names`.
  let refusal = run()
  check(declaresNoSize(refusal) and names in refusal, site &
    ": a frame that declares no content size is refused by name (got: " &
    refusal & ")")
  check(peakResidentBytes() < RssBound, site & ": peak resident memory " &
    $peakResidentBytes() & " bytes is under " & $RssBound)

block a_container_of_a_few_kilobytes_whose_chunk_declares_no_size:
  let bytes = rebuilt(base, [("steps.dat", undeclared)], StepStreamMembers)
  check(bytes.len <= FewKilobytes, "the container whose one chunk declares " &
    "no size and holds 96 MiB is a few kilobytes: " & $bytes.len & " bytes")
  refusedUndeclared("steps.dat, its last chunk (opening the step stream)",
    "steps.dat: the last chunk",
    proc (): string =
      var r = openNewTraceFromBytes(bytes)
      if r.isErr: return r.unsafeError
      failureOf(r.get().stepCount()))

refusedUndeclared("steps.dat, a chunk before the last (reading step 0)",
  "chunk 0",
  proc (): string =
    let idx = memberOf(twoChunks, "steps.idx")
    let dat = memberOf(twoChunks, "steps.dat")
    let second = int(readU64LE(idx, 12))
    var newDat = undeclared
    newDat.add dat[second .. ^1]
    var newIdx = idx[0 ..< 4]
    newIdx.putU64(0)
    newIdx.putU64(uint64(undeclared.len))
    let bytes = rebuilt(twoChunks, [("steps.dat", newDat),
      ("steps.idx", newIdx)])
    var r = openNewTraceFromBytes(bytes)
    if r.isErr: return r.unsafeError
    var t = r.get()
    let n = t.stepCount()
    if n.isErr: return n.unsafeError
    failureOf(t.step(0)))

for (stream, member, names) in [("values", "values.dat", "value chunk"),
    ("calls", "calls.dat", "call chunk"),
    ("events", "events.dat", "event chunk")]:
  refusedUndeclared(member & ", its last chunk", names,
    proc (): string =
      let bytes = rebuilt(base, [(member, undeclared)])
      var r = openNewTraceFromBytes(bytes)
      if r.isErr: return r.unsafeError
      var t = r.get()
      case stream
      of "values": failureOf(t.valueCount())
      of "calls": failureOf(t.callCount())
      else: failureOf(t.ioEventCount()))

refusedUndeclared("spans.dat, a chunk (reading span 0)", "spans.dat: a chunk",
  proc (): string =
    let bytes = rebuilt(base, [("spans.dat", undeclared)])
    let r = initSpanStreamReader(bytes, SmallBlocks)
    if r.isErr: return r.unsafeError
    var spans = r.get()
    failureOf(spans.readSpan(0)))

refusedUndeclared("step-map.ns, a chunk (loading the whole map)",
  "step-map.ns: chunk 0",
  proc (): string =
    let m = memberOf(base, StepMapFileName)
    var map = m[0 ..< StepMapHeaderSize + StepMapChunkEntrySize]
    map.add undeclared
    let bytes = rebuilt(base, [(StepMapFileName, map)])
    var r = openStepMapIn(bytes)
    if r.isErr: return r.unsafeError
    failureOf(r.get().loadAll()))

# ---------------------------------------------------------------------------
# A chunk of several frames that declare more than the limit together
# ---------------------------------------------------------------------------

# A chunk is one frame, and a reader sizes its buffer from its declaration. A
# chunk of several frames is not one a writer makes, but what its frames
# declare together is what one inflation of it holds: one whose frames
# declare more than the limit together is refused by name before any buffer
# is sized, as one frame that declares more is. Each frame below declares no
# more than the limit on its own. The canary is two frames that declare one
# byte over it together, the first of them one byte, so a reader that sized
# the chunk from its first frame alone allocates one byte; the large case is
# 64 frames that each declare the whole limit, refused at the second, where
# the total reaches twice it.

const TwiceTheLimit = 2 * MaxFrameContentSize

proc framesTogether(total: uint64): seq[byte] =
  ## Frames that declare `total` bytes together, `OneOver` or
  ## `TwiceTheLimit`, each within the limit on its own.
  if total == OneOver:
    result = frameDeclaring(1)
    result.add frameDeclaring(MaxFrameContentSize)
  else:
    doAssert total == TwiceTheLimit
    for _ in 0 ..< 64: result.add frameDeclaring(MaxFrameContentSize)

proc withFirstChunk(full: openArray[byte], dat, idx: string,
    chunk: seq[byte]): seq[byte] =
  ## `full` with the first chunk of `dat` (indexed by `idx`, a section-7
  ## index) replaced by `chunk`, the chunks after it kept.
  let i = memberOf(full, idx)
  let d = memberOf(full, dat)
  let second = int(readU64LE(i, 12))
  var newDat = chunk
  newDat.add d[second .. ^1]
  var newIdx = i[0 ..< 4]
  newIdx.putU64(0)
  newIdx.putU64(uint64(chunk.len))
  for c in 2 ..< (i.len - 4) div 8:
    newIdx.putU64(readU64LE(i, 4 + 8 * c) - uint64(second) + uint64(chunk.len))
  rebuilt(full, [(dat, newDat), (idx, newIdx)])

proc stepMapWithChunk(chunk: seq[byte]): seq[byte] =
  ## `base`'s step map with its one chunk replaced by `chunk`.
  let m = memberOf(base, StepMapFileName)
  doAssert readU32LE(m, 6) == 1, "the recording's step map has one chunk"
  result = m[0 ..< StepMapHeaderSize + StepMapChunkEntrySize]
  result.add chunk

block a_container_of_a_few_kilobytes_whose_chunk_is_frames_declaring_past_the_limit:
  let bytes = rebuilt(base, [("steps.dat", framesTogether(TwiceTheLimit))],
    StepStreamMembers)
  check(bytes.len <= FewKilobytes, "the container whose one chunk is 64 " &
    "frames each declaring 1 GiB is a few kilobytes: " & $bytes.len & " bytes")

proc refusedTogether(site: string, run: proc (chunk: seq[byte]): string) =
  ## `site` driven with frames that declare more than the limit together:
  ## one byte more, then twice it.
  refused(site & ", frames together",
    proc (declared: uint64): string =
      let refusal = run(framesTogether(declared))
      if "together" in refusal: refusal
      else: "not refused as frames together: " & refusal,
    large = TwiceTheLimit)

# ---------------------------------------------------------------------------
# A chunk's frame that declares more than its length can hold
# ---------------------------------------------------------------------------

# A zstd block holds at most 128 KiB, and the densest block, an RLE block,
# spends four bytes on it (RFC 8878 §3.1.1.2): a frame of `n` bytes holds
# less than `n * MaxContentPerFrameByte` bytes. A frame that declares more,
# though within the limit, declares content it does not hold, and a reader
# that sized its buffer from it, or decoded it to find out, held what the
# declaration chose. It is refused by name, from its header, before any
# buffer is sized. The canary is eighteen bytes that declare one byte more
# than eighteen bytes can hold; the large case is a frame of 3086 bytes that
# declares the limit itself and holds 96 MiB.

const PastWhatEighteenBytesHold = 18 * MaxContentPerFrameByte + 1

proc hollowFrame(declared: uint64, blocks: int): seq[byte] =
  ## A zstd frame with an 8-byte `Frame_Content_Size` of `declared`, a 128 KiB
  ## window, and `blocks` RLE blocks of 128 KiB in four bytes each: 96 MiB in
  ## 3086 bytes at 768 blocks.
  result = @[0x28'u8, 0xB5, 0x2F, 0xFD, 0xC0, 7'u8 shl 3]
  for i in 0 ..< 8:
    result.add byte((declared shr (8 * i)) and 0xff)
  for b in 0 ..< blocks:
    let last = if b + 1 == blocks: 1'u32 else: 0'u32
    let header = (uint32(128 * 1024) shl 3) or (1'u32 shl 1) or last
    result.add [byte(header and 0xff), byte((header shr 8) and 0xff),
      byte((header shr 16) and 0xff), 0x2A'u8]

let hollow = hollowFrame(MaxFrameContentSize, 768)

proc namesWhatItCanHold(refusal: string, declared: uint64, len: int): bool =
  ("declares " & $declared & " bytes of content in " & $len & " bytes") in
    refusal and "can hold" in refusal

proc refusedHollow(site, names: string, run: proc (chunk: seq[byte]): string) =
  ## `run` reads a container whose chunk is the canary, then -- only if that
  ## was refused by name -- `hollow`. Each refusal names the chunk with
  ## `names`, the declaration and the frame's length.
  let small = run(frameDeclaring(PastWhatEighteenBytesHold))
  let smallNamed = namesWhatItCanHold(small, PastWhatEighteenBytesHold, 18) and
    names in small
  check(smallNamed, site & ": eighteen bytes declaring " &
    $PastWhatEighteenBytesHold & " bytes are refused by name (got: " &
    small & ")")
  if not smallNamed:
    echo "      (", site, ": the 3086-byte frame is not tried)"
    return
  let big = run(hollow)
  check(namesWhatItCanHold(big, MaxFrameContentSize, hollow.len) and
    names in big, site & ": 3086 bytes declaring " & $MaxFrameContentSize &
    " bytes are refused by name (got: " & big & ")")
  check(peakResidentBytes() < RssBound, site & ": peak resident memory " &
    $peakResidentBytes() & " bytes is under " & $RssBound)

block a_container_of_a_few_kilobytes_whose_chunk_declares_more_than_it_holds:
  check(hollow.len == 3086, "the frame that declares 1 GiB and holds 96 MiB " &
    "is 3086 bytes: " & $hollow.len)
  let bytes = rebuilt(base, [("steps.dat", hollow)], StepStreamMembers)
  check(bytes.len <= FewKilobytes, "the container whose one chunk is that " &
    "frame is a few kilobytes: " & $bytes.len & " bytes")

# Each chunk site, driven both ways: by frames that declare more than the
# limit together, and by a frame that declares more than it can hold.
proc stepsLastChunk(chunk: seq[byte]): string =
  let bytes = rebuilt(base, [("steps.dat", chunk)], StepStreamMembers)
  var r = openNewTraceFromBytes(bytes)
  if r.isErr: return r.unsafeError
  failureOf(r.get().stepCount())

proc stepsChunkBeforeTheLast(chunk: seq[byte]): string =
  let bytes = withFirstChunk(twoChunks, "steps.dat", "steps.idx", chunk)
  var r = openNewTraceFromBytes(bytes)
  if r.isErr: return r.unsafeError
  var t = r.get()
  let n = t.stepCount()
  if n.isErr: return n.unsafeError
  failureOf(t.step(0))

proc stepsChunkUnderTheStepMap(chunk: seq[byte]): string =
  ## A chunk before the last, whose frames a step map's bound reads, without
  ## decoding them, to check `steps.idx`'s `chunk_size` against.
  failureOf(openStepMapIn(
    withFirstChunk(twoChunks, "steps.dat", "steps.idx", chunk)))

# exec_stream.checkChunkSize: that chunk, read for the step map's bound.
refused("steps.dat, a chunk before the last (opening the step map)",
  proc (declared: uint64): string =
    stepsChunkUnderTheStepMap(frameDeclaring(declared)))

proc recordStreamChunk(stream, member: string):
    proc (chunk: seq[byte]): string =
  result = proc (chunk: seq[byte]): string =
    let bytes = rebuilt(base, [(member, chunk)])
    var r = openNewTraceFromBytes(bytes)
    if r.isErr: return r.unsafeError
    var t = r.get()
    case stream
    of "values": failureOf(t.valueCount())
    of "calls": failureOf(t.callCount())
    else: failureOf(t.ioEventCount())

proc spansChunk(chunk: seq[byte]): string =
  let bytes = rebuilt(base, [("spans.dat", chunk)])
  let r = initSpanStreamReader(bytes, SmallBlocks)
  if r.isErr: return r.unsafeError
  var spans = r.get()
  failureOf(spans.readSpan(0))

proc stepMapChunk(chunk: seq[byte]): string =
  let bytes = rebuilt(base, [(StepMapFileName, stepMapWithChunk(chunk))])
  var r = openStepMapIn(bytes)
  if r.isErr: return r.unsafeError
  failureOf(r.get().loadAll())

proc tableLastChunk(chunk: seq[byte]): string =
  let bytes = rebuilt(tableOf(3, 4), [("table.dat", chunk)])
  failureOf(initChunkedCompressedTableReader(bytes, "table", 8, SmallBlocks))

proc tableChunkBeforeTheLast(chunk: seq[byte]): string =
  let bytes = withFirstChunk(tableOf(3, 2), "table.dat", "table.idx", chunk)
  var r = initChunkedCompressedTableReader(bytes, "table", 8, SmallBlocks)
  if r.isErr: return r.unsafeError
  var t = r.get()
  var rec: array[8, byte]
  failureOf(t.read(0, rec))

proc valuesChunkBeforeTheLast(chunk: seq[byte]): string =
  let bytes = withFirstChunk(twoChunks, "values.dat", "values.idx", chunk)
  var r = openNewTraceFromBytes(bytes)
  if r.isErr: return r.unsafeError
  failureOf(r.get().values(0))

type ChunkRead = proc (chunk: seq[byte]): string {.closure.}

let chunkSites: seq[(string, string, ChunkRead)] = @[
    ("steps.dat, its last chunk (opening the step stream)",
      "steps.dat: the last chunk", ChunkRead(stepsLastChunk)),
    ("steps.dat, a chunk before the last (reading step 0)",
      "steps.dat: chunk 0", ChunkRead(stepsChunkBeforeTheLast)),
    ("steps.dat, a chunk before the last (opening the step map)",
      "steps.dat: chunk 0", ChunkRead(stepsChunkUnderTheStepMap)),
    ("values.dat, its last chunk", "value chunk 0",
      recordStreamChunk("values", "values.dat")),
    ("values.dat, a chunk before the last (reading step 0's values)",
      "value chunk 0", ChunkRead(valuesChunkBeforeTheLast)),
    ("calls.dat, its last chunk", "call chunk 0",
      recordStreamChunk("calls", "calls.dat")),
    ("events.dat, its last chunk", "event chunk 0",
      recordStreamChunk("events", "events.dat")),
    ("spans.dat, a chunk (reading span 0)", "spans.dat: a chunk",
      ChunkRead(spansChunk)),
    ("step-map.ns, a chunk (loading the whole map)", "step-map.ns: chunk 0",
      ChunkRead(stepMapChunk)),
    ("a chunked table, its last chunk (opening it)", "table.dat: chunk 0",
      ChunkRead(tableLastChunk)),
    ("a chunked table, a chunk before the last (reading record 0)",
      "table.dat: chunk 0", ChunkRead(tableChunkBeforeTheLast))]

# A chunk of several frames is one before the last, a step map's, or a
# chunked table's: a reader ends the last chunk of a runtime stream, and a
# span chunk, where its frame ends (`ctfs-container.md` §7, "Derived
# Information": the last chunk ends at the end of its own frame while the
# stream may grow), so those hold one frame whatever follows it.
const SeveralFrames = ["steps.dat, a chunk before the last (reading step 0)",
  "steps.dat, a chunk before the last (opening the step map)",
  "values.dat, a chunk before the last (reading step 0's values)",
  "step-map.ns, a chunk (loading the whole map)",
  "a chunked table, its last chunk (opening it)",
  "a chunked table, a chunk before the last (reading record 0)"]

for (site, names, run) in chunkSites:
  if site in SeveralFrames:
    refusedTogether(site, run)
  refusedHollow(site, names, run)

# The control: a chunk of several frames that declare less than the limit
# together, each its own content's size, reads -- every record of it. The
# recording's first steps.dat chunk, split over two frames.
proc inflated(frame: openArray[byte]): seq[byte] =
  let size = ZSTD_getFrameContentSize(unsafeAddr frame[0], csize_t(frame.len))
  doAssert size != ZSTD_CONTENTSIZE_UNKNOWN and size != ZSTD_CONTENTSIZE_ERROR
  result = newSeq[byte](int(size))
  let got = ZSTD_decompress(addr result[0], csize_t(result.len),
    unsafeAddr frame[0], csize_t(frame.len))
  doAssert ZSTD_isError(got) == 0 and int(got) == result.len

proc deflated(content: openArray[byte]): seq[byte] =
  ## `content` as one frame that declares its size (the one-shot API's).
  result = newSeq[byte](int(ZSTD_compressBound(csize_t(content.len))))
  let n = ZSTD_compress(addr result[0], csize_t(result.len),
    unsafeAddr content[0], csize_t(content.len), 3)
  doAssert ZSTD_isError(n) == 0
  result.setLen(int(n))

block a_chunk_of_frames_under_the_limit_reads:
  let idx = memberOf(twoChunks, "steps.idx")
  let dat = memberOf(twoChunks, "steps.dat")
  let content = inflated(dat[0 ..< int(readU64LE(idx, 12))])
  let half = content.len div 2
  var split = deflated(content[0 ..< half])
  split.add deflated(content[half .. ^1])
  let bytes = withFirstChunk(twoChunks, "steps.dat", "steps.idx", split)
  check(readsWhole(bytes) == "", "a steps.dat chunk of two frames that " &
    "declare less than the limit together reads whole: " & readsWhole(bytes))
  var whole = openNewTraceFromBytes(twoChunks).get()
  var r = openNewTraceFromBytes(bytes)
  check(r.isOk and r.get().stepCount().get() == whole.stepCount().get(),
    "...and holds every step the recording does")

# ct-print, which every recorder's tests shell out to: before the limit it
# aborted out of memory on this container, sizing a buffer for the 64 GiB.
# Now its reader refuses the frame, and ct-print does with a stream it cannot
# read what it does by design (`--full` reports its count as -1 and goes on).
block ct_print_no_longer_allocates_what_the_frame_declares:
  let path = getTempDir() / "frame_content_limit_steps.ct"
  writeFile(path, cast[string](rebuilt(base,
    [("steps.dat", frameDeclaring(Declared))])))
  let (output, code) = execCmdEx(quoteShell(ensureCtPrint()) & " --full " &
    quoteShell(path))
  check("out of memory" notin output,
    "ct-print --full does not run out of memory on the 64 GiB frame (exit " &
    $code & ")")
  check(namesTheLimit(output, Declared) or "\"steps\": -1" in output,
    "ct-print --full refuses the steps stream: " &
    output[0 ..< min(output.len, 400)])
  removeFile(path)

check(peakResidentBytes() < RssBound, "peak resident memory over the whole " &
  "run is " & $peakResidentBytes() & " bytes, under " & $RssBound)

if failures.len > 0:
  echo "\n", failures.len, " FAILED:"
  for f in failures: echo "  - ", f
  quit(1)
echo "ALL PASS test_frame_content_limit"
