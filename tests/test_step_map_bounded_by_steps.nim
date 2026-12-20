## A step map's `step_count`, and every step id it holds, are bounded by the
## records `steps.idx` says `steps.dat` holds (codetracer-trace-format-spec
## `internal-files.md` §"`step-map.ns`", "Reading": a step id names a record
## of `steps.dat`, so a reader "refuses a `step_count`, or an id, beyond the
## records `steps.idx` says `steps.dat` holds; that bound comes from another
## member, so a run's `repeat` cannot make the map expand past the
## recording").
##
## The containers are real recordings written by this library's writer, with
## their `step-map.ns` replaced by a map built here: well-formed, its chunk a
## real zstd frame, but declaring more step ids than the recording has
## records. Before the bound, a map whose one line declared a run of 2^40 ids
## made `loadAll` grow its id list to 2^40 ids (8 TiB) and a lookup of the line
## size one as large, and the process aborted out of memory. Each is now
## refused by name, naming the value and the bound (`ctfs-container.md` §1c),
## with the process's peak resident memory under 64 MiB.
##
## **A case first offers its map one id past the bound**, which a reader
## without the bound decodes harmlessly; only a reader that refuses that map
## by name is then given the one with 2^40 ids. A regression therefore fails
## here on the small map, rather than aborting the test.
##
## Controls: the recordings' own maps open and read unchanged through the
## container, in the full and the compact profile and under whole-file zstd,
## including a recording whose step ids skip the records that are not steps
## (a thread switch, a source-reload marker), and the maps that reach exactly
## the last record are read.
##
## The bound counts every chunk of `steps.dat` but the last at `steps.idx`'s
## `chunk_size` records, without decoding them, so the reader first checks
## `chunk_size` against what those chunks can hold: every such chunk holds
## exactly `chunk_size` records (`internal-files.md` §"Chunking and
## compression of the runtime streams") and a record is at least one byte. A
## `chunk_size` past a chunk's content is refused by name before the bound is
## trusted: one million first, harmless to a reader that accepts it, and only
## then the largest a `u32` holds, behind a map whose run of 2^32 ids that
## bound would admit.

import std/strutils
import results
import codetracer_ctfs/[types, container, compact, zstd_bindings]
import codetracer_trace_writer/[multi_stream_writer, step_map_builder,
  exec_stream, step_encoding, varint, compact_profile]
import peak_resident_memory

const
  Huge = 1'u64 shl 40
    ## The repeat, and the count, the damaged maps declare.
  RssBound = 64'i64 * 1024 * 1024
  SmallBlocks = 1024'u32
    ## The block size the containers are rebuilt with, the smallest
    ## `ctfs-container.md` §1 allows: it keeps them a few kilobytes.
  FewKilobytes = 8192
  Members = ["meta.dat", "steps.dat", "steps.idx", "step-map.ns"]
    ## What a container needs for its step map to be read and bounded.

var failures: seq[string]

proc check(cond: bool, what: string) =
  if cond:
    echo "ok:   ", what
  else:
    failures.add(what)
    echo "FAIL: ", what

# ---------------------------------------------------------------------------
# Recordings, and maps to put in them
# ---------------------------------------------------------------------------

proc recording(steps: int): seq[byte] =
  ## `steps` steps of path 0, cycling over lines 1..7, as the writer records
  ## them.
  var w = initMultiStreamWriter("", "step-map-bound").get()
  doAssert w.registerPath("/src/bound.py").get() == 0
  for i in 0 ..< steps:
    doAssert w.registerStep(0, uint64(1 + i mod 7), []).isOk
  doAssert w.close().isOk
  result = w.toBytes()
  discard w.closeCtfs()

proc recordingWithRecordsThatAreNotSteps(): seq[byte] =
  ## Steps around a thread switch and a source-reload marker: each occupies a
  ## record of `steps.dat` and is not a step, so the step ids skip them, and
  ## the last step's id is the index of the last record.
  var w = initMultiStreamWriter("", "step-map-bound").get()
  doAssert w.enableLineCountTable().isOk   # a path's second version needs it
  doAssert w.declareSourceReload().isOk     # and a marker, the declaration
  let v1 = w.registerPath("/src/reloaded.py", lineCount = 20).get()
  doAssert w.registerStep(v1, 1, []).isOk          # record 0
  doAssert w.registerThreadSwitch(1).isOk          # record 1
  doAssert w.registerStep(v1, 2, []).isOk          # record 2
  let v2 = w.registerPathVersion("/src/reloaded.py", 30).get()
  doAssert w.registerSourceReload([SourceReloadChange(oldPathId: v1,
    newPathId: v2, generation: 2)]).isOk           # record 3
  doAssert w.registerStep(v2, 1, []).isOk          # record 4
  doAssert w.registerStep(v2, 5, []).isOk          # record 5
  doAssert w.close().isOk
  result = w.toBytes()
  discard w.closeCtfs()

proc rebuilt(full: openArray[byte],
    replace: openArray[(string, seq[byte])] = []): seq[byte] =
  ## The step stream and step map of `full`, in a container of 1 KiB blocks,
  ## with the members named in `replace` carrying the given bytes instead.
  var c = createCtfs(SmallBlocks, DefaultMaxRootEntries)
  for m in collectFullProfileMembers(full).get():
    if m.name notin Members:
      continue
    var payload = m.payload
    for (name, bytes) in replace:
      if name == m.name:
        payload = bytes
    var f = c.addFile(m.name).get()
    doAssert c.writeToFile(f, payload).isOk
  c.toBytes()

proc memberOf(full: openArray[byte], name: string): seq[byte] =
  for m in collectFullProfileMembers(full).get():
    if m.name == name:
      return m.payload
  doAssert false, "the recording has no " & name

proc withChunkSize(idx: seq[byte], chunkSize: uint32): seq[byte] =
  ## `idx`, a `steps.idx`, with `chunkSize` in place of its own.
  result = idx
  for i in 0 ..< 4:
    result[i] = byte((chunkSize shr (8 * i)) and 0xff)

proc recordsOf(container: openArray[byte]): uint64 =
  ## The records of `steps.dat`, read by the step stream's own reader: the
  ## bound the step map must keep to, found without the step map's code.
  let (blockSize, maxEntries) = declaredGeometry(container)
  initExecStreamReader(container, int(blockSize), int(maxEntries),
    allowSourceReload = true).get().totalEvents()

proc put(m: var seq[byte], v: uint64, n: int) =
  for i in 0 ..< n: m.add(byte((v shr (8 * i)) and 0xff))

proc mapOf(line: uint32, runs: openArray[(uint64, uint64)],
    stepCount: uint64, count = 0'u64): seq[byte] =
  ## A well-formed one-chunk `step-map.ns` holding line `(0, line)` with these
  ## `(gap, repeat)` runs, its count the runs' repeats added up (or `count`),
  ## and a header that says it holds `stepCount` step ids.
  var content: seq[byte]
  encodeVarint(0, content)
  encodeVarint(uint64(line), content)
  var total = 0'u64
  for (_, rep) in runs: total += rep
  encodeVarint(if count == 0: total else: count, content)
  for (gap, rep) in runs:
    encodeVarint(gap, content)
    encodeVarint(rep, content)
  var frame = newSeq[byte](int(ZSTD_compressBound(csize_t(content.len))))
  let flen = ZSTD_compress(addr frame[0], csize_t(frame.len),
    unsafeAddr content[0], csize_t(content.len), 3)
  doAssert ZSTD_isError(flen) == 0
  frame.setLen(int(flen))
  result.put(0x53544D50'u64, 4); result.put(2, 2); result.put(1, 4)
  result.put(1, 4); result.put(1, 4); result.put(stepCount, 8)
  result.put(0, 8); result.put(0, 8); result.put(uint64(line), 4)
  result.add(frame)

proc readsAll(container: openArray[byte]): Result[StepMapIndex, string] =
  ## The step map of `container`, opened through the container, loaded whole,
  ## and its first line looked up: the first refusal, or the loaded index.
  var r = ? openStepMapIn(container)
  let all = ? r.loadAll()
  if all.len > 0:
    discard ? r.lookup(all.pathId(0), uint64(all.line(0)))
  ok(all)

proc failureOf[T](r: Result[T, string]): string =
  if r.isErr: r.unsafeError else: ""

proc refused(site: string, records: uint64,
    run: proc (k: uint64): string, names: proc (refusal: string,
      k: uint64): bool) =
  ## Drive `site` with a map that declares `records + 1` of whatever the case
  ## declares, then -- only if that was refused by name -- with one that
  ## declares 2^40.
  let small = run(records + 1)
  check(names(small, records + 1), site & ", declaring " & $(records + 1) &
    ": refused by name (got: " & small & ")")
  if not names(small, records + 1):
    echo "      (", site, ": the map declaring 2^40 is not tried)"
    return
  let big = run(Huge)
  check(names(big, Huge), site & ", declaring 2^40: refused by name (got: " &
    big & ")")
  check(peakResidentBytes() < RssBound, site & ": peak resident memory " &
    $peakResidentBytes() & " bytes is under " & $RssBound)

# ---------------------------------------------------------------------------
# Controls: the recordings' own maps read unchanged
# ---------------------------------------------------------------------------

let base = rebuilt(recording(5))
let records = recordsOf(base)

block the_recordings_maps_read_unchanged:
  check(records == 5, "the five-step recording's steps.dat holds 5 records: " &
    $records)
  let all = readsAll(base)
  check(all.isOk, "its step map reads through the container: " &
    failureOf(all))
  if all.isOk:
    check(all.get().ids.len == 5 and all.get().len == 5,
      "its 5 step ids on 5 lines read back")
  var r = openStepMapIn(base)
  check(r.isOk and r.get().stepRecords == records,
    "the map is bounded by the recording's " & $records & " records")
  # Several chunks, a hot line, ids up to the last record.
  let big = rebuilt(recording(100_000))
  let bigAll = readsAll(big)
  check(bigAll.isOk and bigAll.get().ids.len == 100_000,
    "a 100,000-step recording's map reads whole: " & failureOf(bigAll))
  # A thread switch and a reload marker are records but not steps.
  let gaps = rebuilt(recordingWithRecordsThatAreNotSteps())
  check(recordsOf(gaps) == 6,
    "the recording with a thread switch and a reload marker holds 6 records: " &
    $recordsOf(gaps))
  let gapsAll = readsAll(gaps)
  check(gapsAll.isOk, "its step map reads: " & failureOf(gapsAll))
  if gapsAll.isOk:
    var ids = gapsAll.get().ids
    var maxId = -1'i64
    for id in ids: maxId = max(maxId, id)
    check(ids.len == 4 and maxId == 5,
      "its 4 step ids skip the records that are not steps, up to the last " &
      "record, 5: " & $ids)
  # The same recordings in the compact profile, and under whole-file zstd.
  for (what, full) in [("five-step", recording(5)),
      ("thread switch and reload", recordingWithRecordsThatAreNotSteps())]:
    let (profile, compactImage, _) = selectProfile(full, 1'u64 shl 20).get()
    check(profile == cpCompact, what & ": the recording converts to compact")
    check(readsAll(compactImage).isOk, what & ": its compact container's " &
      "map reads: " & failureOf(readsAll(compactImage)))
    let stored = storeImage(compactImage, wfcZstd).get()
    check(readsAll(stored).isOk, what & ": under whole-file zstd too: " &
      failureOf(readsAll(stored)))

block maps_that_reach_exactly_the_last_record_read:
  # step_count equal to the records, and an id that is the last record.
  let atBound = rebuilt(recording(5), [("step-map.ns",
    mapOf(3, [(1'u64, records)], records))])
  check(readsAll(atBound).isOk, "a map of all " & $records &
    " records' ids reads: " & failureOf(readsAll(atBound)))
  let lastId = rebuilt(recording(5), [("step-map.ns",
    mapOf(3, [(records, 1'u64)], 1))])
  let lastAll = readsAll(lastId)
  check(lastAll.isOk and lastAll.get().ids == @[int64(records) - 1],
    "a map whose one id is the last record, " & $(records - 1) & ", reads: " &
    failureOf(lastAll))

# ---------------------------------------------------------------------------
# The refusals
# ---------------------------------------------------------------------------

block a_container_of_a_few_kilobytes_with_a_run_of_2_40:
  let bomb = rebuilt(recording(5), [("step-map.ns",
    mapOf(3, [(1'u64, Huge)], Huge))])
  check(bomb.len <= FewKilobytes, "the container whose step map declares a " &
    "run with repeat 2^40 is a few kilobytes: " & $bomb.len & " bytes")

# A header that says the lists hold more ids than the recording has records:
# refused when the map is opened, before any chunk is read.
refused("a step_count past the records (opening the map)", records,
  proc (k: uint64): string =
    failureOf(readsAll(rebuilt(recording(5), [("step-map.ns",
      mapOf(3, [(1'u64, k)], k))]))),
  proc (refusal: string, k: uint64): bool =
    "step_count " & $k in refusal and
      "beyond the " & $records & " records" in refusal)

# The same map read by its bytes, with the bound given.
refused("a step_count past the records (the map's bytes, bound given)",
  records,
  proc (k: uint64): string =
    failureOf(openStepMap(mapOf(3, [(1'u64, k)], k), records)),
  proc (refusal: string, k: uint64): bool =
    "step_count " & $k in refusal and
      "beyond the " & $records & " records" in refusal)

# A header within the bound whose one line counts, and runs, past it: the
# line's count is refused before any id is written, in a whole load and in a
# lookup of the line.
proc countPast(k: uint64): seq[byte] =
  rebuilt(recording(5), [("step-map.ns", mapOf(3, [(1'u64, k)], records))])

refused("a line's count and run past the header (loading the whole map)",
  records,
  proc (k: uint64): string =
    var r = openStepMapIn(countPast(k))
    if r.isErr: return r.unsafeError
    failureOf(r.get().loadAll()),
  proc (refusal: string, k: uint64): bool =
    "has count " & $k in refusal and "step_count " & $records in refusal)

refused("a line's count and run past the header (looking the line up)",
  records,
  proc (k: uint64): string =
    var r = openStepMapIn(countPast(k))
    if r.isErr: return r.unsafeError
    var map = r.get()
    failureOf(map.lookup(0, 3)),
  proc (refusal: string, k: uint64): bool =
    "has count " & $k in refusal and "step_count " & $records in refusal)

# A map within every count whose one id is past the last record: refused when
# its chunk is read, in a whole load and in a lookup.
proc idPast(gap: uint64): seq[byte] =
  rebuilt(recording(5), [("step-map.ns", mapOf(3, [(gap, 1'u64)], 1))])

refused("a step id past the records (loading the whole map)", records,
  proc (k: uint64): string =
    var r = openStepMapIn(idPast(k))
    if r.isErr: return r.unsafeError
    failureOf(r.get().loadAll()),
  proc (refusal: string, k: uint64): bool =
    "gap " & $k in refusal and "past the " & $records & " records" in refusal)

refused("a step id past the records (looking the line up)", records,
  proc (k: uint64): string =
    var r = openStepMapIn(idPast(k))
    if r.isErr: return r.unsafeError
    var map = r.get()
    failureOf(map.lookup(0, 3)),
  proc (refusal: string, k: uint64): bool =
    "gap " & $k in refusal and "past the " & $records & " records" in refusal)

# The bound holds in a compact container and under whole-file zstd, whose
# step stream is stored rather than framed.
refused("a step_count past the records (a compact container, whole-file zstd)",
  records,
  proc (k: uint64): string =
    let full = rebuilt(recording(5), [("step-map.ns",
      mapOf(3, [(1'u64, k)], k))])
    let converted = selectProfile(full, 1'u64 shl 20)
    if converted.isErr: return converted.unsafeError
    let (_, compactImage, _) = converted.get()
    let compactRefusal = failureOf(readsAll(compactImage))
    let stored = storeImage(compactImage, wfcZstd)
    if stored.isErr: return stored.unsafeError
    let storedRefusal = failureOf(readsAll(stored.get()))
    if compactRefusal != storedRefusal:
      return "the compact container and its whole-file form disagree: " &
        compactRefusal & " / " & storedRefusal
    compactRefusal,
  proc (refusal: string, k: uint64): bool =
    "step_count " & $k in refusal and
      "beyond the " & $records & " records" in refusal)

# `steps.idx`'s `chunk_size` past what a chunk before the last can hold.
block a_chunk_size_more_than_the_chunks_hold:
  let twoChunks = recording(4100)
  let idx = memberOf(twoChunks, "steps.idx")
  check(idx.len == 4 + 2 * 8 and readsAll(rebuilt(twoChunks)).isOk,
    "control: the 4,100-step recording's steps.dat is two chunks, and its " &
    "map reads: " & failureOf(readsAll(rebuilt(twoChunks))))
  proc says(chunkSize: uint64): string =
    "chunk_size " & $chunkSize & " is more records than chunk 0 of steps.dat holds"
  let canary = rebuilt(twoChunks, [("steps.idx", withChunkSize(idx, 1_000_000))])
  let small = failureOf(readsAll(canary))
  check(says(1_000_000) in small, "a chunk_size of one million is refused " &
    "by name (got: " & small & ")")
  # The compact profile stores the chunks as their content: the same bound.
  let converted = selectProfile(canary, 1'u64 shl 20)
  check(converted.isOk, "the recording with that chunk_size converts to " &
    "compact: " & failureOf(converted))
  if converted.isOk:
    let compactRefusal = failureOf(readsAll(converted.get()[1]))
    check(says(1_000_000) in compactRefusal and "it holds" in compactRefusal,
      "in a compact container too, naming the chunk's stored content (got: " &
      compactRefusal & ")")
  if says(1_000_000) notin small:
    echo "      (the chunk_size of ", high(uint32), " is not tried)"
  else:
    let huge = 1'u64 shl 32
    let bomb = rebuilt(twoChunks, [("steps.idx", withChunkSize(idx,
      high(uint32))), ("step-map.ns", mapOf(3, [(1'u64, huge)], huge))])
    check(bomb.len <= FewKilobytes, "the container whose chunk_size is " &
      $high(uint32) & " is a few kilobytes: " & $bomb.len & " bytes")
    let big = failureOf(readsAll(bomb))
    check(says(uint64(high(uint32))) in big, "a chunk_size of " &
      $high(uint32) & " is refused by name (got: " & big & ")")
    check(peakResidentBytes() < RssBound, "a chunk_size past what the " &
      "chunks hold: peak resident memory " & $peakResidentBytes() &
      " bytes is under " & $RssBound)

block a_smaller_chunk_size_that_the_chunks_hold_reads:
  # A chunk_size a writer chose below the 4096 records the format names,
  # which every chunk but the last holds, reads: the check refuses records a
  # chunk cannot hold, not a chunk_size other than the format's. Control for
  # the refusal above.
  for chunkSize in [1, 2, 7]:
    var w = initMultiStreamWriter("", "step-map-bound", chunkSize).get()
    doAssert w.registerPath("/src/bound.py").get() == 0
    for i in 0 ..< 20:
      doAssert w.registerStep(0, uint64(1 + i mod 5), []).isOk
    doAssert w.close().isOk
    let bytes = w.toBytes()
    discard w.closeCtfs()
    let idx = memberOf(bytes, "steps.idx")
    var stated = 0'u32
    for i in 0 ..< 4: stated = stated or (uint32(idx[i]) shl (8 * i))
    check(stated == uint32(chunkSize) and idx.len > 4 + 2 * 8,
      "chunk_size " & $chunkSize & ": steps.idx states it, over more than " &
      "two chunks (chunk_size " & $stated & ", " & $idx.len & " bytes)")
    let all = readsAll(bytes)
    check(all.isOk and recordsOf(bytes) == 20 and all.get().ids.len == 20,
      "chunk_size " & $chunkSize & ": the map reads, every one of the 20 " &
      "steps: " & failureOf(all))

check(peakResidentBytes() < RssBound, "peak resident memory over the whole " &
  "run is " & $peakResidentBytes() & " bytes, under " & $RssBound)

if failures.len > 0:
  echo "\n", failures.len, " FAILED:"
  for f in failures: echo "  - ", f
  quit(1)
echo "ALL PASS test_step_map_bounded_by_steps"
