## The path id behind `trace_writer_register_path_with_line_lengths` and
## `trace_writer_register_path_with_line_count`.
##
## Both entry points return a status, and their success value is 0, which is
## also the first path's id. A caller that needs the id asks
## `trace_writer_current_path_id`. Reading the status as the id is what made
## the Rust adapter's `register_path_with_line_*` return `PathId(0)` for every
## path. That is right for the first path of a fresh trace and for no other.
## The adapter now asks `trace_writer_current_path_id` after a successful
## registration, so this file pins the answer it gets.
##
## What is asserted here, and why each one can fail:
##
##   1. Through either entry point, in each `paths.dat` layout (the bare
##      record, Layout A and the line-count table), the first path registered
##      into a fresh trace is id 0, and later paths are 1 and 2 (the
##      control). The status is 0 for all three, so it is not the id.
##      `trace_writer_current_path_id` answers each id, registering a path
##      again keeps it, `paths.dat` holds the paths at those ids, and a step
##      at line L of each reads back as (id, L). The steps run in the reverse
##      of registration order, so ids taken from first use would differ.
##   2. A first registration whose id is not 0: a step interned another path
##      before it, and `trace_writer_current_path_id` answers 1, not 0.
##   3. Registering a path again after a new version of it was minted leaves
##      it at the new version, which is what a step on it gets.
##
## No mocks: the container is produced by the real C entry points and read
## back through the reader's C entry points.

include codetracer_trace_writer_ffi

{.pop.}

const
  Program = "ffi_register_path_with_line_path_ids"
  First = "/src/first.py"
  Second = "/src/second.py"
  Third = "/src/third.py"
  LinesPerFile = 20'u64

type Layout = enum
  bare          ## `register_path_with_line_lengths` on a line-only writer
  columnAware   ## `register_path_with_line_lengths` on a column-aware writer
  lineCountTable ## `register_path_with_line_count`

proc ffiLastError(): string =
  let e = trace_writer_last_error()
  if e.isNil: "" else: $e

proc newWriter(layout: Layout): TraceWriterHandle =
  result = trace_writer_new(cstring(Program), ffiBinary)
  doAssert result != nil, "trace_writer_new failed: " & ffiLastError()
  doAssert trace_writer_begin_in_memory(result) == 0, ffiLastError()
  case layout
  of bare: discard
  of columnAware: trace_writer_enable_column_aware_steps(result)
  of lineCountTable:
    doAssert trace_writer_enable_line_count_table(result) == 0, ffiLastError()

var lineLengths = newSeq[uint32](int(LinesPerFile))
for i in 0 ..< lineLengths.len: lineLengths[i] = 40'u32

proc register(h: TraceWriterHandle, layout: Layout, path: string): cint =
  ## Register `path` through the entry point under test for `layout`.
  case layout
  of bare, columnAware:
    trace_writer_register_path_with_line_lengths(h, cstring(path),
      cint(lineLengths.len),
      cast[ptr UncheckedArray[uint32]](addr lineLengths[0]))
  of lineCountTable:
    trace_writer_register_path_with_line_count(h, cstring(path), LinesPerFile)

proc currentId(h: TraceWriterHandle, path: string): uint64 =
  trace_writer_current_path_id(h, cstring(path))

type ReadBack = object
  paths: seq[string]
  steps: seq[(uint64, uint64)]

proc readBack(h: TraceWriterHandle): ReadBack =
  ## Close the writer and read every path and every step's (path id, line)
  ## back through the reader's C entry points.
  doAssert trace_writer_close(h) == 0, "trace_writer_close: " & ffiLastError()
  let n = int(trace_writer_container_len(h))
  doAssert n > 0, "the C ABI produced no container"
  var bytes = newSeq[byte](n)
  copyMem(addr bytes[0], trace_writer_container_ptr(h), n)
  trace_writer_free(h)
  let r = ct_reader_open_bytes(addr bytes[0], csize_t(n))
  doAssert r != nil, "ct_reader_open_bytes: " & ffiLastError()
  for i in 0'u64 ..< ct_reader_path_count(r):
    var len: csize_t
    let p = ct_reader_path(r, i, addr len)
    var s = newString(int(len))
    if len > 0: copyMem(addr s[0], p, int(len))
    result.paths.add s
  let count = ct_reader_step_count(r)
  var ids = newSeq[uint64](count)
  var lines = newSeq[uint64](count)
  var columns = newSeq[uint64](count)
  if count > 0:
    let got = ct_reader_step_locations_with_columns(r, 0, count,
      addr ids[0], addr lines[0], addr columns[0])
    doAssert got == count, "every step must resolve to a location; " &
      $got & " of " & $count & " did: " & ffiLastError()
  for i in 0 ..< int(count):
    result.steps.add((ids[i], lines[i]))
  ct_reader_close(r)

proc checkMaps(layout: Layout, rb: ReadBack, path: string, id, line: uint64) =
  ## `id` names `path` in `paths.dat`, and a step at `line` of `path` reads
  ## back as (`id`, `line`).
  doAssert id < uint64(rb.paths.len) and rb.paths[int(id)] == path,
    $layout & ": paths.dat must hold " & path & " at id " & $id & "; it holds " &
    $rb.paths
  doAssert (id, line) in rb.steps,
    $layout & ": a step at line " & $line & " of " & path &
    " must read back as (" & $id & ", " & $line & "); steps read back: " &
    $rb.steps

proc test_the_first_path_is_id_0_and_later_paths_follow() =
  for layout in Layout:
    let h = newWriter(layout)
    for path in [First, Second, Third]:
      doAssert h.register(layout, path) == 0,
        $layout & ": registering " & path & " failed: " & ffiLastError()
    let ids = (h.currentId(First), h.currentId(Second), h.currentId(Third))
    doAssert ids == (0'u64, 1'u64, 2'u64),
      $layout & ": paths registered into a fresh trace are interned in " &
      "registration order, the first at 0, while each registration returned " &
      "the status 0; trace_writer_current_path_id answered " & $ids &
      " (" & ffiLastError() & ")"
    doAssert h.register(layout, First) == 0, ffiLastError()
    doAssert h.currentId(First) == 0,
      $layout & ": registering a path again keeps its id"

    trace_writer_start(h, cstring(Third), 5)
    trace_writer_register_step(h, cstring(Second), 3)
    trace_writer_register_step(h, cstring(First), 7)
    let rb = h.readBack()
    doAssert rb.paths.len == 3,
      $layout & ": three paths were registered; paths.dat holds " & $rb.paths
    checkMaps(layout, rb, First, 0, 7)
    checkMaps(layout, rb, Second, 1, 3)
    checkMaps(layout, rb, Third, 2, 5)
  echo "PASS: test_the_first_path_is_id_0_and_later_paths_follow"

proc test_a_first_registration_after_a_stepped_path_is_not_id_0() =
  for layout in [bare, columnAware]:
    let h = newWriter(layout)
    trace_writer_start(h, cstring(First), 2)
    doAssert h.register(layout, Second) == 0, ffiLastError()
    doAssert h.currentId(Second) == 1,
      $layout & ": the step at " & First & " interned it at 0, so the first " &
      "registration, " & Second & ", is 1; got " & $h.currentId(Second)
    trace_writer_register_step(h, cstring(Second), 4)
    let rb = h.readBack()
    checkMaps(layout, rb, First, 0, 2)
    checkMaps(layout, rb, Second, 1, 4)
  echo "PASS: test_a_first_registration_after_a_stepped_path_is_not_id_0"

proc test_registering_after_a_new_version_answers_the_new_version() =
  let h = newWriter(lineCountTable)
  doAssert h.register(lineCountTable, First) == 0, ffiLastError()
  doAssert h.currentId(First) == 0
  let v2 = trace_writer_register_path_version(h, cstring(First), LinesPerFile)
  doAssert v2 == 1'u64, "a new version is appended after the first; got " &
    $v2 & " (" & ffiLastError() & ")"
  doAssert h.register(lineCountTable, First) == 0, ffiLastError()
  doAssert h.currentId(First) == v2,
    "registering " & First & " again after its reload leaves it at the new " &
    "version; got " & $h.currentId(First)
  trace_writer_start(h, cstring(First), 6)
  let rb = h.readBack()
  checkMaps(lineCountTable, rb, First, v2, 6)
  echo "PASS: test_registering_after_a_new_version_answers_the_new_version"

test_the_first_path_is_id_0_and_later_paths_follow()
test_a_first_registration_after_a_stepped_path_is_not_id_0()
test_registering_after_a_new_version_answers_the_new_version()
