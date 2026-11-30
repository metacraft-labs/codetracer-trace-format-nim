{.push raises: [].}

## A step's value record reads back exactly as it was written, through the
## writer's fast paths.
##
## The value-stream writer appends each value's bytes with one copy and
## encodes a record in place, behind a length prefix it computes before
## encoding; the multi-stream writer keeps the last step's values for
## `amendLastStepValues` in buffers it reuses from step to step. Each of
## those can corrupt a record without any error: a length prefix that
## disagrees with the record shifts every later record, and a reused buffer
## that keeps a byte of the previous step's value amends the wrong bytes.
## So the records here are built to straddle every boundary those paths
## have:
##
##   * values whose data is empty, one byte, and 127 / 128 / 16383 / 16384
##     bytes long (one- to three-byte length varints);
##   * varname ids at the same varint boundaries, up to 2^40;
##   * records with no values, with one, and with hundreds;
##   * records with extra (already-encoded) value events and none;
##   * steps whose values shrink and grow from one step to the next, each
##     amended after it is written, so the kept copy is reused at a smaller
##     and at a larger size.
##
## Every record is read back with `NewTraceReader` and compared byte for
## byte with what was written (and, for amended steps, with the original
## values followed by the amendment).
##
## No stand-ins: the real writers and the real reader, on an in-memory
## container.

import results
import codetracer_ctfs
import codetracer_trace_writer/multi_stream_writer
import codetracer_trace_writer/new_trace_reader
import codetracer_trace_writer/value_stream

type Rng = object
  state: uint64

proc next(r: var Rng): uint64 =
  r.state = r.state xor (r.state shl 13)
  r.state = r.state xor (r.state shr 7)
  r.state = r.state xor (r.state shl 17)
  r.state

const
  lengths = [0, 1, 2, 127, 128, 129, 16383, 16384, 16385]
  varnameIds = [0'u64, 1, 127, 128, 16383, 16384, 1'u64 shl 21,
                1'u64 shl 40]

proc payload(rng: var Rng, n: int): seq[byte] =
  result = newSeq[byte](n)
  for i in 0 ..< n:
    result[i] = byte(rng.next() and 0xFF)

proc valuesFor(rng: var Rng, step: int): seq[VariableValue] =
  ## The values of step `step`: a count and sizes that change from step to
  ## step, so consecutive records shrink and grow.
  let count =
    case step mod 5
    of 0: 0
    of 1: 1
    of 2: lengths.len
    of 3: 300
    else: 3
  for i in 0 ..< count:
    let n =
      if count == 300: int(rng.next() mod 40)
      else: lengths[(step + i) mod lengths.len]
    result.add VariableValue(
      varnameId: varnameIds[(step * 7 + i) mod varnameIds.len],
      data: payload(rng, n))

proc sameValues(got, want: seq[VariableValue], ctx: string) =
  doAssert got.len == want.len,
    ctx & ": " & $got.len & " values read, " & $want.len & " written"
  for i in 0 ..< got.len:
    doAssert got[i].varnameId == want[i].varnameId,
      ctx & " value " & $i & ": varname id " & $got[i].varnameId &
      " read, " & $want[i].varnameId & " written"
    doAssert got[i].data == want[i].data,
      ctx & " value " & $i & ": data differs (" & $got[i].data.len &
      " bytes read, " & $want[i].data.len & " written)"

proc main() =
  var w = initMultiStreamWriter("round-trip.ct", "round_trip",
                                chunkSize = 16).get()
  let path = w.registerPath("/src/round_trip.nim").get()
  var rng = Rng(state: 0x9E3779B97F4A7C15'u64)
  var expected: seq[seq[VariableValue]]
  var expectedExtra: seq[seq[byte]]
  const steps = 60
  for step in 0 ..< steps:
    var vals = valuesFor(rng, step)
    var extra: seq[byte]
    if step mod 4 == 1:
      # An already-encoded event after the StepValues event: a tag-9
      # Assignment whose right-hand side straddles a length boundary.
      encodeAssignmentEvent(varnameIds[step mod varnameIds.len], 0,
        payload(rng, lengths[step mod lengths.len]), extra)
    let r = w.registerStep(path, uint64(step mod 50 + 1), vals, extra)
    doAssert r.isOk, "registerStep " & $step & ": " & r.error
    if step mod 3 == 0:
      # Amend the step just written: the kept copy is reused at whatever
      # size the previous step left it.
      let more = valuesFor(rng, step + 2)
      let a = w.amendLastStepValues(more)
      doAssert a.isOk, "amendLastStepValues " & $step & ": " & a.error
      vals.add more
    expected.add vals
    expectedExtra.add extra
  doAssert w.close().isOk
  let bytes = w.toBytes()
  w.closeCtfs()

  var reader = openNewTraceFromBytes(bytes).get()
  doAssert reader.stepCount().get() == uint64(steps),
    "step count " & $reader.stepCount().get()
  for step in 0 ..< steps:
    let got = reader.values(uint64(step))
    doAssert got.isOk, "values(" & $step & "): " & got.error
    sameValues(got.get(), expected[step], "step " & $step)
    let events = reader.valueEvents(uint64(step)).get()
    var assignments = 0
    for ev in events:
      if ev.kind == veAssignment:
        inc assignments
        var again: seq[byte]
        encodeAssignmentEvent(ev.assignment.varnameId, ev.assignment.passBy,
          ev.assignment.rvalueCbor, again)
        doAssert again == expectedExtra[step],
          "step " & $step & ": the Assignment event reads back changed"
    doAssert assignments == (if expectedExtra[step].len > 0: 1 else: 0),
      "step " & $step & ": " & $assignments & " Assignment events read"
  echo "PASS: test_value_record_round_trip"

main()
