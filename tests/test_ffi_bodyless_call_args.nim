## A leaf call that emits no step must not leave its argument values on the
## caller's next step.
##
## Recorders stage each argument as a step variable and as a call argument
## before `register_call` (`NimTraceWriter::arg`). Those step values are meant
## for the callee's first body step. `flushPendingStep` leaves them staged
## when no step is open, which is right when a body step follows. When the
## callee returns without one, leaving them staged attached them to the
## caller's next step, one frame too shallow. The return drops them; the
## call record still carries the arguments.
##
## Sequence under test, for every return variant:
##
##   arg(x) -> register_call -> register_return* -> register_step(L)
##
## `x` is in the call's args and not among step L's values.
##
## Control: the same argument, with a body step between the call and the
## return, still attaches to that first step.
##
## No mocks: the real C entry points, read back with this repository's reader.

include codetracer_trace_writer_ffi

{.pop.}

import codetracer_trace_writer/new_trace_reader as ntr

const
  Program = "ffi_bodyless_call_args"
  Path = "/src/main.nim"
  BodyLine = 12'i64
  CallerLine = 40'i64

type
  ReturnVariant = enum
    rvPlain, rvInt, rvRaw, rvCbor, rvException

proc ffiLastError(): string =
  let e = trace_writer_last_error()
  if e.isNil: "" else: $e

proc variantName(v: ReturnVariant): string =
  case v
  of rvPlain: "register_return"
  of rvInt: "register_return_int"
  of rvRaw: "register_return_raw"
  of rvCbor: "register_return_cbor"
  of rvException: "register_return_exception"

proc stageArg(h: TraceWriterHandle, name: string, value: int64) =
  ## What `NimTraceWriter::arg` does: a step variable and a call argument.
  let typeId = trace_writer_ensure_type_id(h, ffiTkInt, cstring("int"))
  doAssert typeId != high(csize_t), ffiLastError()
  trace_writer_register_variable_int(
    h, cstring(name), value, ffiTkInt, cstring("int"))
  var sve = StreamingValueEncoder.init()
  discard sve.writeInt(value, uint64(typeId))
  let data = sve.getBytes()
  doAssert data.len > 0
  trace_writer_register_call_arg(
    h, cstring(name), unsafeAddr data[0], csize_t(data.len))

proc finishReturn(h: TraceWriterHandle, v: ReturnVariant) =
  case v
  of rvPlain:
    trace_writer_register_return(h)
  of rvInt:
    trace_writer_register_return_int(h, 1, ffiTkInt, cstring("int"))
  of rvRaw:
    trace_writer_register_return_raw(h, cstring("ok"), ffiTkRaw, cstring("string"))
  of rvCbor:
    var payload = @[0x01'u8]
    trace_writer_register_return_cbor(h, addr payload[0], csize_t(payload.len))
  of rvException:
    var exc = @[0xA1'u8, 0x64, byte('k'), byte('i'), byte('n'), byte('d'),
      0x65, byte('E'), byte('r'), byte('r'), byte('o'), byte('r')]
    trace_writer_register_return_exception(
      h, unsafeAddr exc[0], csize_t(exc.len))

proc record(v: ReturnVariant, withBody: bool): seq[byte] =
  let h = trace_writer_new(cstring(Program), ffiBinary)
  doAssert h != nil, ffiLastError()
  doAssert trace_writer_begin_in_memory(h) == 0, ffiLastError()
  let fid = trace_writer_ensure_function_id(h, cstring("f"), cstring(Path), 10)
  doAssert fid != high(csize_t), ffiLastError()
  stageArg(h, "x", 7)
  trace_writer_register_call(h, fid)
  if withBody:
    trace_writer_register_step(h, cstring(Path), BodyLine)
  finishReturn(h, v)
  if not withBody:
    trace_writer_register_step(h, cstring(Path), CallerLine)
  doAssert trace_writer_close(h) == 0,
    "trace_writer_close (" & variantName(v) & ", body=" & $withBody & "): " &
    ffiLastError()
  let n = int(trace_writer_container_len(h))
  result = newSeq[byte](n)
  copyMem(addr result[0], trace_writer_container_ptr(h), n)
  trace_writer_free(h)

proc valueNames(r: var NewTraceReader, step: uint64): seq[string] =
  for value in r.values(step).get():
    result.add(r.varname(value.varnameId).get())

proc check(v: ReturnVariant, withBody: bool) =
  var r = ntr.openNewTraceFromBytes(record(v, withBody)).get()
  doAssert r.callCount().get() == 1, variantName(v) & ": expected one call"
  let call = r.call(0).get()
  var args: seq[string] = @[]
  for a in call.args:
    args.add(r.varname(a.varnameId).get())
  doAssert args == @["x"],
    variantName(v) & " (body=" & $withBody &
    "): the call record must still carry arg x; got " & $args
  let steps = r.stepCount().get()
  doAssert steps >= 1, variantName(v) & ": expected a step"
  if withBody:
    let onFirst = valueNames(r, 0)
    doAssert "x" in onFirst,
      variantName(v) & ": a call that emits a body step must attach x to " &
      "that first step; step 0 has " & $onFirst
  else:
    let onCaller = valueNames(r, steps - 1)
    doAssert "x" notin onCaller,
      variantName(v) & ": x was staged for a callee that emitted no step, " &
      "so it must not be among the caller's next step (L) values; step " &
      $(steps - 1) & " has " & $onCaller
  echo "PASS: ", variantName(v), " body=", withBody

# The control is the behaviour that must keep working: a body step still
# receives the argument. It passes on the writer that has the defect.
for v in ReturnVariant:
  check(v, withBody = true)

# No step between the call and the return, then the caller's next step.
# x stays on the call record and off that step, for every return variant.
for v in ReturnVariant:
  check(v, withBody = false)

echo "ALL PASS: test_ffi_bodyless_call_args"
