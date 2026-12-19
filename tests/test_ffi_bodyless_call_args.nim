## A call that emits no step must not leave its argument values on the
## caller's next step, and must not take the caller's own staged values
## with it.
##
## Recorders stage each argument as a call argument before `register_call`
## and as a step variable right after it (`NimTraceWriter::arg`, in the
## `codetracer_trace_writer_nim` crate). The step variable is meant for the
## callee's first body step. `flushPendingStep` leaves it staged while no
## step is open, which is right when a body step follows. When the callee
## returns without one, leaving it staged attached it to the caller's next
## step, one frame too shallow. The return drops what was staged since the
## call; the call record still carries the arguments.
##
## Sequences under test, for every return variant:
##
##   step(1) [call f / step / return_int / variable y]
##     arg(x) -> register_call g -> variable x -> register_return* -> step(L)
##
## * `x` is in g's args and is not among step L's values.
## * `y`, the caller's `y = f()` binding staged in the gap BEFORE the call,
##   is still on step L. A writer that drops the call's argument count of
##   values from below the call, rather than what was staged after it, loses
##   `y` here.
## * Control: with a body step between g's call and its return, `x` attaches
##   to that first step (and `y` too, the gap rule unchanged).
## * Nested: g(x) calls h(z) and both are bodyless; neither `x` nor `z`
##   reaches step L. When g has a body step after h's return, that step gets
##   `x` and not `z`: h's return drops only h's values.
##
## No mocks: the real C entry points, read back with this repository's reader.

include codetracer_trace_writer_ffi

{.pop.}

import codetracer_trace_writer/new_trace_reader as ntr

const
  Program = "ffi_bodyless_call_args"
  Path = "/src/main.nim"
  CallerLine = 1'i64
  BindingBodyLine = 31'i64
  BodyLine = 12'i64
  InnerBodyLine = 22'i64
  NextCallerLine = 2'i64

type
  ReturnVariant = enum
    rvPlain, rvInt, rvRaw, rvCbor, rvException

  Shape = enum
    shBodyless      ## g emits no step
    shBody          ## g emits one step before returning
    shNestedBodyless ## g calls h; neither emits a step
    shNestedOuterBody ## g calls bodyless h, then emits one step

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

proc callArg(h: TraceWriterHandle, name: string, value: int64) =
  ## The call-argument half of `NimTraceWriter::arg`.
  let typeId = trace_writer_ensure_type_id(h, ffiTkInt, cstring("int"))
  doAssert typeId != high(csize_t), ffiLastError()
  var sve = StreamingValueEncoder.init()
  discard sve.writeInt(value, uint64(typeId))
  let data = sve.getBytes()
  doAssert data.len > 0
  trace_writer_register_call_arg(
    h, cstring(name), unsafeAddr data[0], csize_t(data.len))

proc variable(h: TraceWriterHandle, name: string, value: int64) =
  trace_writer_register_variable_int(
    h, cstring(name), value, ffiTkInt, cstring("int"))

proc callWithArg(h: TraceWriterHandle, fid: csize_t, name: string,
    value: int64) =
  ## `NimTraceWriter::arg` then `NimTraceWriter::register_call`: the call
  ## argument before the call, its step variable right after it.
  callArg(h, name, value)
  trace_writer_register_call(h, fid)
  variable(h, name, value)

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

proc record(v: ReturnVariant, shape: Shape): seq[byte] =
  let h = trace_writer_new(cstring(Program), ffiBinary)
  doAssert h != nil, ffiLastError()
  doAssert trace_writer_begin_in_memory(h) == 0, ffiLastError()
  let f = trace_writer_ensure_function_id(h, cstring("f"), cstring(Path), 30)
  let g = trace_writer_ensure_function_id(h, cstring("g"), cstring(Path), 10)
  let hh = trace_writer_ensure_function_id(h, cstring("h"), cstring(Path), 20)
  doAssert f != high(csize_t) and g != high(csize_t) and hh != high(csize_t),
    ffiLastError()
  trace_writer_register_step(h, cstring(Path), CallerLine)
  # `y = f()`: the binding arrives after f's return, in the caller's gap.
  trace_writer_register_call(h, f)
  trace_writer_register_step(h, cstring(Path), BindingBodyLine)
  trace_writer_register_return_int(h, 5, ffiTkInt, cstring("int"))
  variable(h, "y", 5)
  # g(x), returning through the variant under test.
  callWithArg(h, g, "x", 7)
  case shape
  of shBodyless:
    discard
  of shBody:
    trace_writer_register_step(h, cstring(Path), BodyLine)
  of shNestedBodyless, shNestedOuterBody:
    callWithArg(h, hh, "z", 9)
    finishReturn(h, v)
    if shape == shNestedOuterBody:
      trace_writer_register_step(h, cstring(Path), BodyLine)
  finishReturn(h, v)
  trace_writer_register_step(h, cstring(Path), NextCallerLine)
  doAssert trace_writer_close(h) == 0,
    "trace_writer_close (" & variantName(v) & ", " & $shape & "): " &
    ffiLastError()
  let n = int(trace_writer_container_len(h))
  result = newSeq[byte](n)
  copyMem(addr result[0], trace_writer_container_ptr(h), n)
  trace_writer_free(h)

proc valueNames(r: var NewTraceReader, step: uint64): seq[string] =
  for value in r.values(step).get():
    result.add(r.varname(value.varnameId).get())

proc argNames(r: var NewTraceReader, key: uint64): seq[string] =
  for a in r.call(key).get().args:
    result.add(r.varname(a.varnameId).get())

proc check(v: ReturnVariant, shape: Shape) =
  let label = variantName(v) & " (" & $shape & ")"
  var r = ntr.openNewTraceFromBytes(record(v, shape)).get()
  # Calls in entry order: f, g, then h when nested.
  let nested = shape in {shNestedBodyless, shNestedOuterBody}
  doAssert r.callCount().get() == (if nested: 3'u64 else: 2'u64),
    label & ": call count " & $r.callCount().get()
  doAssert argNames(r, 1) == @["x"],
    label & ": g's call record must still carry arg x; got " & $argNames(r, 1)
  if nested:
    doAssert argNames(r, 2) == @["z"],
      label & ": h's call record must still carry arg z; got " &
      $argNames(r, 2)
  # Steps: caller line 1, f's body, [g's body], caller line 2 (last).
  let steps = r.stepCount().get()
  let hasBody = shape in {shBody, shNestedOuterBody}
  doAssert steps == (if hasBody: 4'u64 else: 3'u64),
    label & ": step count " & $steps
  let onCaller = valueNames(r, steps - 1)
  if hasBody:
    let onBody = valueNames(r, 2)
    doAssert "x" in onBody,
      label & ": g emitted a body step, so x must attach to it; it has " &
      $onBody
    doAssert "z" notin onBody,
      label & ": z was staged for h, which emitted no step, so it must not " &
      "reach g's step; it has " & $onBody
    doAssert onCaller.len == 0,
      label & ": nothing was staged for the caller's next step; it has " &
      $onCaller
  else:
    doAssert "x" notin onCaller and "z" notin onCaller,
      label & ": argument values staged for a callee that emitted no step " &
      "must not be among the caller's next step's values; it has " & $onCaller
    doAssert onCaller == @["y"],
      label & ": y, the caller's binding staged before the call, must stay " &
      "staged for the caller's next step; it has " & $onCaller
  echo "PASS: ", label

# The control is the behaviour that must keep working: a body step still
# receives the argument. It passes on the writer that has the defect.
for v in ReturnVariant:
  check(v, shBody)

# No step between the call and the return, then the caller's next step.
for v in ReturnVariant:
  check(v, shBodyless)

# A bodyless call inside a callee: its return drops only its own values.
for v in ReturnVariant:
  check(v, shNestedBodyless)
  check(v, shNestedOuterBody)

echo "ALL PASS: test_ffi_bodyless_call_args"
