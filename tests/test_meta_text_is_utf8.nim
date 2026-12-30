## The text meta.dat carries is UTF-8 (`internal-files.md` §"Metadata
## (meta.dat)": program, arguments, working directory, recorder id, the MCR
## block's strings and the filter-provenance paths are "varint length +
## UTF-8 bytes"). Bytes that are not well-formed UTF-8 are refused where
## they enter, by every C ABI entry point that takes them and by the
## encoder, rather than written into a member the spec says holds text.
## The reader refuses the same sequences, naming the byte offset of the
## string.
##
## `std/unicode.validateUtf8` is not a sufficient oracle: it accepts
## UTF-16 surrogates (`ED A0 80`), overlong forms (`E0 80 AF`,
## `F0 80 80 80`) and code points above U+10FFFF (`F4 90 80 80`). Those
## sequences, plus `C0 80`, a truncated sequence and a lone continuation
## byte, must be refused. The well-formed boundaries U+D7FF, U+E000,
## U+10FFFF and a NUL byte (accepted today as a normal character) must
## pass.
##
## No mocks: the real C entry points, the real encoder and the real reader.

include codetracer_trace_writer_ffi

{.pop.}

import std/strutils

proc lastErr(): string =
  let e = trace_writer_last_error()
  if e.isNil: "" else: $e

const Bad = "b\xff\xfe" & "d"
const Rid = "01890a5d-ac96-774b-bcce-b302099a8057"

trace_writer_clear_last_error()
doAssert trace_writer_new(cstring("/src/" & Bad & ".py"), ffiBinary) == nil,
  "a program name that is not UTF-8 is refused"
doAssert "UTF-8" in lastErr(), lastErr()

proc writer(): TraceWriterHandle =
  result = trace_writer_new(cstring("/src/ok.py"), ffiBinary)
  doAssert result != nil, lastErr()
  doAssert trace_writer_set_recording_id(result, cstring(Rid)) == 0, lastErr()
  doAssert trace_writer_begin_in_memory(result) == 0, lastErr()

block workdir:
  let h = writer()
  trace_writer_clear_last_error()
  trace_writer_set_workdir(h, cstring("/w" & Bad))
  doAssert "UTF-8" in lastErr(), "set_workdir refuses: " & lastErr()
  trace_writer_free(h)

block args:
  let h = writer()
  let a = "a" & Bad
  var p = cast[ptr uint8](unsafeAddr a[0])
  var n = csize_t(a.len)
  trace_writer_clear_last_error()
  trace_writer_set_args(h, addr p, addr n, 1)
  doAssert "UTF-8" in lastErr(), "set_args refuses: " & lastErr()
  trace_writer_free(h)

block mcr:
  let h = writer()
  var strategies = [cstring("ok")]
  doAssert trace_writer_set_mcr_fields(h, 0, 1, 0, 1, 1, 1, cstring("p" & Bad),
    "g", "ts", "am", "st", "hp",
    cast[ptr UncheckedArray[cstring]](addr strategies[0]), 1) != 0,
    "an MCR string that is not UTF-8 is refused"
  doAssert "UTF-8" in lastErr(), lastErr()
  var bad = [cstring("s" & Bad)]
  doAssert trace_writer_set_mcr_fields(h, 0, 1, 0, 1, 1, 1, "p", "g", "ts",
    "am", "st", "hp", cast[ptr UncheckedArray[cstring]](addr bad[0]), 1) != 0,
    "a hook strategy that is not UTF-8 is refused"
  trace_writer_free(h)

block provenance:
  let h = writer()
  let path = "f" & Bad
  var sha: array[32, uint8]
  doAssert trace_writer_add_filter_provenance(h,
    cast[ptr uint8](unsafeAddr path[0]), csize_t(path.len), addr sha[0], 32) != 0,
    "a filter path that is not UTF-8 is refused"
  doAssert "UTF-8" in lastErr(), lastErr()
  trace_writer_free(h)

block toBuffer:
  let prog = "p" & Bad
  var outBuf: ptr uint8
  var outLen: csize_t
  doAssert ct_write_meta_dat_to_buffer(cast[ptr uint8](unsafeAddr prog[0]),
    csize_t(prog.len), nil, 0, nil, nil, 0, nil, 0, nil, 0,
    addr outBuf, addr outLen) != 0, "ct_write_meta_dat_to_buffer refuses"
  doAssert "UTF-8" in lastErr(), lastErr()

block encoder:
  let meta = TraceMetadata(recordingId: Rid, program: "p", args: @[],
    workdir: "/w" & Bad)
  let enc = encodeMetaDat(meta, MetaDatFlagsInput())
  doAssert enc.isErr and "UTF-8" in enc.error, "the encoder refuses too"

proc encodeProgram(program: string): auto =
  encodeMetaDat(TraceMetadata(recordingId: Rid, program: program, args: @[],
    workdir: "/w"), MetaDatFlagsInput())

proc findBytes(data: seq[byte], needle: string): int =
  doAssert needle.len > 0
  for i in 0 .. data.len - needle.len:
    var match = true
    for j in 0 ..< needle.len:
      if data[i + j] != byte(needle[j]):
        match = false
        break
    if match:
      return i
  -1

proc spliceProgram(placeholder, replacement: string): seq[byte] =
  doAssert placeholder.len == replacement.len
  result = encodeProgram(placeholder).get()
  let off = findBytes(result, placeholder)
  doAssert off >= 0, "placeholder program bytes missing from encoded meta.dat"
  for j in 0 ..< replacement.len:
    result[off + j] = byte(replacement[j])

proc refuseWrite(program, label: string) =
  let enc = encodeProgram(program)
  doAssert enc.isErr, label & ": the encoder accepted bytes that are not UTF-8"
  doAssert enc.error == "meta.dat: program is not UTF-8",
    label & ": writer refusal text changed: " & enc.error

proc refuseRead(placeholder, replacement, label: string) =
  let buf = spliceProgram(placeholder, replacement)
  let off = findBytes(buf, replacement)
  doAssert off >= 0, label & ": spliced program bytes missing"
  let parsed = readMetaDat(buf)
  doAssert parsed.isErr, label & ": the reader accepted bytes that are not UTF-8"
  doAssert parsed.error == "meta.dat: a string at byte " & $off & " is not UTF-8",
    label & ": reader refusal text or offset changed: " & parsed.error

proc acceptRoundTrip(program, label: string) =
  let enc = encodeProgram(program)
  doAssert enc.isOk, label & ": the encoder refused well-formed UTF-8: " &
    (if enc.isErr: enc.error else: "")
  let parsed = readMetaDat(enc.get())
  doAssert parsed.isOk, label & ": the reader refused well-formed UTF-8: " &
    (if parsed.isErr: parsed.error else: "")
  doAssert parsed.get().program == program,
    label & ": program did not round-trip"

# Sequences `validateUtf8` accepts and a well-formed UTF-8 check refuses,
# plus further ill-formed boundaries.
const illFormed = [
  ("\xED\xA0\x80", "xxx", "UTF-16 surrogate U+D800"),
  ("\xE0\x80\xAF", "xxx", "overlong '/'"),
  ("\xF4\x90\x80\x80", "xxxx", "code point above U+10FFFF"),
  ("\xC0\x80", "xx", "overlong NUL (C0 80)"),
  ("\xF0\x80\x80\x80", "xxxx", "overlong four-byte form"),
  ("\xC3", "x", "truncated two-byte sequence"),
  ("\x80", "x", "lone continuation byte"),
]

for (bytes, placeholder, label) in illFormed:
  refuseWrite(bytes, label)
  refuseRead(placeholder, bytes, label)

# Well-formed boundaries that must pass, including NUL as a normal character.
acceptRoundTrip("\xED\x9F\xBF", "U+D7FF")
acceptRoundTrip("\xEE\x80\x80", "U+E000")
acceptRoundTrip("\xF4\x8F\xBF\xBF", "U+10FFFF")
acceptRoundTrip("a\x00b", "NUL as a normal character")
acceptRoundTrip("ok", "ASCII")

# The C ABI writer uses the same `metaTextRefusal` gate.
block ffiSurrogate:
  let prog = "p\xED\xA0\x80"
  doAssert trace_writer_new(cstring(prog), ffiBinary) == nil,
    "a program name that is a UTF-16 surrogate is refused"
  doAssert "UTF-8" in lastErr(), lastErr()

echo "test_meta_text_is_utf8: OK"
