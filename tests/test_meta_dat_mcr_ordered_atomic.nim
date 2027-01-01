## `meta.dat` `flags_ext` bit 1, `FlagExtMcrOrderedAtomicEvents`
## (`internal-files.md` §"Extended flags (`flags_ext`)"): an MCR recording's
## per-thread event streams may contain `evSyncOrderedAtomic` (type 141).
##
## * The writer declares it: bytes 8..11 of the header are `02 00 00 00`,
##   through both writer entry points (`encodeMetaDat`, `writeMetaDatToBuffer`).
## * The reader returns it (`mcrOrderedAtomicEvents`), alone and with bit 0.
##
## Negative controls: a writer not given the flag writes `flags_ext = 0` and
## the reader reports it clear; an unknown bit 2 (`0x4`) is refused, naming
## the bits found (`0x00000004`) and the bits this reader implements
## (`0x00000003`).
##
## Mutation: dropping bit 1 from `KnownExtFlags` makes the declared header's
## read fail (the first check below).

import std/[options, strutils]
import results
import codetracer_trace_types
import codetracer_trace_writer/meta_dat

var failures: seq[string]

proc check(cond: bool, what: string) =
  if cond:
    echo "ok:   ", what
  else:
    failures.add(what)
    echo "FAIL: ", what

let meta = TraceMetadata(
  recordingId: "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb",
  workdir: "/synthetic", program: "/synthetic/program", args: @["a"])

proc flagsExtBytes(buf: openArray[byte]): seq[byte] =
  @(buf.toOpenArray(8, 11))

# --- The writer declares the bit, the reader returns it --------------------

let declared = writeMetaDatToBuffer(meta, recorderId = "mcr",
  mcrOrderedAtomicEvents = true)
check(flagsExtBytes(declared) == @[2'u8, 0, 0, 0],
  "writeMetaDatToBuffer(mcrOrderedAtomicEvents = true): bytes 8..11 are " &
  "02 00 00 00 (got " & $flagsExtBytes(declared) & ")")

let encoded = encodeMetaDat(meta, MetaDatFlagsInput(recorderId: "mcr",
  mcrOrderedAtomicEvents: true))
check(encoded.isOk and encoded.get() == declared,
  "encodeMetaDat with the input flag writes the same bytes")

let read = readMetaDat(declared)
check(read.isOk,
  "readMetaDat reads a header declaring bit 1" &
  (if read.isErr: " (refused: " & read.error & ")" else: ""))
if read.isOk:
  let md = read.get()
  check(md.mcrOrderedAtomicEvents, "readMetaDat: mcrOrderedAtomicEvents is true")
  check(md.flagsExt == FlagExtMcrOrderedAtomicEvents and
    FlagExtMcrOrderedAtomicEvents == 2'u32,
    "readMetaDat: flagsExt is 0x2")
  check(not md.hasSourceReload, "readMetaDat: bit 0 stays clear")

let both = writeMetaDatToBuffer(meta, recorderId = "mcr",
  hasSourceReload = true, mcrOrderedAtomicEvents = true)
check(flagsExtBytes(both) == @[3'u8, 0, 0, 0],
  "bits 0 and 1 together: bytes 8..11 are 03 00 00 00")
let bothRead = readMetaDat(both)
check(bothRead.isOk and bothRead.get().mcrOrderedAtomicEvents and
  bothRead.get().hasSourceReload,
  "readMetaDat returns both bits" &
  (if bothRead.isErr: " (refused: " & bothRead.error & ")" else: ""))

# --- Negative control: a writer without the flag writes 0 ------------------

let plain = writeMetaDatToBuffer(meta, recorderId = "mcr")
check(flagsExtBytes(plain) == @[0'u8, 0, 0, 0],
  "a writer not given the flag writes flags_ext = 00 00 00 00")
let plainRead = readMetaDat(plain)
check(plainRead.isOk and not plainRead.get().mcrOrderedAtomicEvents and
  plainRead.get().flagsExt == 0'u32,
  "readMetaDat: mcrOrderedAtomicEvents is false when the bit is clear")

# --- Negative control: an unknown bit is refused, naming both sets --------

var unknown = declared
unknown[8] = 0x04
let refused = readMetaDat(unknown)
check(refused.isErr, "readMetaDat refuses flags_ext = 0x4 (an unknown bit 2)")
if refused.isErr:
  echo "      refusal: ", refused.error
  check("flags_ext" in refused.error and "0x00000004" in refused.error,
    "the refusal names flags_ext and the bit found, 0x00000004")
  check("0x00000003" in refused.error and "implements" in refused.error,
    "the refusal names the bits this reader implements, 0x00000003")

if failures.len > 0:
  echo failures.len, " check(s) failed"
  quit(1)
echo "all checks passed"
