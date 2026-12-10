## Every reader door refuses, at open, a container whose header declares an
## encryption this library does not implement, naming the value it found.
##
## Spec: `codetracer-trace-format-spec/ctfs-container.md` §1 (header byte 6,
## `Encryption`: `0` = none, `1` = AES-256-GCM, a CLOSED set; a reader refuses
## any other value, and refuses `1`, by name, unless it implements that
## scheme's envelope) and §1c (a refusal names the offending value and never
## falls back to another one, nor treats an unknown scheme as `none`).
##
## This library implements no envelope, so it reads `0` only. Before this
## test the header parser mapped every value above `1` onto `none` and no
## reader door looked at byte 6 at all: a container declaring AES-256-GCM, or
## a value outside the set, was opened and its (for a real encrypted
## container, opaque) bytes parsed as a block map.
##
## The doors are the ones a reader opens a container through: the container
## gate (`checkReadableContainer`), a member read (`readInternalFile`) and a
## presence probe (`hasInternalFile`), the whole-file scheme's
## `reconstructImage`, `NewTraceReader` from bytes and from a path, the step
## map, the legacy reader, the C ABI's `ct_reader_open`, the native-bundle
## detector, the space analyzer, the live reader, the full-profile member walk
## and the compact directory decoders the profile conversion uses, and the
## shipped ct-print in its default view and the three views that probe for a
## member (`--no-native`, `--correlation-index`, `--spans`, which would
## otherwise report a refused container as one without that member) -- each
## over every form of container it reads: version 5, the version-6 full twin,
## the compact container, and the latter two stored under whole-file zstd.
##
## DISCRIMINATING: each door is first asserted to OPEN the same container with
## byte 6 = 0 (and the member read to return `meta.dat` byte-for-byte), so a
## door that refused everything would fail the control, and a door listed for
## a form is one that reads that form. Then the same bytes with byte 6 = 1 and
## byte 6 = 2 must be refused by every one of those doors, each refusal naming
## `Encryption` and the value, and `1`'s naming the scheme.
##
## No mocks: the container is written by this repository's writer, converted
## by its real compact-profile conversion and whole-file encoder, and byte 6
## is stamped in place, touching nothing else.

include codetracer_trace_writer_ffi

{.pop.}

import std/[osproc, strutils]
import ./exact_bytes_file
import ./ct_print_binary
import codetracer_trace_reader as legacy_reader
import codetracer_ctfs/compact
import codetracer_ctfs/live_reader
import codetracer_ctfs/space_analyzer
import codetracer_trace_writer/compact_profile
import codetracer_trace_writer/step_map_builder
import native_decoder

const
  TmpDir = "tmp_unimplemented_encryption_refused"
  EncryptionByte = 6
  Steps: array[3, (uint64, uint64)] = [(0'u64, 3'u64), (1'u64, 7'u64),
    (0'u64, 12'u64)]

type
  Door = enum
    dGate = "checkReadableContainer"
    dMember = "readInternalFile"
    dPresence = "hasInternalFile"
    dReconstruct = "reconstructImage"
    dNewTraceBytes = "openNewTraceFromBytes"
    dNewTracePath = "openNewTrace"
    dStepMap = "openStepMapIn"
    dLegacy = "legacy openTrace"
    dCAbi = "ct_reader_open"
    dNative = "detectNativeBundle"
    dSpace = "analyzeCtfs"
    dLive = "openLiveReader"
    dCollectFull = "collectFullProfileMembers"
    dCompactDecode = "decodeCompactContainer"
    dCompactNames = "compactMemberNames"
    dCtPrint = "ct-print"
    dCtPrintNoNative = "ct-print --no-native"
    dCtPrintCorrelation = "ct-print --correlation-index"
    dCtPrintSpans = "ct-print --spans"

  Form = object
    name: string
    bytes: seq[byte]
    doors: set[Door]

proc recording(): seq[byte] =
  var w = initMultiStreamWriter("", "unimplemented_encryption").get()
  doAssert w.registerPath("/src/a.rb").isOk
  doAssert w.registerPath("/src/b.rb").isOk
  for (p, l) in Steps:
    doAssert w.registerStep(p, l, @[]).isOk
  doAssert w.close().isOk
  result = w.toBytes()
  doAssert w.closeCtfs().isOk

proc toV6Full(v5: seq[byte]): seq[byte] =
  ## The version-6 full twin of a version-5 container: the same body behind
  ## the 24-byte header (`ctfs-container.md` §1a).
  let blockSize = int(readU32LE(v5, 8))
  for i in blockSize - 8 ..< blockSize:
    doAssert v5[i] == 0, "block 0 has no 8 bytes to spare"
  result = v5
  for i in countdown(blockSize - 1, V6HeaderSize):
    result[i] = v5[i - 8]
  result[5] = CtfsVersionV6
  for i in 16 ..< V6HeaderSize:
    result[i] = 0

proc forms(): seq[Form] =
  let v5 = recording()
  let v6 = toV6Full(v5)
  let compactImage = encodeCompactContainer(compactMembersOf(v5).get()).get()
  doAssert isCompactContainer(compactImage)
  const
    always = {dGate, dMember, dPresence, dReconstruct, dNewTraceBytes,
      dNewTracePath, dStepMap, dCAbi, dCtPrint, dCtPrintNoNative,
      dCtPrintCorrelation}
    stored = {dReconstruct, dNewTraceBytes, dNewTracePath, dStepMap, dCAbi,
      dCtPrint, dCtPrintNoNative, dCtPrintCorrelation}
  @[
    Form(name: "version 5", bytes: v5,
      doors: always + {dLegacy, dNative, dSpace, dLive, dCollectFull,
        dCtPrintSpans}),
    # `ct-print --spans` reads the span stream straight off a full body.
    Form(name: "version-6 full", bytes: v6,
      doors: always + {dLive, dCollectFull, dCtPrintSpans}),
    Form(name: "compact", bytes: compactImage,
      doors: always + {dCompactDecode, dCompactNames}),
    # Stored under whole-file zstd, the body is not the image any offset in it
    # addresses, so the image doors are not asked; `reconstructImage` and the
    # readers that reconstruct first are.
    Form(name: "version-6 full under whole-file zstd",
      bytes: compressImage(v6).get(), doors: stored),
    Form(name: "compact under whole-file zstd",
      bytes: compressImage(compactImage).get(), doors: stored),
  ]

proc stamped(bytes: seq[byte], encryption: uint8): seq[byte] =
  result = bytes
  result[EncryptionByte] = encryption

proc ctPrint(args: string, file: string): string =
  ## The output of the shipped ct-print over `file` when it exits non-zero;
  ## "" when it exits 0.
  let (output, code) =
    try: execCmdEx(quoteShell(ensureCtPrint()) & " " & args & " " &
      quoteShell(file))
    except OSError, IOError: ("ct-print could not be run", -1)
  if code == 0: "" else: "exit " & $code & ": " & output

proc outcome(door: Door, bytes: seq[byte], file: string,
    metaDat: seq[byte]): string =
  ## The refusal `door` gives `bytes` (written at `file` for the doors that
  ## open a path); "" when it opens them.
  template refusal(r: untyped): string =
    (let x = r; if x.isErr: x.unsafeError else: "")
  let (blockSize, maxEntries) = declaredGeometry(bytes)
  case door
  of dGate: refusal(checkReadableContainer(bytes))
  of dMember:
    let m = readInternalFile(bytes, "meta.dat", blockSize, maxEntries)
    if m.isErr: m.unsafeError
    elif m.get() != metaDat: "readInternalFile returned other bytes than meta.dat"
    else: ""
  of dPresence:
    if hasInternalFile(bytes, "meta.dat", maxEntries): ""
    else: "hasInternalFile found no meta.dat"
  of dReconstruct: refusal(reconstructImage(bytes))
  of dNewTraceBytes: refusal(openNewTraceFromBytes(bytes))
  of dNewTracePath: refusal(openNewTrace(file))
  of dStepMap: refusal(openStepMapIn(bytes))
  of dLegacy: refusal(legacy_reader.openTrace(file))
  of dCAbi:
    let h = ct_reader_open(file.cstring)
    if h.isNil: $trace_writer_last_error()
    else:
      ct_reader_close(h)
      ""
  of dNative: refusal(detectNativeBundle(bytes))
  of dSpace: refusal(analyzeCtfs(bytes, int(blockSize)))
  of dLive:
    let r = openLiveReader(file, attach = false)
    if r.isErr: r.unsafeError
    else:
      var reader = r.get()
      reader.close()
      ""
  of dCollectFull: refusal(collectFullProfileMembers(bytes))
  of dCompactDecode: refusal(decodeCompactContainer(bytes))
  of dCompactNames: refusal(compactMemberNames(bytes))
  of dCtPrint: ctPrint("", file)
  of dCtPrintNoNative: ctPrint("--no-native", file)
  of dCtPrintCorrelation: ctPrint("--correlation-index", file)
  of dCtPrintSpans: ctPrint("--spans", file)

proc test_every_door_opens_byte_6_zero_and_refuses_1_and_2_by_name() =
  let all = forms()
  let metaDat = readInternalFile(all[0].bytes, "meta.dat",
    declaredGeometry(all[0].bytes)[0], declaredGeometry(all[0].bytes)[1]).get()
  doAssert metaDat.len > 0
  var refusals, expected = 0
  for k, form in all:
    expected += 2 * (card(form.doors) - ord(dPresence in form.doors))
    doAssert form.bytes[EncryptionByte] == 0,
      form.name & ": the writer did not write Encryption 0"
    # CONTROL: byte 6 = 0 opens at every door listed for the form.
    let control = TmpDir / ("form" & $k & "_e0.ct")
    writeBytesFile(control, form.bytes)
    for door in form.doors:
      let e = outcome(door, form.bytes, control, metaDat)
      doAssert e.len == 0, form.name & ", Encryption 0: " & $door &
        " refused the control: " & e
    # The same bytes declaring AES-256-GCM, and a value outside the set.
    for v in [1'u8, 2'u8]:
      let bytes = stamped(form.bytes, v)
      let file = TmpDir / ("form" & $k & "_e" & $v & ".ct")
      writeBytesFile(file, bytes)
      for door in form.doors:
        let e = outcome(door, bytes, file, metaDat)
        let where = form.name & ", Encryption " & $v & ", " & $door
        doAssert e.len > 0, where & ": opened"
        if door == dPresence:
          # A presence probe answers a bool: a container it cannot read
          # carries nothing it can name. The refusal by name is the gate's.
          continue
        doAssert ("Encryption " & $v) in e,
          where & ": the refusal does not name the value: " & e
        if v == 1:
          doAssert "AES-256-GCM" in e,
            where & ": the refusal of 1 does not name the scheme: " & e
        inc refusals
  doAssert refusals == expected and expected > 0,
    $refusals & " refusals were checked, not " & $expected
  echo "PASS: test_every_door_opens_byte_6_zero_and_refuses_1_and_2_by_name (",
    refusals, " refusals)"

proc test_the_header_parser_has_no_permissive_arm() =
  ## `readEncryptionMethod` parses byte 6 against the closed set: `0` and `1`
  ## are the two members, and every other value is an error naming it -- not
  ## `emNone`. A header too short to carry byte 6 is a refusal too, not `0`.
  var c = createCtfs()
  var bytes = c.toBytes()
  doAssert readEncryptionMethod(bytes).get() == emNone
  bytes[EncryptionByte] = 1
  doAssert readEncryptionMethod(bytes).get() == emAes256Gcm
  for v in [2'u8, 3, 0x80, 0xFF]:
    bytes[EncryptionByte] = v
    let r = readEncryptionMethod(bytes)
    doAssert r.isErr, "Encryption " & $v & " parsed as " & $r.get()
    doAssert ("Encryption " & $v) in r.error, r.error
  let short = readEncryptionMethod(bytes.toOpenArray(0, EncryptionByte - 1))
  doAssert short.isErr, "a header without byte 6 parsed as " & $short.get()
  echo "PASS: test_the_header_parser_has_no_permissive_arm"

when isMainModule:
  createDir(TmpDir)
  test_the_header_parser_has_no_permissive_arm()
  test_every_door_opens_byte_6_zero_and_refuses_1_and_2_by_name()
  removeDir(TmpDir)
