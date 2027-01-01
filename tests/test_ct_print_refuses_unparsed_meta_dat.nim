## `ct-print --spans` and `ct-print --correlation-index` parse `meta.dat`
## before they read any other member, and refuse a container whose `meta.dat`
## this build refuses, naming the error (`internal-files.md` §"Extended flags
## (`flags_ext`)": a reader whose parse of `meta.dat` refuses it MUST NOT read
## a stream of that container).
##
## Both modes read the container directly rather than through a trace reader.
## `--spans` never parsed `meta.dat`, and `--correlation-index` parsed it only
## for the program name and ignored a refusal, so both reported "spans: 0" and
## "correlation index: ABSENT" on a container declaring a `flags_ext` bit this
## build does not implement.
##
## The bundle: `meta.dat` with `flags_ext = 0x4` (an unknown bit 2) and no
## other member. Each mode must exit non-zero, naming `0x00000004`.
##
## Controls: the same bundle with `flags_ext = 0` is read by both modes, exit
## 0; a container with no `meta.dat` at all is not a refusal either (absent is
## not refused), exit 0.
##
## Mutation: restoring the ignore in `--correlation-index`
## (`printCorrelationIndexV4` reading the program name only when the parse
## succeeds) makes it exit 0 on the unknown bit, and this test fails.

import std/[os, osproc, strutils, tempfiles]
import results
import codetracer_trace_types
import codetracer_ctfs
import codetracer_trace_writer/meta_dat
import ct_print_binary

var failures: seq[string]

proc check(cond: bool, what: string) =
  if cond:
    echo "ok:   ", what
  else:
    failures.add(what)
    echo "FAIL: ", what

proc writeBundle(path: string, flagsExt: byte, withMeta = true) =
  var ctfs = createCtfs()
  if withMeta:
    var meta = writeMetaDatToBuffer(
      TraceMetadata(recordingId: "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb",
                    workdir: "/synthetic", program: "/synthetic/program"),
      recorderId = "mcr")
    meta[8] = flagsExt
    var f = ctfs.addFile("meta.dat").get()
    doAssert ctfs.writeToFile(f, meta).isOk
  else:
    # A container needs some member; this one is neither meta.dat nor a
    # member either mode reads.
    var f = ctfs.addFile("other.dat").get()
    doAssert ctfs.writeToFile(f, @[1'u8, 2, 3]).isOk
  writeFile(path, cast[string](ctfs.toBytes()))
  ctfs.closeCtfs()

proc run(mode, bundle: string): (string, int) =
  execCmdEx(quoteShell(ctPrintBin) & " " & mode & " " & quoteShell(bundle))

proc main() =
  let dir = createTempDir("ct_print_unparsed_meta_", "")
  defer: removeDir(dir)
  let unknownBit = dir / "unknown-bit.ct"
  let plain = dir / "plain.ct"
  let noMeta = dir / "no-meta.ct"
  writeBundle(unknownBit, 0x04)
  writeBundle(plain, 0x00)
  writeBundle(noMeta, 0x00, withMeta = false)

  ensureCtPrint()

  for mode in ["--spans", "--correlation-index"]:
    let (refusedOut, refusedCode) = run(mode, unknownBit)
    echo "      ", mode, " on flags_ext 0x4: exit ", refusedCode, ": ",
      refusedOut.strip()
    check(refusedCode != 0,
      mode & " refuses a container whose meta.dat declares flags_ext 0x4")
    check("0x00000004" in refusedOut and "meta.dat" in refusedOut,
      mode & " names meta.dat and the bit, 0x00000004")

    let (plainOut, plainCode) = run(mode, plain)
    check(plainCode == 0,
      mode & " reads the same container with flags_ext 0 (control)" &
      (if plainCode != 0: ": " & plainOut.strip() else: ""))

    let (noMetaOut, noMetaCode) = run(mode, noMeta)
    check(noMetaCode == 0,
      mode & " does not refuse a container with no meta.dat (absent is not " &
      "refused)" & (if noMetaCode != 0: ": " & noMetaOut.strip() else: ""))

main()

if failures.len > 0:
  echo failures.len, " check(s) failed"
  quit(1)
echo "all checks passed"
