## A member whose root entry declares more bytes than the whole container
## image holds is refused with an error, before the declared size is
## converted to `int`: by `memberRuns`, `readMemberBytes`,
## `readInternalFile` and `viewMember`, for a mapped member and a direct one.
##
## Null prediction: on the base, `memberRuns` converted a mapped member's
## `fileSize` with `int()` before bounding it, so an entry that declares 2^63
## bytes raised a `RangeDefect` out of a `Result`-returning reader (the
## process died rather than the container being refused), and one that
## declares 2^63 - 1 bytes was walked block by block until the mapping ran
## out. The control: the undamaged container, and its own size, read.

import std/strutils
import results
import codetracer_ctfs/[types, container, member_view]

proc build(size: int): (seq[byte], int) =
  var c = createCtfs()
  var f = c.addFile("x.dat").get()
  var b = newSeq[byte](size)
  for i in 0 ..< size: b[i] = byte(i and 0xff)
  doAssert c.writeToFile(f, b).isOk
  (c.data, c.fileEntryOffset(f.entryIndex))

var failures = 0

proc expectRefused(img: seq[byte], e: int, declared: uint64, what: string) =
  var d = img
  writeU64LE(d, e, declared)
  let mapBlock = readU64LE(d, e + 8)
  template refusal(call: untyped): string =
    (let r = call; if r.isOk: "" else: r.error)
  let checks = [
    ("memberRuns",
      refusal(memberRuns(d, "x.dat", declared, mapBlock, DefaultBlockSize))),
    ("readMemberBytes",
      refusal(readMemberBytes(d, "x.dat", declared, mapBlock, DefaultBlockSize))),
    ("readInternalFile", refusal(readInternalFile(d, "x.dat"))),
    ("viewMember", refusal(viewMember(newContainerImage(d), "x.dat")))]
  for (reader, error) in checks:
    if error.len == 0:
      echo "FAIL: ", what, ": ", reader, " accepted it"
      inc failures
    elif "x.dat" notin error or $declared notin error:
      echo "FAIL: ", what, ": ", reader,
        "'s refusal does not name the member and its size: ", error
      inc failures

block control:
  let (img, e) = build(10000)
  doAssert readInternalFile(img, "x.dat").get().len == 10000
  doAssert readU64LE(img, e) == 10000'u64
  let (direct, _) = build(100)
  doAssert readInternalFile(direct, "x.dat").get().len == 100

block mappedTwoTo63:
  let (img, e) = build(10000)
  expectRefused(img, e, 1'u64 shl 63, "a mapped member declaring 2^63 bytes")

block mappedMaxInt:
  let (img, e) = build(10000)
  expectRefused(img, e, uint64(high(int)),
    "a mapped member declaring 2^63 - 1 bytes")

block mappedMaxU64:
  let (img, e) = build(10000)
  expectRefused(img, e, high(uint64), "a mapped member declaring 2^64 - 1 bytes")

block mappedOnePastImage:
  let (img, e) = build(10000)
  expectRefused(img, e, uint64(img.len) + 1,
    "a mapped member declaring one byte more than the image")

block directTwoTo63:
  let (img, e) = build(100)
  expectRefused(img, e, 1'u64 shl 63, "a direct member declaring 2^63 bytes")

if failures > 0: quit(1)
echo "PASS test_member_size_past_image_refused"
