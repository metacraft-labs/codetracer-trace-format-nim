## `ctfs-container.md` §6, "Durability" rule 2: a publication writes every
## mapping slot or block that changed. A member's mapping is a chain
## (`ctfs-container.md` §4): the last entry of each level's block points at the
## block of the next level. That entry is written when the member grows into
## the next level, which can be long after the block that holds it was last
## written for a data block.
##
## A container is streamed to a file, closed, and read back from the file:
##
## * `border N, published`: a member that fills level N-1 exactly, a
##   publication, then blocks of level N. After the publication no block is
##   waiting to be written, so the one that receives the pointer reaches the
##   file only if the pointer's own write notes it.
## * `border N, not published`: the same without the publication, the control:
##   the block is still waiting to be written for its last data block.
## * `first index of level N`: levels 2 to 5 at every block size. A member that
##   fills level 3 is over 2 GB even in blocks of 1024 bytes, and the writer
##   keeps its image in memory, so these place the first index of every level
##   and nothing between. A null pointer is legitimate there and only there
##   (§4, "Null pointers during allocation"), so they are the same writes a
##   full member makes.
##
## Every byte of the member is compared, both while the container is open, as a
## concurrent reader finds the file, and after close.
##
## No mocks: the production writer streams to a real file, and the production
## reader reads the bytes from it.

import std/[os, strutils]
import results
import codetracer_ctfs

const
  SmallBlock = 1024'u32
  Member = "deep.dat"

var
  casesRun = 0
  failures: seq[string]

proc tempPath(tag: string): string =
  getTempDir() / ("chain_pointers_" & tag & "_" & $getCurrentProcessId() &
    ".ct")

proc content(first, n: int): seq[byte] =
  ## Bytes `first ..< first + n` of the member. Every 8 bytes hold their own
  ## position, so that no block equals another and a block read from the wrong
  ## place differs.
  result = newSeq[byte](n)
  for i in 0 ..< n:
    let at = first + i
    result[i] = byte((at div 8) shr (8 * (at mod 8)) and 0xff)

proc difference(got, want: openArray[byte]): string =
  ## "" when they are equal.
  if got.len != want.len:
    return "has " & $got.len & " bytes, not " & $want.len
  for i in 0 ..< want.len:
    if got[i] != want[i]:
      return "differs first at byte " & $i & " (block " &
        $(i div int(SmallBlock)) & ")"
  ""

proc memberInFile(path: string, want: openArray[byte]): string =
  ## "" when the file at `path` holds the member with exactly these bytes.
  let image = readCtfsFromFile(path)
  if image.isErr: return image.error
  let got = readInternalFile(image.get(), Member, SmallBlock)
  if got.isErr: return "doesn't read: " & got.error
  difference(got.get(), want)

proc run(name: string, body: proc (): string) =
  inc casesRun
  let why = body()
  if why.len == 0:
    echo "ok     ", name
  else:
    failures.add name
    echo "FAILED ", name, ": ", why

proc acrossBorder(level: uint32, published: bool): string =
  ## A member that fills every level below `level`, then grows into it.
  let usable = uint64(SmallBlock) div 8 - 1
  var below = 0'u64
  for l in 1'u32 ..< level: below += levelCapacity(usable, l)
  let path = tempPath("border" & $level & $published)
  removeFile(path)
  defer: removeFile(path)
  var c = createCtfsStreaming(path, blockSize = SmallBlock,
    livePage = lpmFileOnly).get()
  var closed = false
  defer:
    if not closed: discard c.abortCtfs()
  var f = c.addFile(Member).get()

  let head = content(0, int(below) * int(SmallBlock))
  let wroteHead = c.writeToFile(f, head)
  if wroteHead.isErr: return "the first part: " & wroteHead.error
  if published:
    c.publish()
    let before = memberInFile(path, head)
    if before.len > 0:
      return "published at the border, the file's member " & before
  # Three whole blocks and a part of one.
  let tail = content(head.len, 3 * int(SmallBlock) + 300)
  let wroteTail = c.writeToFile(f, tail)
  if wroteTail.isErr: return "the second part: " & wroteTail.error
  c.publish()
  let whole = head & tail
  let open = memberInFile(path, whole)

  let sealed = c.closeCtfs()
  closed = true
  if sealed.isErr: return "closeCtfs: " & sealed.error
  let after = memberInFile(path, whole)
  if after.len > 0: return "after close the file's member " & after
  if open.len > 0: return "before close the file's member " & open
  ""

proc firstIndexOfEveryLevel(blockSize: uint32): string =
  let usable = uint64(blockSize) div 8 - 1
  let path = tempPath("levels" & $blockSize)
  removeFile(path)
  defer: removeFile(path)
  var c = createCtfsStreaming(path, blockSize = blockSize,
    livePage = lpmFileOnly).get()
  var closed = false
  defer:
    if not closed: discard c.abortCtfs()
  let root = c.allocBlock()
  c.zeroBlock(root)
  c.flushBlock(root)

  var placed: seq[tuple[level: uint32, index, dataBlock: uint64]]
  var first = 0'u64
  for level in 1'u32 .. uint32(MaxChainLevels):
    let dataBlock = c.allocBlock()
    let inserted = c.insertDataBlock(root, first, dataBlock)
    if inserted.isErr: return "level " & $level & ": " & inserted.error
    placed.add (level, first, dataBlock)
    c.publish()
    first += levelCapacity(usable, level)
  if placed.len != 5: return $placed.len & " levels were placed, not 5"

  let sealed = c.closeCtfs()
  closed = true
  if sealed.isErr: return "closeCtfs: " & sealed.error
  let file = Ctfs(data: readCtfsFromFile(path).get(), blockSize: blockSize)
  var missing: seq[string]
  for p in placed:
    let got = file.lookupDataBlock(root, p.index)
    if got != p.dataBlock:
      missing.add "level " & $p.level & " is at block " & $got & ", not " &
        $p.dataBlock
  if missing.len > 0: "in the file " & missing.join("; ") else: ""

for level in [2'u32, 3]:
  let n = level
  run("border " & $n & ", published",
    proc (): string = acrossBorder(n, published = true))
  run("border " & $n & ", not published",
    proc (): string = acrossBorder(n, published = false))
for blockSize in [1024'u32, 2048, 4096]:
  let bs = blockSize
  run("first index of every level, blocks of " & $bs,
    proc (): string = firstIndexOfEveryLevel(bs))

doAssert casesRun == 7, $casesRun & " cases ran, not 7"
if failures.len > 0:
  echo "FAIL: test_chain_pointers_are_published, ", failures.len, " of ",
    casesRun, " cases failed"
  quit(1)
echo "PASS: test_chain_pointers_are_published, ", casesRun, " of 7 cases"
