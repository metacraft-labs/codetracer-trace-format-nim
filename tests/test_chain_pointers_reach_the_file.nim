## Every chain pointer of a member's block mapping reaches the file, at every
## mapping level.
##
## A member's mapping is a chain (`CTFS-Binary-Format.md` §4): the level-1
## root's last entry points at the level-2 block, the level-2 block's last
## entry at the level-3 block, and so on up to level 5. `insertDataBlock`
## (`block_mapping.nim`) writes the pointer that first reaches level k into
## the level-(k-1) block. Every other mapping write it makes is flushed, but it
## flushed only the root and the block it ended in after placing the data
## pointer. That covers the level-2 pointer, which lives in the root, and no
## other: from level 3 on, the block that holds the new pointer is neither.
##
## A streaming container hands a block to the file only when it is flushed
## (deferred: noted dirty and written at the next publication, `ctfs-container.md`
## §6, "Durability"). So when a publication wrote the level-(k-1) block for
## the last time before the member crossed into level k — any publication by
## any stream between the member's last level-(k-1) block and its first
## level-k block — the pointer to level k never reached the file: not at the
## next publication, not at close. The writer's image was whole, the file was
## not, and the member read back as "missing chain pointer at level 3" past
## level 2's capacity (16 256 blocks at 1 KiB, 261 632 at 4 KiB, i.e. ~1 GiB).
##
## Two checks, both on the file as a reader sees it:
##
##   * `denseLevel3Member`: the trace writer's own path. A member written
##     through `writeToFile` up to the last block level 2 maps and published,
##     then appended across into level 3 and published again, the order a
##     recorder that seals its streams chunk by chunk produces. The file must
##     resolve the whole member after that publication (a concurrent reader)
##     and after close (a reopened container), and after close it must be
##     byte-identical to the writer's image.
##   * `sparseChain`: levels 3, 4 and 5, at every block size. A dense member
##     that needs level 4 holds more than 127 + 127² + 127³ blocks even at
##     1 KiB, over 2 GB, and the writer keeps its image in memory, so these
##     are placed through `insertDataBlock` directly: only the first block
##     index of each level, the insert that creates that level's chain block,
##     with a publication after each. A pointer may be null only at the first
##     index it covers (§4, "Null pointers during allocation"), so these are
##     the inserts that create the chain of a dense member too; only the block
##     numbers differ.
##
## The mutation arm `chain-pointer-unflushed` drops the flush of the block
## that receives a chain pointer from level 3 on, the writes nothing else
## flushes, and this test must fail on it (exit 3 from the arm's child, which
## also reports how many such writes ran mutated).

when not defined(ctfsKeyedMutation):
  {.error: "build this test with -d:ctfsKeyedMutation: its mutation arm is part of it".}

import std/[os, osproc]
import results
import codetracer_ctfs/[types, container, streaming, block_mapping,
                        mutation_arms]

const Arm = "chain-pointer-unflushed"

proc pattern(n: int, salt: int): seq[byte] =
  ## Bytes that differ from block to block, so a block read from the wrong
  ## place does not compare equal.
  result = newSeq[byte](n)
  for i in 0 ..< n:
    result[i] = byte((i * 31 + (i shr 10) * 7 + salt) and 0xff)

proc tempPath(tag: string): string =
  getTempDir() / ("ct_chain_ptrs_" & tag & "_" & $getCurrentProcessId() & ".ct")

proc firstDifference(file, image: openArray[byte], bs: uint32): string =
  ## "" when the file holds exactly the writer's image, else where it first
  ## differs.
  if file.len != image.len:
    return "the file is " & $file.len & " bytes and the writer's image " &
      $image.len
  for k in 0 ..< file.len:
    if file[k] != image[k]:
      let b = k div int(bs)
      return "block " & $b & " differs at byte " & $(k mod int(bs)) &
        " (mapping slot " & $((k mod int(bs)) div 8) & "): the file holds " &
        $file[k] & ", the writer's image " & $image[k]
  ""

proc onDisk(path: string, bs: uint32): Ctfs =
  ## The file as a reader sees it, enough of a `Ctfs` to walk a mapping.
  Ctfs(data: readCtfsFromFile(path).get(), blockSize: bs)

proc denseLevel3Member(): string =
  ## "" or the first failure.
  const bs = 1024'u32
  let usable = uint64(bs) div 8 - 1
  # The first block index level 3 maps: levels 1 and 2 map the ones before.
  let level3Start = levelCapacity(usable, 1) + levelCapacity(usable, 2)
  let path = tempPath("dense")
  removeFile(path)
  let created = createCtfsStreaming(path, blockSize = bs)
  if created.isErr: return "createCtfsStreaming failed: " & created.error
  var c = created.get()
  template fail(msg: string): untyped =
    discard c.abortCtfs()
    removeFile(path)
    return msg
  let added = c.addFile("deep.dat")
  if added.isErr: fail("addFile failed: " & added.error)
  var f = added.get()

  # Up to the last block level 2 maps, then a publication: the level-2 block
  # reaches the file and is clean again.
  let head = pattern(int(level3Start) * int(bs), 1)
  let wroteHead = c.writeToFile(f, head)
  if wroteHead.isErr:
    fail("the level-2 part did not write: " & wroteHead.error)
  c.publish()
  if c.ioFailure.len > 0: fail("publication failed: " & c.ioFailure)
  # Across into level 3, then a publication. Crossing writes the level-2
  # block's chain pointer.
  let tail = pattern(5 * int(bs) + 300, 2)
  let wroteTail = c.writeToFile(f, tail)
  if wroteTail.isErr:
    fail("the level-3 part did not write: " & wroteTail.error)
  c.publish()
  if c.ioFailure.len > 0: fail("publication failed: " & c.ioFailure)
  let whole = head & tail

  let mapRoot = readU64LE(c.data, c.fileEntryOffset(f.entryIndex) + 8)
  let level2 = c.readPtr(mapRoot, usable)
  let level3 = c.readPtr(level2, usable)
  if level2 == 0 or level3 == 0:
    fail("the writer's own image has no level-3 chain (level 2 at block " &
      $level2 & ", level 3 at block " & $level3 & "); the fixture does not " &
      "reach level 3")

  # A reader of the file now, as a concurrent reader would read it.
  let live = onDisk(path, bs)
  if live.readPtr(level2, usable) != level3:
    fail("after the publication that follows the crossing, the file's " &
      "level-2 block " & $level2 & " holds chain pointer " &
      $live.readPtr(level2, usable) & ", not the level-3 block " & $level3)
  let liveRead = readInternalFile(live.data, "deep.dat", bs)
  if liveRead.isErr:
    fail("after the publication that follows the crossing, the file's " &
      "deep.dat does not resolve: " & liveRead.error)
  if liveRead.get() != whole:
    fail("after the publication that follows the crossing, the file's " &
      "deep.dat is not the bytes written")

  let closed = c.closeCtfs()
  if closed.isErr:
    removeFile(path)
    return "closeCtfs failed: " & closed.error

  # The closed container, reopened.
  let disk = onDisk(path, bs)
  removeFile(path)
  let diff = firstDifference(disk.data, c.data, bs)
  if diff.len > 0:
    return "after close, the file is not the writer's image: " & diff
  let reread = readInternalFile(disk.data, "deep.dat", bs)
  if reread.isErr:
    return "after close, deep.dat does not resolve: " & reread.error
  if reread.get() != whole:
    return "after close, deep.dat is not the bytes written"
  ""

proc sparseChain(bs: uint32): string =
  ## "" or the first failure.
  let usable = uint64(bs) div 8 - 1
  let path = tempPath("sparse" & $bs)
  removeFile(path)
  let created = createCtfsStreaming(path, blockSize = bs)
  if created.isErr: return "createCtfsStreaming failed: " & created.error
  var c = created.get()
  template fail(msg: string): untyped =
    discard c.abortCtfs()
    removeFile(path)
    return "block size " & $bs & ": " & msg

  let mapRoot = c.allocBlock()
  c.zeroBlock(mapRoot)
  c.flushBlock(mapRoot)
  # (block index, data block, level): the first index of every level.
  var placed: seq[(uint64, uint64, uint32)]
  var levelStart = 0'u64
  for level in 1'u32 .. uint32(MaxChainLevels):
    let dataBlock = c.allocBlock()
    let marker = pattern(int(bs), int(level) * 41 + int(bs))
    copyMem(addr c.data[c.blockOffset(dataBlock)], unsafeAddr marker[0],
      int(bs))
    c.flushBlock(dataBlock)
    let inserted = c.insertDataBlock(mapRoot, levelStart, dataBlock)
    if inserted.isErr:
      fail("placing level " & $level & "'s first index " & $levelStart &
        " failed: " & inserted.error)
    placed.add (levelStart, dataBlock, level)
    c.publish()
    if c.ioFailure.len > 0: fail("publication failed: " & c.ioFailure)

    # The file now: every index placed so far resolves, to its own data.
    let live = onDisk(path, bs)
    for (idx, b, lv) in placed:
      let got = live.lookupDataBlock(mapRoot, idx)
      if got != b:
        fail("after the publication that placed level " & $level &
          ", the file resolves level " & $lv & "'s first index " & $idx &
          " to block " & $got & ", not " & $b)
    levelStart += levelCapacity(usable, level)

  let closed = c.closeCtfs()
  if closed.isErr:
    removeFile(path)
    return "block size " & $bs & ": closeCtfs failed: " & closed.error
  let disk = onDisk(path, bs)
  removeFile(path)
  let diff = firstDifference(disk.data, c.data, bs)
  if diff.len > 0:
    return "block size " & $bs & ": after close, the file is not the " &
      "writer's image: " & diff
  for (idx, b, lv) in placed:
    let got = disk.lookupDataBlock(mapRoot, idx)
    if got != b:
      return "block size " & $bs & ": after close, the file resolves level " &
        $lv & "'s first index " & $idx & " to block " & $got & ", not " & $b
    let marker = pattern(int(bs), int(lv) * 41 + int(bs))
    let at = disk.blockOffset(b)
    if disk.data[at ..< at + int(bs)] != marker:
      return "block size " & $bs & ": after close, level " & $lv &
        "'s data block " & $b & " does not hold what was written"
  ""

proc check(): string =
  ## "" or the first failure.
  result = denseLevel3Member()
  if result.len > 0: return
  for bs in [1024'u32, 2048'u32, 4096'u32]:
    result = sparseChain(bs)
    if result.len > 0: return

when isMainModule:
  let args = commandLineParams()
  if args.len > 0 and args[0] == "--arm":
    let msg = check()
    let fired = keyedMutationFired
    echo "  arm ", args[1], ": fired ", fired, "; ",
      (if msg.len > 0: "caught: " & msg else: "NOT caught")
    quit(if fired == 0: 5 elif msg.len > 0: 3 else: 4)
  let msg = check()
  if msg.len > 0:
    echo "FAIL: ", msg
    quit(1)
  putEnv("CTFS_KEYED_MUTATE", Arm)
  let p = startProcess(getAppFilename(), args = ["--arm", Arm],
                       options = {poParentStreams})
  let rc = p.waitForExit()
  close(p)
  if rc != 3:
    echo "FAIL: the mutation arm ", Arm, " exited ", rc, ", not 3 (caught)"
    quit(1)
  echo "PASS test_chain_pointers_reach_the_file"
