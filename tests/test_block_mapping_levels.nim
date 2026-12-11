{.push raises: [].}

## The multi-level block mapping at its level boundaries
## (`CTFS-Binary-Format.md` §4, "up to 5 levels of indirection").
##
## A member's mapping root holds `usable = blockSize / 8 - 1` direct data
## block pointers and, in its last slot, a chain pointer to the level-2 block;
## a level-k block's entries each cover `usable^(k-1)` data blocks, and its
## last slot chains to level k+1, up to level 5. So the first data block index
## a level holds is the sum of the capacities of the levels below it, and the
## index after the last one level 5 holds is refused.
##
## No mocks: the real `insertDataBlock` / `lookupDataBlock` over a real
## in-memory container, and the real streaming writer and reader for the
## on-disk cases. A mapping is filled in increasing index order, and the
## first index a pointer covers may find it null, so placing the first index
## of every level needs only a handful of blocks: the walk allocates one chain
## block and one child per level instead of the terabytes a dense file that
## deep would need.

import std/[os, strutils]
import results
import codetracer_ctfs
import codetracer_ctfs/block_mapping

proc firstIndexOfLevel(usable: uint64, level: uint32): uint64 =
  ## The first data block index held at `level` (1-based).
  result = 0
  for l in 1'u32 ..< level:
    result += levelCapacity(usable, l)

proc freshRoot(c: var Ctfs): uint64 =
  ## A member's mapping root: a newly allocated, all-null block.
  c.allocBlock()

proc test_level_capacity_is_usable_to_the_level() {.raises: [].} =
  doAssert levelCapacity(511, 0) == 1
  doAssert levelCapacity(511, 1) == 511
  doAssert levelCapacity(511, 2) == 511'u64 * 511
  doAssert levelCapacity(127, 5) == 127'u64 * 127 * 127 * 127 * 127
  echo "PASS: test_level_capacity_is_usable_to_the_level"

proc test_level_capacity_saturates_instead_of_wrapping() {.raises: [].} =
  ## The documented contract: a capacity that does not fit a u64 is
  ## `high(uint64)` ("effectively unlimited"), never a wrapped-around small
  ## number that would send an index to the wrong level.
  doAssert levelCapacity(1'u64 shl 32, 1) == 1'u64 shl 32
  doAssert levelCapacity(1'u64 shl 32, 2) == high(uint64),
    "2^64 wrapped to " & $levelCapacity(1'u64 shl 32, 2)
  doAssert levelCapacity(1'u64 shl 32, 3) == high(uint64)
  doAssert levelCapacity(3'u64 shl 31, 2) == high(uint64)
  echo "PASS: test_level_capacity_saturates_instead_of_wrapping"

proc checkFiveLevels(blockSize: uint32) {.raises: [].} =
  var c = createCtfs(blockSize = blockSize)
  let usable = c.usableEntries()
  doAssert usable == uint64(blockSize div 8) - 1
  let root = c.freshRoot()

  # Index 0, the last direct slot, the first index of every level, and —
  # inside level 2 — a whole level-1 child plus the first index of the next
  # one, so an index is resolved through a non-zero entry of a level-2 block.
  var placed: seq[(uint64, uint64)] = @[]
  let l2 = firstIndexOfLevel(usable, 2)
  var indices = @[0'u64, usable - 1]
  for k in 0'u64 .. usable:
    indices.add(l2 + k)
  for level in 3'u32 .. MaxChainLevels:
    indices.add(firstIndexOfLevel(usable, level))
  for idx in indices:
    let data = c.allocBlock()
    let r = c.insertDataBlock(root, idx, data)
    doAssert r.isOk, "block size " & $blockSize & ", index " & $idx & ": " &
      r.error
    placed.add((idx, data))

  for (idx, data) in placed:
    doAssert c.lookupDataBlock(root, idx) == data,
      "block size " & $blockSize & ", index " & $idx & " resolved to " &
      $c.lookupDataBlock(root, idx) & ", want " & $data

  # One past the last index level 5 holds is beyond the mapping: refused on
  # the write side, unresolved (0) on the read side, and nothing is written.
  let beyond = firstIndexOfLevel(usable, MaxChainLevels + 1)
  let before = c.nextFreeBlock
  let r = c.insertDataBlock(root, beyond, c.allocBlock())
  doAssert r.isErr, "index " & $beyond & " is past level 5 but was placed"
  doAssert "5-level" in r.error, r.error
  doAssert c.lookupDataBlock(root, beyond) == 0
  doAssert c.nextFreeBlock == before + 1, "the refused insert allocated"

  # Indices the walk has not placed resolve to 0 ("unresolved"), at every
  # level, instead of being read out of block 0: a null direct slot, a null
  # child of a level-2 block, and a chain pointer that was never set.
  doAssert c.lookupDataBlock(root, 1) == 0
  doAssert c.lookupDataBlock(root, l2 + 2 * usable) == 0,
    "a null level-2 child resolved to " &
    $c.lookupDataBlock(root, l2 + 2 * usable)
  doAssert c.lookupDataBlock(root, l2 + usable + 1) == 0

  var c2 = createCtfs(blockSize = blockSize)
  let root2 = c2.freshRoot()
  doAssert c2.insertDataBlock(root2, 0, c2.allocBlock()).isOk
  for level in 2'u32 .. MaxChainLevels:
    let idx = firstIndexOfLevel(usable, level)
    doAssert c2.lookupDataBlock(root2, idx) == 0,
      "level " & $level & " has no chain pointer, yet index " & $idx &
      " resolved to " & $c2.lookupDataBlock(root2, idx)

proc test_every_level_up_to_five_is_addressable() {.raises: [].} =
  for bs in [1024'u32, 2048, 4096]:
    checkFiveLevels(bs)
  echo "PASS: test_every_level_up_to_five_is_addressable"

proc pattern(n: int): seq[byte] =
  result = newSeq[byte](n)
  for i in 0 ..< n:
    result[i] = byte((i * 31 + i div 1024 + 17) mod 251)

proc tmpPath(name: string): string =
  result = getTempDir() / ("ctfs_levels_" & name & "_" & $getCurrentProcessId() &
    ".ctfs")
  try:
    removeFile(result)
  except OSError:
    discard

proc checkOnDisk(path, member: string, want: seq[byte], what: string) {.raises: [].} =
  let disk = readCtfsFromFile(path)
  doAssert disk.isOk, disk.error
  let got = readInternalFile(disk.get(), member, blockSize = 1024)
  doAssert got.isOk, what & ": " & got.error
  let bytes = got.get()
  doAssert bytes.len == want.len,
    what & ": " & $bytes.len & " bytes on disk, want " & $want.len
  for i in 0 ..< want.len:
    doAssert bytes[i] == want[i], what & ": byte " & $i & " (block " &
      $(i div 1024) & ") differs on disk"

proc streamInWindows(name: string, windows: openArray[int]) {.raises: [].} =
  ## Write a 1 KiB-block streaming member in `windows` (block counts), with a
  ## publication after each, and after every publication check what is on
  ## disk — as a concurrent reader would see it — before the container is
  ## closed. A mapping block changed in a later window than the one that
  ## allocated it is only on disk if the walk publishes it.
  let path = tmpPath(name)
  var c = createCtfsStreaming(path, blockSize = 1024).get()
  var f = c.addFile("big.dat").get()
  var total = 0
  for n in windows:
    total += n
  let all = pattern(total * 1024)
  var at = 0
  for w, n in windows:
    doAssert c.writeToFile(f, all.toOpenArray(at * 1024, (at + n) * 1024 - 1)).isOk
    at += n
    c.syncAllEntries()
    checkOnDisk(path, "big.dat", all[0 ..< at * 1024],
      name & ", after window " & $w & " (" & $at & " blocks)")
  doAssert c.closeCtfs().isOk
  checkOnDisk(path, "big.dat", all, name & ", after close")
  try: removeFile(path) except OSError: discard

proc test_a_later_write_into_a_level_1_child_is_published() {.raises: [].} =
  ## Level 2 at 1 KiB blocks starts at index 127. The first window allocates
  ## the level-2 block and its first level-1 child; the second window only
  ## adds pointers to that existing child.
  streamInWindows("l1child", [130, 5, 1])
  echo "PASS: test_a_later_write_into_a_level_1_child_is_published"

proc test_a_new_child_under_an_existing_level_2_block_is_published() {.raises: [].} =
  ## Level 3 at 1 KiB blocks starts at index 127 + 127^2 = 16256, and its
  ## first level-2 block covers 127^2 indices in level-1 children of 127.
  ## The second window allocates a new level-1 child under a level-2 block
  ## that an earlier window allocated: the level-2 block's new pointer has to
  ## reach the disk.
  streamInWindows("l3child", [16256 + 127, 1, 3])
  echo "PASS: test_a_new_child_under_an_existing_level_2_block_is_published"

proc test_a_level_2_chain_pointer_set_in_a_later_window_is_published() {.raises: [].} =
  ## The member's mapping root is allocated, and filled with direct pointers,
  ## in the first window; the second window crosses into level 2, which
  ## writes the root's chain pointer: the root has to be published again.
  streamInWindows("l2chain", [127, 3])
  echo "PASS: test_a_level_2_chain_pointer_set_in_a_later_window_is_published"

proc test_a_level_3_chain_pointer_set_in_a_later_window_is_published() {.raises: [].} =
  ## The first window fills levels 1 and 2 exactly (127 + 127^2 = 16256
  ## blocks), so its publication is the last one that sees the level-2 block
  ## change as a level-2 block. The second window crosses into level 3, which
  ## writes the level-2 block's chain pointer: that block is neither the
  ## member's mapping root nor the level-3 block the walk descends from, and
  ## it has to be published again, or a reader of the file finds no chain
  ## pointer to level 3.
  streamInWindows("l3chain", [16256, 3])
  echo "PASS: test_a_level_3_chain_pointer_set_in_a_later_window_is_published"

proc test_a_chain_pointer_set_in_a_later_publication_is_published_at_every_level() {.raises: [].} =
  ## The same at every level a member can cross into: placing the first index
  ## of level k sets the chain pointer of the level-(k-1) block, which an
  ## earlier publication wrote. Placed sparsely, as in
  ## `test_every_level_up_to_five_is_addressable`, with a publication after
  ## each index, and each index resolved through the file's bytes as they
  ## stand then, with `lookupDataBlock`: a sparse member cannot be read whole
  ## through `readInternalFile`, which the level-3 case above already uses.
  let path = tmpPath("chains")
  var c = createCtfsStreaming(path, blockSize = 1024).get()
  let usable = c.usableEntries()
  let root = c.freshRoot()
  var placed: seq[(uint64, uint64)] = @[]
  for level in 1'u32 .. MaxChainLevels:
    let idx = firstIndexOfLevel(usable, level)
    let data = c.allocBlock()
    let r = c.insertDataBlock(root, idx, data)
    doAssert r.isOk, "index " & $idx & ": " & r.error
    placed.add((idx, data))
    c.syncAllEntries()
    let disk = readCtfsFromFile(path)
    doAssert disk.isOk, disk.error
    let onDisk = Ctfs(data: disk.get(), blockSize: 1024)
    for (i, want) in placed:
      doAssert onDisk.lookupDataBlock(root, i) == want,
        "after placing the first index of level " & $level & ", index " &
        $i & " resolves to block " & $onDisk.lookupDataBlock(root, i) &
        " in the file, want " & $want
  doAssert c.closeCtfs().isOk
  try: removeFile(path) except OSError: discard
  echo "PASS: test_a_chain_pointer_set_in_a_later_publication_is_published_at_every_level"

proc test_a_publication_writes_each_block_once() {.raises: [].} =
  ## A publication hands every block written since the last one to the
  ## operating system once, each run of consecutive blocks in one write
  ## (`ctfs-container.md` §6, "Durability"): a block the mapping walk touched
  ## many times (the member's mapping root gets a pointer per data block) is
  ## not written once per touch.
  let path = tmpPath("once")
  var c = createCtfsStreaming(path, blockSize = 1024).get()
  var f = c.addFile("many.dat").get()
  var writes: ref seq[(int64, int)]
  new(writes)
  let rootEnd = int64(c.rootRegionBytes())
  c.writeTap = proc (offset: int64, bytes: openArray[byte]) {.closure, gcsafe,
      raises: [].} =
    if offset >= rootEnd:
      writes[].add((offset, bytes.len))
  for round in 0 ..< 2:
    writes[].setLen(0)
    # Forty blocks, one write call per block: the mapping root is touched by
    # every one of them.
    for i in 0 ..< 40:
      doAssert c.writeToFile(f, pattern(1024)).isOk
    c.syncAllEntries()
    doAssert writes[].len > 0
    var covered: seq[int] = @[]
    for (off, len) in writes[]:
      doAssert off mod 1024 == 0 and len mod 1024 == 0,
        "round " & $round & ": a partial-block write at " & $off
      for b in 0 ..< len div 1024:
        let blk = int(off div 1024) + b
        doAssert blk notin covered,
          "round " & $round & ": block " & $blk & " written twice in one " &
          "publication (" & $writes[] & ")"
        covered.add(blk)
  c.writeTap = nil
  doAssert c.closeCtfs().isOk
  try: removeFile(path) except OSError: discard
  echo "PASS: test_a_publication_writes_each_block_once"

proc fileBytes(path: string): seq[byte] {.raises: [].} =
  var s = ""
  try:
    s = readFile(path)
  except IOError:
    doAssert false, "cannot read " & path
  result = newSeq[byte](s.len)
  if s.len > 0:
    copyMem(addr result[0], addr s[0], s.len)

proc test_replaying_the_write_tap_reproduces_the_file() {.raises: [].} =
  ## `Ctfs.writeTap` is called with every write the container hands the
  ## operating system: replaying what it saw over the file as created gives
  ## the file on disk, for ordinary members and for a keyed member, whose
  ## seal publishes entries the writer holds apart from the image.
  let path = tmpPath("tap")
  var c = createCtfsStreaming(path, blockSize = 1024).get()
  var replay: ref seq[byte]
  new(replay)
  replay[] = fileBytes(path)
  c.writeTap = proc (offset: int64, bytes: openArray[byte]) {.closure, gcsafe,
      raises: [].} =
    let o = int(offset)
    if replay[].len < o + bytes.len:
      replay[].setLen(o + bytes.len)
    for i in 0 ..< bytes.len:
      replay[][o + i] = bytes[i]
  proc onDisk(): seq[byte] = fileBytes(path)
  var f = c.addFile("plain.dat").get()
  doAssert c.writeToFile(f, pattern(3000)).isOk
  c.syncAllEntries()
  doAssert onDisk() == replay[], "after a publication"
  var m = c.createKMember("keyed.rec").get()
  for k in 0 ..< 5:
    var rec: array[16, byte]
    writeU64LE(rec, 0, uint64(k))
    writeU64LE(rec, 8, uint64(k * k))
    discard c.appendRecord(m, 16, rec).get()
  var p = initSealPlan(c)
  p.barrier()
  p.publishEntries(c, [m])
  doAssert c.executeSeal(p).isOk
  doAssert onDisk() == replay[], "after a keyed seal"
  c.writeTap = nil
  doAssert c.closeCtfs().isOk
  try: removeFile(path) except OSError: discard
  echo "PASS: test_replaying_the_write_tap_reproduces_the_file"

when isMainModule:
  test_level_capacity_is_usable_to_the_level()
  test_level_capacity_saturates_instead_of_wrapping()
  test_every_level_up_to_five_is_addressable()
  test_a_later_write_into_a_level_1_child_is_published()
  test_a_new_child_under_an_existing_level_2_block_is_published()
  test_a_level_2_chain_pointer_set_in_a_later_window_is_published()
  test_a_level_3_chain_pointer_set_in_a_later_window_is_published()
  test_a_chain_pointer_set_in_a_later_publication_is_published_at_every_level()
  test_a_publication_writes_each_block_once()
  test_replaying_the_write_tap_reproduces_the_file()
