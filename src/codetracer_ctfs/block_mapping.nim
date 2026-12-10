when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions]

{.push raises: [].}

## Multi-level chain mapping for CTFS block allocation.
##
## Implements the bottom-up chain mapping model (up to 5 levels,
## matching the Rust implementation):
##   Level 1 (root): entries[0..N-2] are direct data block pointers.
##     entries[N-1] points to a level-2 mapping block (or 0 if not needed).
##   Level 2: entries[0..N-2] each point to level-1 sub-blocks.
##     entries[N-1] points to a level-3 mapping block (or 0 if not needed).
##   Level k: same pattern, up to level 5.

import std/[algorithm, tables]
import results
import ./types
import ./os_io

# --- the image: the root region in `data`, the rest in `cache` or the file ---

const
  DefaultResidentBytes* = 1 shl 20
    ## Clean blocks a streaming container keeps in memory beyond those it
    ## must (`BlockCache.capacity`), in bytes: 256 blocks of 4 KiB.
  DefaultSpillBytes* = 2 shl 20
    ## Blocks written since the last publication that a streaming container
    ## holds before it hands them to the file unasked (`BlockCache.spillAt`),
    ## in bytes.
  MaxRunWrite = 256
    ## The most blocks one write of `writeDirtyBlocks` carries: a longer run
    ## of dirty blocks is written in pieces, so the bytes gathered for one
    ## write stay bounded too.

proc newBlockCache*(blockSize: uint32, residentBytes = DefaultResidentBytes,
                    spillBytes = DefaultSpillBytes): BlockCache =
  ## The block cache of a streaming container (`Ctfs.cache`).
  let bs = max(int(blockSize), 1)
  let capacity = max(residentBytes div bs, 4)
  BlockCache(capacity: capacity, evictAt: capacity + capacity div 4,
             spillAt: max(spillBytes div bs, 1))

proc imageLen*(c: Ctfs): int =
  ## The container image's length in bytes. Built in memory, `data` is the
  ## image; streaming, it is every allocated block, most of them not in
  ## `data`.
  if c.cache == nil: c.data.len
  else: max(c.data.len, int(c.nextFreeBlock) * int(c.blockSize))

proc residentImageBytes*(c: Ctfs): int =
  ## The bytes of container image this writer holds in memory: `data` and
  ## the blocks in `cache`, including the slots it keeps for reuse.
  result = c.data.len
  if c.cache != nil:
    for s in c.cache.slots:
      result += s.len

proc isDirtyMarked(c: Ctfs, blk: uint64): bool {.inline.} =
  int(blk) < c.dirtyMark.len and c.dirtyMark[int(blk)]

proc readBack(c: Ctfs, blk: uint64, dst: var seq[byte]) =
  ## Block `blk` as the file holds it into `dst`; zeroes past the file's end.
  ## A container whose file is already closed reads it from its path.
  let bs = int(c.blockSize)
  let at = int64(blk) * int64(bs)
  var got = -1
  if c.streamFile != nil:
    got = readAtOs(c.streamFile, at, addr dst[0], bs)
  elif c.streamPath.len > 0:
    try:
      var f = open(c.streamPath, fmRead)
      got = readAtOs(f, at, addr dst[0], bs)
      f.close()
    except IOError, OSError:
      got = -1
  if got < 0:
    got = 0
    if c.cache.readFailure.len == 0:
      c.cache.readFailure = "cannot read block " & $blk & " back from " &
        c.streamPath
  if got < bs:
    zeroMem(addr dst[got], bs - got)
  inc c.cache.loads

proc evict(c: Ctfs) =
  ## Drop the least recently used blocks the file holds as the cache holds
  ## them, down to `capacity`. A block written since the last publication
  ## (`dirtyMark`) or with a change not yet handed over (`pendHi`) stays.
  let cc = c.cache
  if cc.index.len < cc.evictAt:
    return
  var cand: seq[(uint64, int)]
  for slot in 0 ..< cc.owner.len:
    let b = cc.owner[slot]
    if b != 0'u64 and cc.pendHi[slot] == 0 and not c.isDirtyMarked(b):
      cand.add (cc.lastUse[slot], slot)
  cand.sort()
  let n = min(cc.index.len - cc.capacity, cand.len)
  for k in 0 ..< n:
    let slot = cand[k][1]
    cc.index.del(cc.owner[slot])
    cc.owner[slot] = 0
    cc.free.add slot
  # Slots kept for reuse are bounded by the same capacity; the memory of the
  # others goes back, so a burst of pinned blocks does not stay allocated.
  var kept = 0
  for slot in cc.free:
    if cc.slots[slot].len > 0:
      if kept < cc.capacity div 4:
        inc kept
      else:
        cc.slots[slot] = @[]
  cc.evictAt = max(cc.capacity + cc.capacity div 4,
                   cc.index.len + max(1, cc.capacity div 4))

proc slotOf(c: Ctfs, blk: uint64, fresh: bool): int =
  ## The cache slot holding block `blk`, brought in when absent: zeroed when
  ## `fresh` (a block just allocated, which the file does not hold yet), read
  ## back from the file otherwise.
  let cc = c.cache
  inc cc.tick
  let s = cc.index.getOrDefault(blk, -1)
  if s >= 0:
    cc.lastUse[s] = cc.tick
    if fresh:
      zeroMem(addr cc.slots[s][0], cc.slots[s].len)
    return s
  c.evict()
  let bs = int(c.blockSize)
  var slot: int
  if cc.free.len > 0:
    slot = cc.free.pop()
  else:
    slot = cc.owner.len
    cc.slots.add newSeq[byte]()
    cc.owner.add 0'u64
    cc.lastUse.add 0'u64
    cc.pendLo.add 0
    cc.pendHi.add 0
  if cc.slots[slot].len != bs:
    cc.slots[slot] = newSeq[byte](bs)
  if fresh:
    zeroMem(addr cc.slots[slot][0], bs)
  else:
    c.readBack(blk, cc.slots[slot])
  cc.owner[slot] = blk
  cc.lastUse[slot] = cc.tick
  cc.pendLo[slot] = 0
  cc.pendHi[slot] = 0
  cc.index[blk] = slot
  slot

proc cachedSpan(c: Ctfs, off: int, n: int): tuple[slot, within: int] =
  ## The slot and in-block offset of `n` bytes at image offset `off`, which
  ## lie in one block past the root region.
  if c.cache == nil:
    # Built in memory, `data` is the whole image: past it is past the image,
    # the IndexDefect indexing `data` gave before the cache existed.
    raise newException(IndexDefect, "image access at " & $off & " (" & $n &
      " bytes) is past the " & $c.data.len & "-byte container image")
  let bs = int(c.blockSize)
  let within = off mod bs
  doAssert off >= c.data.len and within + n <= bs,
    "image access at " & $off & " (" & $n & " bytes) spans a block boundary " &
    "or the end of the root region"
  (c.slotOf(uint64(off div bs), fresh = false), within)

proc imageRead*(c: Ctfs, off: int, dst: pointer, n: int) =
  ## Copy `n` bytes of the image at `off` to `dst`, across blocks if need be.
  var done = 0
  let bs = int(c.blockSize)
  while done < n:
    let at = off + done
    let p = cast[pointer](cast[uint](dst) + uint(done))
    if at < c.data.len:
      let k = min(n - done, c.data.len - at)
      copyMem(p, unsafeAddr c.data[at], k)
      done += k
    else:
      let k = min(n - done, bs - at mod bs)
      let (slot, within) = c.cachedSpan(at, k)
      copyMem(p, addr c.cache.slots[slot][within], k)
      done += k

proc imageBytes*(c: Ctfs, off: int, n: int): seq[byte] =
  ## `n` bytes of the image at `off`.
  result = newSeq[byte](n)
  if n > 0:
    c.imageRead(off, addr result[0], n)

proc imageWrite*(c: var Ctfs, off: int, src: pointer, n: int) =
  ## Store `n` bytes from `src` at image offset `off`, within one block (or
  ## within the root region). A streaming caller hands them to the file with
  ## `flushBlockRange` or `flushBlock`; until then the block stays in memory.
  if n <= 0:
    return
  if off + n <= c.data.len:
    copyMem(addr c.data[off], src, n)
    return
  let (slot, within) = c.cachedSpan(off, n)
  copyMem(addr c.cache.slots[slot][within], src, n)
  let cc = c.cache
  if cc.pendHi[slot] == 0:
    cc.pendLo[slot] = within
    cc.pendHi[slot] = within + n
  else:
    cc.pendLo[slot] = min(cc.pendLo[slot], within)
    cc.pendHi[slot] = max(cc.pendHi[slot], within + n)

proc imageWrite*(c: var Ctfs, off: int, bytes: openArray[byte]) =
  if bytes.len > 0:
    c.imageWrite(off, unsafeAddr bytes[0], bytes.len)

proc imageU64*(c: Ctfs, off: int): uint64 =
  ## The little-endian u64 at image offset `off`.
  if off + 8 <= c.data.len:
    return readU64LE(c.data, off)
  var b: array[8, byte]
  c.imageRead(off, addr b[0], 8)
  fromBytesLE(uint64, b)

proc setImageU64*(c: var Ctfs, off: int, val: uint64) =
  ## Store `val` little-endian at image offset `off`.
  if off + 8 <= c.data.len:
    writeU64LE(c.data, off, val)
    return
  var b = toBytesLE(val)
  c.imageWrite(off, addr b[0], 8)

proc handedOver*(c: Ctfs, offset: int, size: int) =
  ## The file now holds the image's bytes `[offset, offset + size)`: a block
  ## whose pending change lies inside them has none left. `handToOs` calls it;
  ## a caller that wrote the image's bytes with `handBytesToOs` calls it too.
  if c.cache == nil or size <= 0 or offset + size <= c.data.len:
    return
  let bs = int(c.blockSize)
  let first = max(offset, c.data.len) div bs
  let last = (offset + size - 1) div bs
  for b in first .. last:
    let slot = c.cache.index.getOrDefault(uint64(b), -1)
    if slot < 0 or c.cache.pendHi[slot] == 0:
      continue
    let lo = max(offset, b * bs) - b * bs
    let hi = min(offset + size, (b + 1) * bs) - b * bs
    if lo <= c.cache.pendLo[slot] and c.cache.pendHi[slot] <= hi:
      c.cache.pendLo[slot] = 0
      c.cache.pendHi[slot] = 0

proc handToOs*(c: var Ctfs, offset: int, size: int): bool =
  ## Hand `size` bytes of the image at `offset` to the operating system, in
  ## one positioned write (`os_io.nim`); every byte a streaming container
  ## writes after its creation goes through here. The write tap sees the write
  ## first. A failure is kept in `ioFailure` (the first one) and returned as
  ## `false`; the caller keeps what it could not write dirty.
  if size <= 0:
    return true
  var gathered: seq[byte]
  var src: pointer
  if offset + size <= c.data.len:
    src = addr c.data[offset]
  else:
    let bs = int(c.blockSize)
    if offset >= c.data.len and offset mod bs + size <= bs:
      let (slot, within) = c.cachedSpan(offset, size)
      src = addr c.cache.slots[slot][within]
    else:
      gathered = c.imageBytes(offset, size)
      src = addr gathered[0]
  if c.writeTap != nil:
    c.writeTap(int64(offset),
      toOpenArray(cast[ptr UncheckedArray[byte]](src), 0, size - 1))
  let r = writeAtOs(c.streamFile, int64(offset), src, size)
  if r.isErr:
    if c.ioFailure.len == 0:
      c.ioFailure = r.error
    return false
  c.handedOver(offset, size)
  true

proc handBytesToOs*(c: var Ctfs, offset: int, bytes: openArray[byte]): bool =
  ## Hand `bytes` to the operating system at image offset `offset`, in one
  ## positioned write: a value the writer holds apart from the image (an
  ## entry as of an earlier phase of a seal). As `handToOs` otherwise.
  if bytes.len == 0:
    return true
  if c.writeTap != nil:
    c.writeTap(int64(offset), bytes)
  let r = writeAtOs(c.streamFile, int64(offset), unsafeAddr bytes[0], bytes.len)
  if r.isErr:
    if c.ioFailure.len == 0:
      c.ioFailure = r.error
    return false
  true

proc writeDirtyBlocks*(c: var Ctfs) =
  ## Hand every block written since the last publication, outside the root
  ## region, to the operating system: in block order, each run of consecutive
  ## blocks in one write (`ctfs-container.md` §6, "Writer Protocol" steps 1-3,
  ## and "Durability") — a run longer than `MaxRunWrite` blocks in writes of
  ## that many. A run whose write fails stays dirty, so the next publication
  ## writes it again. Root-region blocks are dropped from the set: the root is
  ## published entry by entry (`publishEntry`), and so are blocks past the
  ## allocated ones (a refused append gave them back).
  if c.dirtyBlocks.len == 0:
    return
  let rootBlocks = c.rootBlockCount()
  c.dirtyBlocks.sort()
  let bs = int(c.blockSize)
  let image = c.imageLen()
  var keep: seq[uint64] = @[]
  var i = 0
  while i < c.dirtyBlocks.len:
    var j = i
    while j + 1 < c.dirtyBlocks.len and
        c.dirtyBlocks[j + 1] == c.dirtyBlocks[j] + 1:
      inc j
    var first = c.dirtyBlocks[i]
    let last = c.dirtyBlocks[j]
    if last >= rootBlocks:
      if first < rootBlocks:
        first = rootBlocks
      var b = first
      while b <= last:
        let e = min(last, b + uint64(MaxRunWrite) - 1)
        let off = int(b) * bs
        let size = min(int(e + 1) * bs, image) - off
        if size > 0 and not c.handToOs(off, size):
          for k in b .. e: keep.add k
        b = e + 1
    i = j + 1
  for b in c.dirtyBlocks:
    c.dirtyMark[int(b)] = false
  c.dirtyBlocks.setLen(0)
  for b in keep:
    c.dirtyMark[int(b)] = true
    c.dirtyBlocks.add b

proc spillDirtyBlocks(c: var Ctfs) =
  ## A streaming writer holding `spillAt` blocks written since its last
  ## publication hands them to the file now (`writeDirtyBlocks`): data
  ## written ahead of the seal that publishes it, which `ctfs-container.md`
  ## §6, "Durability", allows. Nothing is published, so a reader sees no
  ## more than before. The next attempt waits for as many blocks again, so a
  ## file that refuses the writes is not retried at every block.
  c.writeDirtyBlocks()
  c.cache.spillAt = max(c.cache.spillAt, c.dirtyBlocks.len + c.cache.capacity)

proc markDirty*(c: var Ctfs, offset: int, size: int) =
  if size <= 0:
    return
  let bs = int(c.blockSize)
  let first = offset div bs
  let last = (offset + size - 1) div bs
  if c.dirtyMark.len <= last:
    c.dirtyMark.setLen(last + 1 + c.dirtyMark.len div 2)
  for b in first .. last:
    if not c.dirtyMark[b]:
      c.dirtyMark[b] = true
      c.dirtyBlocks.add(uint64(b))
    if c.cache != nil:
      # The whole block is written when it is flushed: nothing is pending
      # beyond its dirty mark, which keeps it in memory until then.
      let slot = c.cache.index.getOrDefault(uint64(b), -1)
      if slot >= 0:
        c.cache.pendLo[slot] = 0
        c.cache.pendHi[slot] = 0
  if c.cache != nil and c.deferWrites and
      c.dirtyBlocks.len >= c.cache.spillAt and
      c.rootPublicationOrder.len == 0 and c.sealObserver == nil:
    c.spillDirtyBlocks()

proc flushBlockRange*(c: var Ctfs, offset: int, size: int) =
  ## Write a range of in-memory data to the streaming file — or, in deferred
  ## mode, note it for the next `publish`.
  ##
  ## A failed write is not reported, as in `publish`: `closeCtfs` writes the
  ## whole image again and reports the failure of that write.
  if not c.streaming:
    return
  if offset + size > c.imageLen():
    return
  if c.deferWrites:
    c.markDirty(offset, size)
    return
  if not c.handToOs(offset, size):
    c.markDirty(offset, size)

proc flushBlock*(c: var Ctfs, blockNum: uint64) =
  ## Write a single block to the streaming file.
  if not c.streaming:
    return
  let offset = c.blockOffset(blockNum)
  let size = int(c.blockSize)
  c.flushBlockRange(offset, size)

proc flushRootBlocks*(c: var Ctfs) =
  ## Write the whole root region — the header and every block of the
  ## file-entry array (`rootBlockCount`) — to the streaming file.  Block 0
  ## alone is not enough once the entry array overflows into later blocks.
  if not c.streaming:
    return
  let n = c.rootBlockCount()
  c.flushBlockRange(0, int(n) * int(c.blockSize))

proc allocBlock*(c: var Ctfs): uint64 =
  ## Allocate the next free block. Built in memory, the image grows by it;
  ## streaming, it is a zeroed block in `cache`, which the file takes over
  ## (`flushBlock`) and the cache drops once it is no longer in use — the
  ## image is not kept whole in memory a second time.
  let blk = c.nextFreeBlock
  c.nextFreeBlock += 1
  if c.cache != nil:
    discard c.slotOf(blk, fresh = true)
  else:
    let needed = int(c.nextFreeBlock) * int(c.blockSize)
    if needed > c.data.len:
      c.data.setLen(needed)
  # When streaming, write the new (zeroed) block to disk immediately
  # so the file size on disk grows to match the image.
  if c.streaming:
    c.flushBlock(blk)
  blk

proc dropCachedBlocks*(c: var Ctfs, first: uint64, last = high(uint64)) =
  ## Forget the cached blocks `first .. last`, changes included: they were
  ## given back (a refused append) or became root region (a root growth).
  if c.cache == nil:
    return
  let cc = c.cache
  for slot in 0 ..< cc.owner.len:
    let b = cc.owner[slot]
    if b != 0'u64 and b >= first and b <= last:
      cc.index.del(b)
      cc.owner[slot] = 0
      cc.pendLo[slot] = 0
      cc.pendHi[slot] = 0
      cc.free.add slot

proc copyBlock*(c: var Ctfs, src, dst: uint64) =
  ## Copy block `src` over block `dst`.
  var b = c.imageBytes(c.blockOffset(src), int(c.blockSize))
  c.imageWrite(c.blockOffset(dst), addr b[0], b.len)

proc zeroBlock*(c: var Ctfs, blockNum: uint64) =
  ## Zero out a block.
  var z = newSeq[byte](int(c.blockSize))
  c.imageWrite(c.blockOffset(blockNum), addr z[0], z.len)

proc readPtr*(c: Ctfs, blockNum: uint64, index: uint64): uint64 =
  ## Read a u64 pointer at a given entry index within a block.
  c.imageU64(c.blockOffset(blockNum) + int(index) * 8)

proc writePtr*(c: var Ctfs, blockNum: uint64, index: uint64, val: uint64) =
  ## Write a u64 pointer at a given entry index within a block.
  c.setImageU64(c.blockOffset(blockNum) + int(index) * 8, val)

proc levelCapacity*(usable: uint64, level: uint32): uint64 =
  ## Compute the number of data blocks addressable by a single level.
  ## Level 1: usable, Level 2: usable^2, Level k: usable^k
  var cap: uint64 = 1
  for i in 0 ..< level:
    # Saturating multiply to avoid overflow.
    let prev = cap
    cap = cap * usable
    if cap div usable != prev:
      return high(uint64)  # Overflow -> effectively unlimited.
  cap

# --- multi-level chain mapping ------------------------------------------------

proc navigateAndInsert*(c: var Ctfs, mappingBlock: uint64, level: uint32,
                        idxWithinLevel: uint64, dataBlock: uint64,
                        usable: uint64): Result[void, string] =
  ## Navigate within a level-k block to insert a data block pointer.
  ## For level 1: just write entries[idx] = dataBlock.
  ## For level k>1: find the sub-entry, follow/allocate, recurse.
  ##
  ## When the container is in streaming mode, every mapping block that we
  ## modify here must be flushed to disk; otherwise concurrent readers and
  ## post-crash inspectors will see stale (typically all-zero) contents and
  ## conclude that the data block pointer is "unallocated".  This was the
  ## bug behind M-CTFS-LargeFile: the writer flushed the root block and the
  ## level-2 chain block in `insertDataBlock`, but not the intermediate L1
  ## child block that was created and written here when crossing the first
  ## multi-level mapping boundary (e.g. block index 511 with block size
  ## 4096 — usable=511, so the 512th data block of a file is the first to
  ## need a level-2 mapping).
  if level == 1:
    assert idxWithinLevel < usable
    c.writePtr(mappingBlock, idxWithinLevel, dataBlock)
    if c.streaming:
      c.flushBlock(mappingBlock)
    return ok()

  # Level k > 1: each entry covers levelCapacity(usable, level-1) data blocks.
  let subCap = levelCapacity(usable, level - 1)
  let entryIdx = idxWithinLevel div subCap
  let subIdx = idxWithinLevel mod subCap

  assert entryIdx < usable

  # Read or allocate the sub-block.
  #
  # A null child is only legitimately "not allocated yet" when the index being
  # placed is the **first index this child covers**, i.e. `subIdx == 0`. A
  # mapping is filled in strictly increasing block-index order, so any other
  # remainder means an earlier insert already went through this pointer and a
  # zero here is damage — allocating over it would replace the only pointer to
  # the existing level-(k-1) subtree and orphan every data block under it, while
  # the append reported success. `CTFS-Binary-Format.md` §4, "Null pointers
  # during allocation". Pinned by `tests/test_write_null_data_block.nim`.
  var childBlock = c.readPtr(mappingBlock, entryIdx)
  var didAllocChild = false
  if childBlock == 0:
    if subIdx != 0:
      return err("null mapping pointer at block " & $mappingBlock & " index " &
        $entryIdx & " (level " & $level & "), but the index being placed is " &
        "not the first that pointer covers (offset " & $subIdx & " within it); " &
        "the mapping is damaged, and allocating a replacement here would " &
        "orphan the existing level-" & $(level - 1) & " subtree")
    childBlock = c.allocBlock()
    c.zeroBlock(childBlock)
    c.writePtr(mappingBlock, entryIdx, childBlock)
    didAllocChild = true

  # If we modified the current mapping block (by writing a new child pointer),
  # flush it so the change is visible on disk.  This matches the flush done
  # by `insertDataBlock` for the root and chain blocks, but extends the
  # invariant to every intermediate level encountered during descent.
  if didAllocChild and c.streaming:
    c.flushBlock(mappingBlock)

  c.navigateAndInsert(childBlock, level - 1, subIdx, dataBlock, usable)

proc insertDataBlock*(c: var Ctfs, rootBlock: uint64, blockIndex: uint64,
                      dataBlock: uint64): Result[void, string] =
  ## Insert a data block pointer at the given blockIndex using the
  ## bottom-up chain model matching the Rust CtfsWriter.
  ##
  ## **A null pointer encountered on the way is not always "not allocated
  ## yet".** Both null branches — the chain pointer below and
  ## `navigateAndInsert`'s child pointer — allocate a replacement mapping block,
  ## which is right only when the slot has genuinely never been used. On a
  ## container whose mapping was damaged (a crash between two flushes, say) the
  ## replacement overwrites the only pointer to the existing subtree, every data
  ## block under it becomes unreachable and unrecoverable, and the append
  ## reports success. That is data loss on the write path; block 0 survives, so
  ## it is not the header destruction `container.nim`'s `writeToFile` guards
  ## against, but it is the same zero on the same path.
  ##
  ## The two cases are distinguishable from the *index*, because a mapping is
  ## filled in strictly increasing block-index order: a pointer may be null only
  ## when the index being placed is the **first index that pointer covers**
  ## (`idx == 0` after rebasing at a level, `subIdx == 0` within a child).
  ## `CTFS-Binary-Format.md` §4, "Null pointers during allocation", states this
  ## normatively; the canonical Rust writer applies the identical rule at the
  ## identical two sites. Pinned by `tests/test_write_null_data_block.nim`.
  let usable = c.usableEntries()

  var idx = blockIndex
  var currentLevelBlock = rootBlock
  var level: uint32 = 1

  # Walk up through levels until we find which level contains this index.
  while true:
    let cap = levelCapacity(usable, level)
    if idx < cap:
      break
    idx -= cap
    level += 1

    if level > MaxChainLevels:
      return err("file too large: exceeds 5-level mapping")

    # Follow or create the chain pointer from currentLevelBlock[N-1].
    let chainPtr = c.readPtr(currentLevelBlock, usable)
    if chainPtr == 0:
      # Only legitimate for the first index this chain pointer covers.
      if idx != 0:
        return err("null chain pointer at block " & $currentLevelBlock &
          " following to level " & $level & ", but data block index " &
          $blockIndex & " is not the first index that pointer covers (offset " &
          $idx & " within level " & $level & "); the mapping is damaged, and " &
          "allocating a replacement here would orphan the existing level-" &
          $level & " subtree")
      let newBlock = c.allocBlock()
      c.zeroBlock(newBlock)
      c.writePtr(currentLevelBlock, usable, newBlock)
      # The block that now holds the chain pointer must reach the file like
      # every other mapping word. The root is flushed below; a level-k chain
      # block (k >= 2) is flushed by nothing else, so without this a member
      # that grows into level k + 1 lost its chain pointer on disk.
      if c.streaming and currentLevelBlock != rootBlock:
        c.flushBlock(currentLevelBlock)
      currentLevelBlock = newBlock
    else:
      currentLevelBlock = chainPtr

  # Navigate down from level to place the data block pointer.
  let res = c.navigateAndInsert(currentLevelBlock, level, idx, dataBlock, usable)

  # Flush the mapping block(s) when streaming so the data block pointer
  # is visible to concurrent readers and persists in the final file.
  if res.isOk and c.streaming:
    c.flushBlock(rootBlock)
    if currentLevelBlock != rootBlock:
      c.flushBlock(currentLevelBlock)

  res

proc navigateAndLookup*(c: Ctfs, mappingBlock: uint64, level: uint32,
                        idxWithinLevel: uint64, usable: uint64): uint64 =
  ## Navigate down through mapping blocks to find a data block pointer.
  ##
  ## **Returns 0 when the mapping does not resolve, and 0 is the only such
  ## signal.** The `level == 1` branch returns the slot verbatim, so a null
  ## slot already comes back as 0 — adding `if ptr == 0: return 0` there would
  ## be a no-op, which is why there is none. The multi-level branch's check
  ## below is not the same thing: without it the walk would *recurse into
  ## block 0* and resolve pointers out of the container header.
  ##
  ## The consequence is that this proc is not where a null slot can be caught.
  ## Block 0 is the header and the root directory, so `0` is a legal-looking
  ## block number that addresses byte offset 0 — every caller must therefore
  ## treat 0 as "unresolved" and refuse it *before* turning it into a byte
  ## offset. A reader that does not serves the header as content (the read-side
  ## defect closed in M61a); a writer that does not writes payload over the
  ## header and destroys the container (`container.nim`'s `writeToFile`, M61b).
  if level == 1:
    return c.readPtr(mappingBlock, idxWithinLevel)

  let subCap = levelCapacity(usable, level - 1)
  let entryIdx = idxWithinLevel div subCap
  let subIdx = idxWithinLevel mod subCap

  let childBlock = c.readPtr(mappingBlock, entryIdx)
  if childBlock == 0:
    return 0

  c.navigateAndLookup(childBlock, level - 1, subIdx, usable)

proc lookupDataBlock*(c: Ctfs, rootBlock: uint64,
                      blockIndex: uint64): uint64 =
  ## Look up the data block number at the given block index using the chain.
  let usable = c.usableEntries()

  var idx = blockIndex
  var currentLevelBlock = rootBlock
  var level: uint32 = 1

  # Walk up through levels.
  while true:
    let cap = levelCapacity(usable, level)
    if idx < cap:
      break
    idx -= cap
    level += 1
    if level > MaxChainLevels:
      return 0

    let chainPtr = c.readPtr(currentLevelBlock, usable)
    if chainPtr == 0:
      return 0
    currentLevelBlock = chainPtr

  # Navigate down to find the data block.
  c.navigateAndLookup(currentLevelBlock, level, idx, usable)
