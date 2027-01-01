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

import results
import ./types
import ./os_io

proc writeStream(c: var Ctfs, offset: int64, data: pointer, len: int): bool =
  ## One positioned write to the streaming file, by the library or by the
  ## caller's `write`. The first failure is kept in `ioFailure`. A write the
  ## caller refused is the last one asked for.
  if c.streamCalls.write != nil:
    if c.streamRefused:
      return false
    let outcome = c.streamCalls.write(c.streamCalls.context, offset, data, len)
    if outcome == swDone:
      return true
    c.streamRefused = outcome == swRefused
    if c.ioFailure.len == 0:
      c.ioFailure = "the write at offset " & $offset &
        (if c.streamRefused: " was refused" else: " failed")
    return false
  let r = writeAtOs(c.streamFile, offset, data, len)
  if r.isErr:
    if c.ioFailure.len == 0:
      c.ioFailure = r.error
    return false
  true

proc handToOs*(c: var Ctfs, offset: int, size: int): bool =
  ## Hand `size` bytes of the image at `offset` to the operating system, in
  ## one positioned write (`os_io.nim`); every byte a streaming container
  ## writes after its creation goes through here. The write tap sees the write
  ## first. A failure is kept in `ioFailure` (the first one) and returned as
  ## `false`; the caller keeps what it could not write dirty.
  if size <= 0:
    return true
  if c.writeTap != nil:
    c.writeTap(int64(offset), c.data.toOpenArray(offset, offset + size - 1))
  c.writeStream(int64(offset), addr c.data[offset], size)

proc handBytesToOs*(c: var Ctfs, offset: int, bytes: openArray[byte]): bool =
  ## Hand `bytes` to the operating system at image offset `offset`, in one
  ## positioned write: a value the writer holds apart from the image (an
  ## entry as of an earlier phase of a seal). As `handToOs` otherwise.
  if bytes.len == 0:
    return true
  if c.writeTap != nil:
    c.writeTap(int64(offset), bytes)
  c.writeStream(int64(offset), unsafeAddr bytes[0], bytes.len)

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

proc flushBlockRange*(c: var Ctfs, offset: int, size: int) =
  ## Write a range of in-memory data to the streaming file — or, in deferred
  ## mode, note it for the next `publish`.
  ##
  ## A failed write is not reported here. Its blocks are noted, so the next
  ## publication writes them again, and `closeCtfs`, whose seal is the last
  ## one, reports what is still unwritten then.
  ##
  ## No publication writes a block that is not noted, the one in `closeCtfs`
  ## included. A block changed in memory and not passed here stays as it was in
  ## the file.
  if not c.streaming:
    return
  if offset + size > c.data.len:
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
  ## Allocate the next free block, extending the data buffer as needed.
  let blk = c.nextFreeBlock
  c.nextFreeBlock += 1
  let needed = int(c.nextFreeBlock) * int(c.blockSize)
  if needed > c.data.len:
    c.data.setLen(needed)
  # When streaming, write the new (zeroed) block to disk immediately
  # so the file size on disk grows to match the in-memory buffer.
  if c.streaming:
    c.flushBlock(blk)
  blk

proc zeroBlock*(c: var Ctfs, blockNum: uint64) =
  ## Zero out a block.
  let start = c.blockOffset(blockNum)
  for i in 0 ..< int(c.blockSize):
    c.data[start + i] = 0

proc readPtr*(c: Ctfs, blockNum: uint64, index: uint64): uint64 =
  ## Read a u64 pointer at a given entry index within a block.
  let off = c.blockOffset(blockNum) + int(index) * 8
  readU64LE(c.data, off)

proc writePtr*(c: var Ctfs, blockNum: uint64, index: uint64, val: uint64) =
  ## Write a u64 pointer at a given entry index within a block.
  let off = c.blockOffset(blockNum) + int(index) * 8
  writeU64LE(c.data, off, val)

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
      # The pointer is a change to the block of the level below, and this is
      # its last one: every later index lies in this level or above it. From
      # level 3 on that block is neither the root nor the block the descent
      # below starts from, so the flushes after the descent miss it. When it
      # was published since its previous change, nothing else would write it
      # again (`ctfs-container.md` §6, "Durability" rule 2: every mapping slot
      # or block that changed). Pinned by
      # `tests/test_chain_pointers_are_published.nim`.
      if c.streaming:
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
