when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions]

{.push raises: [].}

## Partial trace cache (.ctp) — local block-level caching for remote traces.
##
## Blocks are fetched on demand via a callback-based fetcher interface and
## kept where `ctfs-container.md` §11 ("Where a cached block lives") puts
## them, so that a `.ctp` one implementation writes is one another can read:
##
## - `blocks.dat` holds the fetched bytes, one `blockSize` slot per cached
##   block; slot `k` is bytes `[k * blockSize, (k+1) * blockSize)`.
## - `presence.idx` is an array of 16-byte `(remote_block: u64, slot: u64)`
##   entries, little endian, sorted by `remote_block`.
## - `permanent.idx` would be a sorted array of the remote block numbers
##   (`u64`) that eviction skips. It is not written: the name is 13
##   characters, one more than a CTFS member name can hold (§3), so no
##   container can store it. The permanent set lives in memory, and
##   `serializePermanentIdx` gives its bytes.
##
## A fetched block's bytes are written to its slot (a free one, or a new one
## at the end of `blocks.dat`) before its entry exists, so an entry never
## names a slot whose bytes are not written; eviction removes the entry
## before the slot becomes free for reuse.
##
## A cache made with `initPartialTraceCache` lives in memory only. One opened
## with `openPartialTraceCache` is bound to a `.ctp` file: it loads the file
## if it exists, and `flush`/`close` write `blocks.dat` and `presence.idx`
## back as a CTFS container (the permanent set is not persisted, see above).
## The file-backed mode is a snapshot: the cache is held in memory and the
## whole `.ctp` is rewritten at each `flush`/`close`. `maxCacheBytes` is
## advisory; nothing evicts unless the caller calls `evict`.
##
## The file is replaced whole, through a temporary file of its own (a fresh,
## exclusively created name in the `.ctp`'s directory) renamed over it, so
## the `.ctp` on disk is always one consistent image of the cache: a process
## crash leaves the previous image, never an index that names a slot the
## image does not hold. The temporary file is not synced before the rename,
## so this holds for the death of the process, not the loss of power
## (`ctfs-container.md` §6, "Durability").
##
## A `.ctp` has one writer at a time. Two caches bound to one path still
## each publish a whole image, never a mix of the two, but the last `flush`
## wins and the other cache's blocks are not in the file.

import results
import std/[algorithm, options, os, sets, strutils, tables, tempfiles]
import ./types
import ./container
import ./checked_io

const
  BlocksMember* = "blocks.dat"
  PresenceMember* = "presence.idx"
  PresenceEntrySize* = 16
    ## `(remote_block: u64, slot: u64)`, little endian.

type
  BlockFetcher* = proc(blockId: uint64): Result[seq[byte], string] {.closure, raises: [].}
    ## Callback to fetch a block from the remote source.
    ## Returns blockSize bytes (one block) or an error.

  PresenceEntry* = tuple[remoteBlock, slot: uint64]

  PartialTraceCache* = object
    blocksDat: seq[byte]              ## The `blocks.dat` image: the slots
    presence: Table[uint64, uint64]   ## remote block -> its slot
    freeSlots: seq[uint64]            ## Slots no entry names, for reuse
    permanent: HashSet[uint64]        ## Block numbers exempt from eviction
    fetcher: BlockFetcher             ## How to get missing blocks
    path: string                      ## The `.ctp` file; "" in memory only
    maxCacheBytes*: uint64            ## Max cache size before eviction
    blockSize*: int
    rootBlocks*: uint64
      ## Blocks `[0, rootBlocks)` are the container's root region, re-read at
      ## every revalidation (`ctfs-container.md` §6, "What Is Mutated In
      ## Place, And What A Cache May Keep"): fetched every time, never kept.

proc initPartialTraceCache*(fetcher: BlockFetcher,
    maxCacheBytes: uint64 = 256 * 1024 * 1024,
    blockSize: int = 4096): PartialTraceCache =
  ## Create a new, in-memory partial trace cache with the given fetcher
  ## callback. `openPartialTraceCache` makes one backed by a `.ctp` file.
  PartialTraceCache(
    presence: initTable[uint64, uint64](),
    permanent: initHashSet[uint64](),
    fetcher: fetcher,
    maxCacheBytes: maxCacheBytes,
    blockSize: blockSize
  )

proc hasBlock*(cache: PartialTraceCache, blockId: uint64): bool =
  ## Check whether a block is present in the local cache.
  blockId in cache.presence

proc slotOf*(cache: PartialTraceCache, blockId: uint64): Option[uint64] =
  ## The `blocks.dat` slot holding remote block `blockId`, if it is cached.
  try:
    if blockId in cache.presence:
      return some(cache.presence[blockId])
  except KeyError:
    discard
  none(uint64)

proc slotCount(cache: PartialTraceCache): uint64 =
  uint64(cache.blocksDat.len div cache.blockSize)

proc readLocalBlock(cache: PartialTraceCache, blockId: uint64): Result[seq[byte], string] =
  ## Read a block out of its `blocks.dat` slot.
  let slot = cache.slotOf(blockId)
  if slot.isNone:
    return err("block " & $blockId & " not in local store")
  let start = int(slot.get()) * cache.blockSize
  ok(cache.blocksDat[start ..< start + cache.blockSize])

proc storeBlock(cache: var PartialTraceCache, blockId: uint64,
                data: openArray[byte]) =
  ## Write a fetched block to a slot, and only then add its entry: an entry
  ## never names a slot whose bytes are not written (§11).
  var slot: uint64
  if cache.freeSlots.len > 0:
    slot = cache.freeSlots.pop()
  else:
    slot = cache.slotCount()
    cache.blocksDat.setLen(cache.blocksDat.len + cache.blockSize)
  let start = int(slot) * cache.blockSize
  copyMem(addr cache.blocksDat[start], unsafeAddr data[0], cache.blockSize)
  cache.presence[blockId] = slot

proc removeBlock(cache: var PartialTraceCache, blockId: uint64) =
  ## Drop a block's entry first, and only then free its slot for reuse
  ## (§11).
  let slot = cache.slotOf(blockId)
  if slot.isNone:
    return
  cache.presence.del(blockId)
  cache.freeSlots.add slot.get()

proc invalidate*(cache: var PartialTraceCache, blockIds: openArray[uint64]) =
  ## Drop blocks a revalidation found changed (a member's last partial data
  ## block and its mapping blocks, a keyed member's in-place blocks).
  for b in blockIds:
    if b in cache.presence and b notin cache.permanent:
      cache.removeBlock(b)

proc fetchBlock*(cache: var PartialTraceCache, blockId: uint64): Result[seq[byte], string] =
  ## Get a block. Checks local cache first, fetches remotely if missing. A
  ## root-region block is fetched every time and never kept.
  if blockId < cache.rootBlocks:
    let data = ?cache.fetcher(blockId)
    if data.len != cache.blockSize:
      return err("fetched block has wrong size: " & $data.len &
        ", expected: " & $cache.blockSize)
    return ok(data)
  if blockId in cache.presence:
    return cache.readLocalBlock(blockId)

  # Fetch from remote
  let data = ?cache.fetcher(blockId)
  if data.len != cache.blockSize:
    return err("fetched block has wrong size: " & $data.len &
      ", expected: " & $cache.blockSize)

  # Store locally
  cache.storeBlock(blockId, data)
  ok(data)

proc markPermanent*(cache: var PartialTraceCache, blockId: uint64) =
  ## Mark a block as permanent (won't be evicted).
  cache.permanent.incl(blockId)

proc evict*(cache: var PartialTraceCache, targetBytes: uint64): int =
  ## Evict evictable blocks until cache is under targetBytes.
  ## Returns number of blocks evicted.
  var evicted = 0
  var toEvict: seq[uint64]
  for blockId in cache.presence.keys:
    if blockId notin cache.permanent:
      toEvict.add(blockId)

  for blockId in toEvict:
    if uint64(cache.presence.len) * uint64(cache.blockSize) <= targetBytes:
      break
    cache.removeBlock(blockId)
    evicted += 1
  evicted

proc presenceCount*(cache: PartialTraceCache): int =
  ## Number of blocks currently in the cache.
  cache.presence.len

proc permanentCount*(cache: PartialTraceCache): int =
  ## Number of blocks marked as permanent.
  cache.permanent.len

# --- Index serialization --------------------------------------------------------

proc putU64LE(res: var seq[byte], at: int, v: uint64) =
  for j in 0 ..< 8:
    res[at + j] = byte((v shr (j * 8)) and 0xFF)

proc getU64LE(data: openArray[byte], at: int): uint64 =
  for j in 0 ..< 8:
    result = result or (uint64(data[at + j]) shl (j * 8))

proc serializeBlocksDat*(cache: PartialTraceCache): seq[byte] =
  ## The `blocks.dat` member: every slot, in slot order. A free slot keeps
  ## the bytes it last held; no entry names it.
  cache.blocksDat

proc serializePresenceIdx*(cache: PartialTraceCache): seq[byte] =
  ## Serialize presence.idx: `(remote_block: u64, slot: u64)` entries, little
  ## endian, sorted by remote block.
  var sorted = newSeq[PresenceEntry]()
  for remote, slot in cache.presence:
    sorted.add((remote, slot))
  sorted.sort()
  var res = newSeq[byte](sorted.len * PresenceEntrySize)
  for i, e in sorted:
    res.putU64LE(i * PresenceEntrySize, e.remoteBlock)
    res.putU64LE(i * PresenceEntrySize + 8, e.slot)
  res

proc serializePermanentIdx*(cache: PartialTraceCache): seq[byte] =
  ## Serialize permanent.idx: sorted array of u64 block numbers (little-endian).
  var sorted = newSeq[uint64]()
  for blockId in cache.permanent:
    sorted.add(blockId)
  sorted.sort()
  var res = newSeq[byte](sorted.len * 8)
  for i, blockId in sorted:
    res.putU64LE(i * 8, blockId)
  res

proc loadPresenceEntries*(data: openArray[byte]):
    Result[seq[PresenceEntry], string] =
  ## Deserialize presence.idx, refusing one that is not a whole number of
  ## entries or not strictly sorted by remote block.
  if data.len mod PresenceEntrySize != 0:
    return err("presence.idx is " & $data.len & " bytes, not a whole " &
      "number of " & $PresenceEntrySize & "-byte entries")
  var res = newSeq[PresenceEntry](data.len div PresenceEntrySize)
  for i in 0 ..< res.len:
    res[i] = (getU64LE(data, i * PresenceEntrySize),
              getU64LE(data, i * PresenceEntrySize + 8))
    if i > 0 and res[i].remoteBlock <= res[i - 1].remoteBlock:
      return err("presence.idx is not sorted by remote block: entry " & $i &
        " (" & $res[i].remoteBlock & ") follows " & $res[i - 1].remoteBlock)
  ok(res)

proc loadPresenceIdx*(data: openArray[byte]): HashSet[uint64] =
  ## The remote block numbers a presence.idx holds (its 16-byte entries'
  ## first words).
  var res = initHashSet[uint64]()
  var pos = 0
  while pos + PresenceEntrySize <= data.len:
    res.incl(getU64LE(data, pos))
    pos += PresenceEntrySize
  res

proc loadPermanentIdx*(data: openArray[byte]): HashSet[uint64] =
  ## Deserialize permanent.idx: a sorted u64 LE array of block numbers.
  var res = initHashSet[uint64]()
  var pos = 0
  while pos + 8 <= data.len:
    res.incl(getU64LE(data, pos))
    pos += 8
  res

# --- The .ctp file ---------------------------------------------------------------

proc toCtp*(cache: PartialTraceCache): Result[seq[byte], string] =
  ## The cache as a `.ctp` container image: `blocks.dat` is written before
  ## `presence.idx`, the index that names its slots.
  let containerBlockSize = uint32(cache.blockSize)
  let refusal = blockSizeRefusal(containerBlockSize)
  if refusal.len > 0:
    return err("cannot write a .ctp: " & refusal)
  var c = createCtfs(blockSize = containerBlockSize)
  var blocksDat = ?c.addFile(BlocksMember)
  var presence = ?c.addFile(PresenceMember)
  if cache.blocksDat.len > 0:
    ?c.writeToFile(blocksDat, cache.blocksDat)
  let presenceBytes = cache.serializePresenceIdx()
  if presenceBytes.len > 0:
    ?c.writeToFile(presence, presenceBytes)
  c.finishCtfs()

proc ctpMember(data: openArray[byte], name: string,
               geo: tuple[blockSize, maxEntries: uint32]):
    Result[seq[byte], string] =
  if not hasInternalFile(data, name, geo.maxEntries):
    return err("not a .ctp: it has no member " & name)
  readInternalFile(data, name, geo.blockSize, geo.maxEntries)

proc loadCtp(cache: var PartialTraceCache,
             data: openArray[byte]): Result[void, string] =
  ## Load a `.ctp` image, refusing one whose index names a slot `blocks.dat`
  ## does not hold, or names one slot twice.
  ?checkReadableContainer(data)
  let geo = declaredGeometry(data)
  if int(geo.blockSize) != cache.blockSize:
    return err("the .ctp caches " & $geo.blockSize & "-byte blocks, not " &
      $cache.blockSize)
  let blocksDat = ?ctpMember(data, BlocksMember, geo)
  if blocksDat.len mod cache.blockSize != 0:
    return err("blocks.dat is " & $blocksDat.len & " bytes, not a whole " &
      "number of " & $cache.blockSize & "-byte slots")
  let entries = ?loadPresenceEntries(?ctpMember(data, PresenceMember, geo))
  let slots = uint64(blocksDat.len div cache.blockSize)
  var used = newSeq[bool](int(slots))
  var presence = initTable[uint64, uint64]()
  for e in entries:
    if e.slot >= slots:
      return err("presence.idx names slot " & $e.slot & " for remote block " &
        $e.remoteBlock & ", but blocks.dat holds " & $slots & " slots")
    if used[int(e.slot)]:
      return err("presence.idx names slot " & $e.slot & " twice")
    used[int(e.slot)] = true
    presence[e.remoteBlock] = e.slot
  var freeSlots: seq[uint64]
  for s in countdown(int(slots) - 1, 0):
    if not used[s]:
      freeSlots.add uint64(s)
  cache.blocksDat = blocksDat
  cache.presence = presence
  cache.freeSlots = freeSlots
  ok()

proc openPartialTraceCache*(path: string, fetcher: BlockFetcher,
    maxCacheBytes: uint64 = 256 * 1024 * 1024,
    blockSize: int = 4096): Result[PartialTraceCache, string] =
  ## A cache bound to the `.ctp` file `path`: the blocks it already holds are
  ## loaded, and `flush`/`close` write the cache back to it. A file that does
  ## not exist yet starts the cache empty.
  ##
  ## The `.ctp` records neither the remote's `recording_id` nor a validator
  ## (an ETag or content hash), so nothing ties the blocks it loads to the
  ## remote they came from (`ctfs-container.md` §11). Until it does, a cache
  ## opened here must not back a reader whose remote can differ or change
  ## between runs: it would serve the old blocks as current.
  let refusal = blockSizeRefusal(uint32(blockSize))
  if refusal.len > 0:
    return err("cannot open a .ctp: " & refusal)
  var cache = initPartialTraceCache(fetcher, maxCacheBytes, blockSize)
  cache.path = path
  if fileExists(path):
    let data = readCtfsFromFile(path)
    if data.isErr:
      return err(data.error)
    let loaded = cache.loadCtp(data.get())
    if loaded.isErr:
      return err(path & ": " & loaded.error)
  ok(cache)

proc flush*(cache: PartialTraceCache): Result[void, string] =
  ## Write the cache to its `.ctp` file, replacing the file whole: the image
  ## goes to a temporary file that is then renamed over `path`. The temporary
  ## file is created exclusively under a fresh name in `path`'s directory, so
  ## no other writer's temporary file is ever truncated or renamed by this
  ## one. Nothing to do for an in-memory cache.
  if cache.path.len == 0:
    return ok()
  let image = ?cache.toCtp()
  let (dir, name, ext) = splitFile(cache.path)
  var f: File
  var tmp: string
  try:
    (f, tmp) = createTempFile(name & ext & ".", ".tmp",
                              if dir.len > 0: dir else: ".")
  except CatchableError:
    return err("cannot write " & cache.path & ": " & getCurrentExceptionMsg())
  let wrote =
    if image.len > 0: f.writeAllChecked(unsafeAddr image[0], image.len)
    else: Result[void, string].ok()
  let closed = f.closeChecked()
  if wrote.isErr or closed.isErr:
    try: removeFile(tmp) except OSError: discard
    return err("cannot write " & cache.path & ": " & tmp & ": " &
      (if wrote.isErr: wrote.error else: closed.error))
  try:
    moveFile(tmp, cache.path)
  except CatchableError:
    let msg = getCurrentExceptionMsg()
    try: removeFile(tmp) except OSError: discard
    return err("cannot replace " & cache.path & ": " & msg)
  except Exception:
    try: removeFile(tmp) except OSError: discard
    return err("cannot replace " & cache.path)
  ok()

proc close*(cache: var PartialTraceCache): Result[void, string] =
  ## Write the cache to its `.ctp` file (`flush`).
  cache.flush()

# --- Name-based classification -----------------------------------------------
#
# The reader tells the cache, by the name of the member a block belongs to,
# whether to keep the block for good. Kept are the members every read needs
# and that are small next to the trace, the ones worth fetching up front when
# a remote trace is opened: `meta.dat`, the interning tables, the indices,
# and the portable payload's binaries and debug symbols. The data streams are
# what a reader pages through, so their blocks are the ones eviction
# reclaims. A `.dat` suffix decides nothing on its own: an interning table's
# data file and a data stream (`steps.dat`, `values.dat`, `calls.dat`,
# `events.dat`) are both `.dat` members.

const
  OtherInterningTableMembers = [
    "markers.dat", "markers.off", "srcviews.dat", "srcviews.off"]
    ## The interning tables outside the four-table unit of
    ## `InterningTableMembers` (`paths`, `funcs`, `types`, `varnames`): the
    ## correlation-marker labels and the alternate source views. Each is a
    ## Variable-Size Record Table, a `.dat` and an `.off` member
    ## (`internal-files.md`, "Member Catalogue" and "Interning Tables").
  DebugBinaryMember = "debug.dat"
    ## The bundled debug binary: the recorded program's ELF with its
    ## `.debug_*` sections.
  BundledBinaryDir = "b/"
  BundledDebugDir = "d/"
    ## The portable payload's bundled files, one member per file: binaries
    ## under `b/`, debug symbols under `d/`. A file is stored raw
    ## (`b/NNNN`, `b/NNNN.bin`) or as a compressed pair (`b/NNNN.bzd` +
    ## `b/NNNN.bzi`).
  BundleFamilyMember = "bundle.rec"
    ## The bundled-file family's record member, which carries the same
    ## binaries and debug files in place of the per-file members above.

proc isPermanentFileName*(name: string): bool =
  ## Files that should be permanently cached (not evicted): the offset
  ## (`*.off`) and companion (`*.idx`) indices, `meta.dat`, both members of
  ## every interning table, the bundled debug binary, the portable payload's
  ## bundled binaries and debug symbols, and the namespace files (`*.tc`,
  ## `*.ns`). Every other member -- the data streams among them -- is
  ## evictable.
  name.endsWith(".off") or               # offset indices
  name.endsWith(".idx") or               # companion indices
  name == "meta.dat" or                  # metadata
  name in InterningTableMembers or       # interning tables
  name in OtherInterningTableMembers or  # interning tables
  name == DebugBinaryMember or           # debug symbols
  name.startsWith(BundledBinaryDir) or   # bundled binaries
  name.startsWith(BundledDebugDir) or    # bundled debug symbols
  name == BundleFamilyMember or          # bundled binaries, debug symbols
  name.endsWith(".tc") or                # namespace files
  name.endsWith(".ns")                   # namespace files

proc isEvictableFileName*(name: string): bool =
  ## Files that can be evicted from the cache when space is needed.
  not isPermanentFileName(name)
