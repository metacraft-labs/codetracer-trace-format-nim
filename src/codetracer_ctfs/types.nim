when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions]

{.push raises: [].}

## CTFS type definitions, constants, and low-level helpers.

import std/tables
import stew/endians2
import ./live_page
export endians2

when not defined(gcDestructors):
  # `setLenUninit` is a destructor-GC (arc/orc) seq routine; it is undeclared
  # under refc AND under `--mm:none` — the mode the injected recorder shim
  # (`libct_interpose[_lean].dylib`) builds with.  Provide an equivalent
  # fallback so the CTFS reader modules compile for every consumer regardless of
  # mm.  Every call site immediately overwrites the bytes it grew (via copyMem
  # or a read loop), so `setLen`'s zero-init is discarded — same observable
  # result, just without the uninitialized-grow optimization under a GC that
  # does not support it.
  template setLenUninit*[T](s: var seq[T]; newLen: int) = s.setLen(newLen)

const
  CtfsMagic*: array[5, byte] = [0xC0'u8, 0xDE, 0x72, 0xAC, 0xE2]
  CtfsVersion*: uint8 = 5
    ## `ctfs-container.md` §1: writers write 5 and readers refuse every other
    ## version, naming it (§2, "Older versions are refused").
  CtfsVersionV6*: uint8 = 6
    ## The 24-byte header that carries `Profile` and whole-file `Compression`
    ## (`ctfs-container.md` §1, §1a, §1b). Version 6 is version 5's body plus
    ## those eight bytes, so everything §2 says about `MapBlock`'s three forms
    ## holds in a version-6 full-profile container unchanged.
    ##
    ## **Which doors read it.** `readInternalFile` and `hasInternalFile` read
    ## version 6 in both profiles, and so do the stream readers built on them
    ## and `NewTraceReader`; their gate is `ctfsReadableVersionError`. The
    ## doors that implement version 5 only — the legacy `events.log` reader,
    ## the MCR native-bundle detector, the space analyzer — keep
    ## `ctfsVersionError`, which refuses everything else by name. A reader that
    ## accepted the version without implementing the body would resolve every
    ## `FileEntry` out of the reserved bytes, since a version-6 container's
    ## array starts at `24 + R` rather than `16 + R` — the same shape of defect
    ## as reading a pre-correction container because its version stamp was
    ## trusted (`meta_dat.nim`'s `LastShiftedGlobalIndexVersion`).
  V6HeaderSize* = 24
    ## Size of the version-6 container header, in bytes: the 16 bytes every
    ## earlier version has, plus `profile`, `compression` and six reserved
    ## bytes. The six exist so that, in an unsharded container, the
    ## `FileEntry` array still starts 8-byte aligned (`ctfs-container.md` §1).
  V6ProfileOffset* = 16
  V6CompressionOffset* = 17
  V6ReservedOffset* = 18
  V6ReservedLen* = 6
  CtfsDirect*: uint64 = 1'u64 shl 63
    ## `ctfs-container.md` §2, "`MapBlock` has three forms": a `MapBlock` with
    ## this bit set names the member's only data block (`MapBlock and not
    ## CtfsDirect`); the member owns no mapping block. `0` is an empty member,
    ## any other value a level-1 mapping block.
  DefaultMaxShards*: uint8 = 0
    ## `ctfs-container.md`: a container that is not sharded writes `0`, and `1`
    ## is not a synonym for it. This wrote `1` while the Rust writer wrote `0`
    ## for containers that were otherwise the same, which is how a field with
    ## two spellings of one state presents: neither writer was wrong against the
    ## text as it stood, so the text was pinned and both now write `0`.
  DefaultBlockSize*: uint32 = 4096

  DefaultMaxRootEntries*: uint32 = 31
  HeaderSize* = 8
  ExtHeaderSize* = 8
  FileEntrySize* = 24  # 8 (size) + 8 (mapBlock) + 8 (name)
  MaxChainLevels* = 5  ## Maximum depth of multi-level mapping


proc blockSizeRefusal*(blockSize: uint32): string =
  ## Empty for a block size a full container may declare — 1024, 2048 or 4096
  ## (`ctfs-container.md` §1) — and otherwise the refusal, naming the value.
  if blockSize in [1024'u32, 2048'u32, 4096'u32]: ""
  else: "block size " & $blockSize & " is not one a CTFS container may " &
    "declare (1024, 2048 or 4096)"

type
  CtfsCompressionMethod* = enum
    cmNone = 0        ## No compression
    cmZstd = 1        ## Zstd compression
    cmLz4 = 2         ## LZ4 compression (reserved, not yet implemented)

  CtfsEncryptionMethod* = enum
    emNone = 0        ## No encryption
    emAes256Gcm = 1   ## AES-256-GCM encryption (reserved, not yet implemented)

  CtfsProfile* = enum
    ## `ctfs-container.md` §1a. Byte 16 of a version-6 header. CLOSED SET:
    ## these are the only two defined values and anything else is a refusal,
    ## so the parser is `parseCtfsProfile`, which returns a `Result`, and not
    ## a cast from the byte.
    cpFull = 0        ## Block 0, FileEntry array, block map
    cpCompact = 1     ## Directory + concatenated raw members, no block map

  CtfsWholeFileCompression* = enum
    ## `ctfs-container.md` §1b. Byte 17 of a version-6 header: the scheme
    ## applied to the container image from offset 24 to the end of the stored
    ## object.
    ##
    ## **This is a different field from `CtfsCompressionMethod`**, which is
    ## per-member and lives inside the region a whole-file scheme covers. The
    ## set is two members because a member of it is a promise that every
    ## reader of the format implements the scheme, and zstd is the only one
    ## both this package and the Rust db-backend already decode (`ruzstd` on
    ## `wasm32-unknown-unknown`). It deliberately does NOT carry the
    ## `reserved, not yet implemented` member that `CtfsCompressionMethod`
    ## carries for LZ4 — an enumerated scheme with no implementation is a
    ## capability a consumer can read and cannot rely on.
    wfcNone = 0       ## Stored as-is. What a BlockTracer archive declares
    wfcZstd = 1       ## One zstd frame over the body

  ## Inline chunk header for chunked compressed streams.
  ## Written before each compressed chunk in the stream:
  ##   [ChunkHeader: 16 bytes][compressed data: compressedSize bytes]
  ChunkIndexEntry* = object
    compressedSize*: uint32    ## Size of the compressed data following this header
    eventCount*: uint32        ## Number of events in this chunk
    firstGeid*: uint64         ## GEID of the first event in this chunk

const
  ChunkIndexEntrySize* = 16  ## 4 (compressed_size) + 4 (count) + 8 (first_geid)
  DefaultChunkSize* = 4096   ## Default number of events per chunk

type
  WriteTap* = proc (offset: int64, bytes: openArray[byte]) {.closure, gcsafe,
                                                           raises: [].}
    ## Called with every write a streaming container hands the operating
    ## system, before it is made (`Ctfs.writeTap`).

  SealItemKind* = enum
    ## The structural item kinds of `CTFS-Binary-Format.md` §2.15.4.
    sikEntry    ## a root entry
    sikRecord   ## a keyed record, new or a word of one
    sikIndex    ## an index node, new or an in-place index word
    sikStream   ## a keyed stream's growth
    sikSemantic ## an annotator's semantic item (§2.15.2, item 2), opaque here

  SealWord* = tuple[at: int, v: uint64]
    ## An in-place word: its byte offset in the record or node, its value.

  SealItem* = object
    ## One publication of a seal, in the order the writer writes it.
    kind*: SealItemKind
    entry*: int           ## sikEntry: the root slot
    name*: string         ## sikEntry: the member; otherwise the keyed member
    size*: uint64         ## sikEntry, sikStream: the new `Size`
    mapBlock*: uint64     ## sikEntry, sikStream: the new `MapBlock`
    fromSize*: uint64     ## sikEntry, sikStream: the `Size` the file held
    replace*: bool        ## sikEntry: truncated or rewritten below `fromSize`
    masked*: int          ## sikEntry: in-place words zeroed in `[from, size)`
    bytes*: seq[byte]     ## sikEntry: the bytes `[from, size)`, masked;
                          ## sikRecord/sikIndex with `isNew`: the whole record
                          ## or node, masked
    record*: uint64       ## sikRecord: the record number;
                          ## sikIndex: the node's byte offset in the member
    isNew*: bool          ## sikRecord, sikIndex
    words*: seq[SealWord] ## sikRecord, sikIndex: the in-place words written
    semantic*: string     ## sikSemantic: the item as its annotator renders it

  SealObserver* = ref object
    ## `CTFS-Binary-Format.md` §2.15.2's library observer: `beforeSeal` before
    ## a seal's first publication write, with every item in write order;
    ## `afterSeal` after the writer's `seal_epoch` increments (`epoch` is the
    ## writer slot's `seal_epoch`, or the seal's ordinal when there is no
    ## page).
    beforeSeal*: proc (ordinal: uint64, items: seq[SealItem]) {.closure,
                                                                gcsafe, raises: [].}
    afterSeal*: proc (ordinal: uint64, epoch: uint64) {.closure, gcsafe,
                                                         raises: [].}
    annotate*: proc (item: SealItem): seq[string] {.closure, gcsafe, raises: [].}
      ## The recorder's annotator (§2.15.2, item 2): called once per
      ## structural item; the semantic items it returns are placed directly
      ## after that item.

  CtfsInternalFile* = object
    entryIndex*: int        ## Index in the file entry array
    writePos*: uint64       ## Current write position within the file
    dataBlockCount*: uint64 ## Number of full data blocks written

  BlockCache* = ref object
    ## The blocks of a streaming container that lie past its root region and
    ## are held in memory (`ctfs-container.md` §6: the file is the
    ## container). A streaming writer keeps only what it may still touch: a
    ## block written since the last publication (`Ctfs.dirtyMark`), a block
    ## whose last change has not reached the file yet, and up to `capacity`
    ## others, the most recently used. Any other block is dropped once the
    ## file holds it, and read back from the file when it is touched again —
    ## so the writer's memory does not grow with the container.
    ##
    ## A `ref`, so that a reader of a `Ctfs` it may not modify (`readPtr`,
    ## `lookupDataBlock`) can still bring a block back into memory.
    capacity*: int
      ## Blocks kept resident beyond those that must be: the clean ones.
    index*: Table[uint64, int]
      ## Block number to slot.
    slots*: seq[seq[byte]]
      ## A slot's bytes: one block, or empty when its memory was released.
    owner*: seq[uint64]
      ## The block a slot holds; 0 (block 0 is root region) when it is free.
    lastUse*: seq[uint64]
    pendLo*, pendHi*: seq[int]
      ## The bytes of the slot's block changed since they were last handed to
      ## the operating system or marked dirty (`markDirty`): `[pendLo,
      ## pendHi)` within the block, empty when `pendHi == 0`. Such a block is
      ## the only copy of those bytes, so it is never dropped.
    free*: seq[int]
    tick*: uint64
    evictAt*: int
      ## The resident count at which the next eviction pass runs: passes are
      ## spaced so that a cache full of blocks it may not drop is not scanned
      ## at every new block.
    spillAt*: int
      ## The dirty-block count at which the blocks written since the last
      ## publication are handed to the file without waiting for it
      ## (`spillDirtyBlocks`), so a writer that publishes rarely still holds a
      ## bounded number of them.
    readFailure*: string
      ## The first block the writer could not read back from its file.
    loads*: int
      ## Blocks read back from the file: a test's measure that dropped blocks
      ## come back.

  Ctfs* = object
    data*: seq[byte]
      ## The in-memory container image. Built in memory: the whole image.
      ## Streaming (`cache` set): the root region alone; every block after it
      ## is in `cache` or in the file only, and is reached through the image
      ## accessors (`imageRead`, `imageWrite`, ...), never through `data`.
    cache*: BlockCache
      ## Streaming only: the blocks past the root region the writer holds.
    blockSize*: uint32
    maxRootEntries*: uint32
    nextFreeBlock*: uint64  ## Next block to allocate
    encryption*: CtfsEncryptionMethod    ## Header encryption tag (byte 6)
    maxShards*: uint8                    ## Max shards (byte 7)
    # Streaming support
    streaming*: bool        ## True if streaming writes to disk
    streamPath*: string     ## File path when streaming (empty if not)
    streamFile*: File       ## Open file handle when streaming
    deferWrites*: bool
      ## Streaming writes are recorded as dirty blocks and handed to the
      ## operating system by `publish` — at every sealed chunk, at
      ## `meta.dat`, at close — instead of written through on every append.
      ## `ctfs-container.md` §6, "Durability", allows buffering between seals
      ## and requires everything up to the last seal to be written.
    dirtyBlocks*: seq[uint64]
      ## Blocks written since the last `publish` (deferred mode).
    dirtyMark*: seq[bool]
      ## Indexed by block number: already in `dirtyBlocks`.
    rootPublicationOrder*: seq[uint64]
      ## Optional encoded member names whose changed root entries publish
      ## first, in this order, before all other changed entries. Set through
      ## `setRootPublicationOrder`: publication order is independent of member
      ## creation order and persists through every sync/publication call.
    rootGrowthLimit*: uint32
      ## The largest `maxRootEntries` `growRootDirectory` may reach; 0 (the
      ## default) is no limit beyond the u32 field.  A FAULT-INJECTION seam for
      ## tests of what a writer does with a member it could not store (the
      ## recorder's member-loss accounting): production code never sets it.
    page*: LivePage
      ## The live coordination page this writer hosts while it writes a
      ## streaming container (`ctfs-container.md` §6): created with the
      ## container, before its root region is first published, and closed by
      ## `closeCtfs`. Every publication goes to it first and to the file
      ## after. `nil` for a container built in memory, which has no file
      ## identity for a reader to find a page by.
    fileRoot*: seq[byte]
      ## The root region as the file last received it. A publication writes
      ## the entries that differ from it, each in one write, and never the
      ## header again (`ctfs-container.md` §6, "Root publication").
    writeTap*: WriteTap
      ## A test seam: called with every write the container hands the
      ## operating system, in order, before it is made.
    ioFailure*: string
      ## The first write that failed since the container was created. The
      ## blocks it carried stay dirty, so the next publication retries them;
      ## `closeCtfs` reports it when the final seal does not clear it.
    keyedMembers*: seq[string]
      ## The members that keyed families own (`ctfs-container.md` §7a). Root
      ## growth refuses a container that holds one, naming it.
    sealObserver*: SealObserver
      ## The per-seal log observer (`CTFS-Binary-Format.md` §2.15.2), a test
      ## API: `nil` unless a test or an armed recorder registered one.
    inClose*: bool
      ## Set while `closeCtfs` runs its final seal.
    failedObservedSeal*: bool
      ## An ordered root publication failed after its observer's intent was
      ## emitted. The writer is terminal: retrying would emit a second intent
      ## for the same ordinal, so later publishes/close never republish it.
    sealOrdinal*: uint64
      ## This writer's seals on this container (`ctfs-container.md` §6, "What
      ## counts as a seal"), the ordinal the observer reports.

proc entriesPerBlock*(c: Ctfs): uint64 =
  uint64(c.blockSize) div 8

proc usableEntries*(c: Ctfs): uint64 =
  ## Usable entries per mapping block (last entry reserved for chain pointer).
  c.entriesPerBlock() - 1

proc containerHeaderSize*(data: openArray[byte]): int =
  ## The byte length of a full-profile container's header, which is where its
  ## entry array starts (`ctfs-container.md` §1, "Block 0 Layout"): 24 when
  ## byte 5 declares version 6 (§1a), 16 for versions 2 through 5.  An image
  ## too short to carry byte 5 reads as the 16-byte layout; every reader
  ## refuses such an image before it resolves an entry.
  if data.len > 5 and data[5] == CtfsVersionV6: V6HeaderSize
  else: HeaderSize + ExtHeaderSize

proc fileEntryOffset*(c: Ctfs, index: int): int =
  ## Byte offset of a file entry from the start of the container.  The entry
  ## array starts right after the header (`containerHeaderSize`; there is no
  ## free list root area between them, `ctfs-container.md` §1) and, when it is
  ## larger than block 0, continues into the blocks after it
  ## (`rootBlockCount`), so this is a plain byte offset and may lie past the
  ## end of block 0.
  containerHeaderSize(c.data) + index * FileEntrySize

proc rootBlockCount*(blockSize: uint32, maxRootEntries: uint32,
                     maxShards: uint8,
                     headerSize: int = HeaderSize + ExtHeaderSize): uint64 =
  ## `ctfs-container.md` §1: the number of contiguous blocks, starting at
  ## block 0, that hold the header and the file-entry array.
  ##
  ##     root_blocks = ceil((header_size + max_root_entries * 24) / block_size)
  ##
  ## `headerSize` is 16 through version 5 and 24 at version 6
  ## (`containerHeaderSize`); the default is the version-5 header that
  ## `createCtfs` writes.
  ##
  ## Data block allocation begins at block `root_blocks`.  It is 1 whenever
  ## the entries fit block 0 (every container written before the overflow was
  ## implemented) and for `max_root_entries = 0` (auto-fill of block 0).
  ## 0 for a zero block size, which no reader accepts.
  ##
  ## `maxShards` does not enter the count.  Until 2026-10-08 §1 reserved a
  ## free-list root area of `7 * max_shards * 6` bytes between the header and
  ## the entries; "The free list root area is removed (2026-10-08)" makes it
  ## 0 for every shard count (no writer ever wrote it, and nothing keeps state
  ## there), so the entries start right after the header, at `fileEntryOffset`.
  ## The parameter stays so every caller states the container it sizes.
  if blockSize == 0'u32:
    return 0
  let rootBytes = uint64(headerSize) +
    uint64(maxRootEntries) * uint64(FileEntrySize)
  max(1'u64, (rootBytes + uint64(blockSize) - 1) div uint64(blockSize))

proc rootBlockCount*(c: Ctfs): uint64 =
  rootBlockCount(c.blockSize, c.maxRootEntries, c.maxShards,
                 containerHeaderSize(c.data))

proc readU64LE*(data: openArray[byte], offset: int): uint64 =
  fromBytesLE(uint64, data.toOpenArray(offset, offset + 7))

proc writeU64LE*(data: var openArray[byte], offset: int, val: uint64) =
  let le = toBytesLE(val)
  for i in 0 ..< 8:
    data[offset + i] = le[i]

proc readU32LE*(data: openArray[byte], offset: int): uint32 =
  fromBytesLE(uint32, data.toOpenArray(offset, offset + 3))

proc writeU32LE*(data: var openArray[byte], offset: int, val: uint32) =
  let le = toBytesLE(val)
  for i in 0 ..< 4:
    data[offset + i] = le[i]

proc rootEntryCount*(blockSize, declared: uint32, headerSize: int): uint32 =
  ## The number of root-directory slots a reader scans in a full-profile
  ## container whose header is `headerSize` bytes (16 through version 5, 24
  ## at version 6): `declared`, or for a declared `0` the auto-filled
  ## remainder of block 0, `(BlockSize - headerSize) div 24` -- 170 at
  ## version 5 and 169 at version 6 for a 4096-byte block
  ## (`ctfs-container.md` §1, "Auto-fill", and §1a). A reader that read the
  ## `0` as "no entries" would read an empty container and report success.
  if declared != 0'u32:
    return declared
  if blockSize <= uint32(headerSize):
    return 0
  (blockSize - uint32(headerSize)) div uint32(FileEntrySize)

proc headerRootEntryCount*(data: openArray[byte]): uint32 =
  ## `rootEntryCount` for the header of the container image `data`: its
  ## `BlockSize` and `MaxRootEntries`, and its version's header size. 0 for
  ## an image too short to carry them.
  if data.len < HeaderSize + ExtHeaderSize:
    return 0
  let headerSize = containerHeaderSize(data)
  rootEntryCount(readU32LE(data, 8), readU32LE(data, 12), headerSize)

proc blockOffset*(c: Ctfs, blockNum: uint64): int =
  ## Byte offset of a given block number.
  int(blockNum) * int(c.blockSize)

proc isDirectMapBlock*(mapBlock: uint64): bool {.inline.} =
  ## True when a file entry's `MapBlock` names the member's only data block
  ## (`ctfs-container.md` §2) rather than a mapping block.
  (mapBlock and CtfsDirect) != 0

proc directDataBlock*(mapBlock: uint64): uint64 {.inline.} =
  ## The data block a tagged `MapBlock` names.
  mapBlock and not CtfsDirect

proc ctfsReadableVersionError*(data: openArray[byte]): string =
  ## Empty when `data` carries a CTFS version a member can be read out of —
  ## 5, or 6 in either profile (`ctfs-container.md` §1a); otherwise the
  ## refusal, naming the version found and the ones read. The readers that
  ## implement version 6 gate on this; `ctfsVersionError` is the gate of those
  ## that read version 5 only.
  if data.len < 6:
    return "CTFS container too short for a header (" & $data.len & " bytes)"
  if data[5] != CtfsVersion and data[5] != CtfsVersionV6:
    return "CTFS container version " & $data[5] & " is not supported: this " &
      "reader reads version " & $CtfsVersion & " and version " & $CtfsVersionV6 &
      " (older containers are re-recorded; ctfs-container.md §2, \"Older " &
      "versions are refused\")"
  ""

# TODO(ctfs-legacy-corpus): retire this note once the legacy published corpus is
# re-produced.
#
# The refusal below is correct and stays. Worth recording beside it: for one
# already-published corpus the version stamp is measurably misleading. Those
# containers carry `meta.dat` 3 written with the CORRECTED packing under an
# uncorrected stamp — measured two ways. Flipping only the version byte makes
# every decoded position match the positions published alongside the containers,
# with zero disagreements; and all 21 distinct (path, line) pairs land on the
# one-line body of the function they name, never the signature above it.
#
# A per-read vouch for that case is UNBUILDABLE, noted so it is not re-proposed.
# A caller-supplied "trust this stamp" flag is only half of what one needs,
# because version 6 moved the LAYOUT and not just the gate: the header went 8 to
# 12 bytes and the path list after `recorder_id` was removed. A version-3 header
# therefore cannot be parsed under this layout at all. Forcing such a container
# to container 5 / schema 6 and re-reading fails at every entry point with
# "flags_ext carries bits this reader does not implement: 0x65303224", which
# decodes as the recording-id string read as a flags word (varint length
# 0x24 = 36, then ASCII "20e"). The parse never reaches the body, so no gate at
# the version check rescues it.
#
# The way out is re-recording rather than a reader change, and it is already
# proven for the larger half of that corpus (`aztec-avm-runtime` `c87b9cc`).
# The consumer side carries the matching rule in
# `blocktracer/client/hydrate/engine-pin.txt`: the engine pin and the published
# data move together, and the pin is never bumped on its own.
proc ctfsVersionError*(data: openArray[byte]): string =
  ## Empty when `data` carries the CTFS version this library reads (5);
  ## otherwise the refusal, naming the version found and the one read
  ## (`ctfs-container.md` §2, "Older versions are refused").
  if data.len < 6:
    return "CTFS container too short for a header (" & $data.len & " bytes)"
  if data[5] != CtfsVersion:
    return "CTFS container version " & $data[5] & " is not supported: this " &
      "reader reads version " & $CtfsVersion & " only (older containers are " &
      "re-recorded; ctfs-container.md §2, \"Older versions are refused\")"
  ""

proc rootDirectoryLayout*(data: openArray[byte]): tuple[entryStart: int, entryCount: uint32, error: string] =
  ## The root directory a full-profile container image declares, validated
  ## from its header before any entry is traversed: the entries start right
  ## after the header (`containerHeaderSize`; there is no free list root area,
  ## `ctfs-container.md` §1, "The free list root area is removed
  ## (2026-10-08)"), and there are `rootEntryCount` of them (a declared `0` is
  ## the auto-filled rest of block 0). `error` is non-empty for an image whose
  ## magic or version is not one a member can be read out of, a compact
  ## container (which has no entry array), or one too short to hold the
  ## declared entry array.
  if data.len < HeaderSize + ExtHeaderSize:
    return (0, 0'u32, "CTFS container too short for root layout")
  for i in 0 ..< CtfsMagic.len:
    if data[i] != CtfsMagic[i]: return (0, 0'u32, "invalid CTFS magic")
  let versionErr = ctfsReadableVersionError(data)
  if versionErr.len > 0: return (0, 0'u32, versionErr)
  if data[5] == CtfsVersionV6 and
      (data.len <= V6ProfileOffset or data[V6ProfileOffset] != uint8(ord(cpFull))):
    return (0, 0'u32, "CTFS container has no full-profile root directory")
  let headerSize = containerHeaderSize(data)
  if data.len < headerSize:
    return (0, 0'u32, "CTFS container too short for root layout")
  let blockSize = readU32LE(data, 8)
  let declared = readU32LE(data, 12)
  if blockSize == 0 or (declared == 0 and uint64(blockSize) <= uint64(headerSize)):
    return (0, 0'u32, "unusable CTFS auto-fill root layout")
  let count = rootEntryCount(blockSize, declared, headerSize)
  if uint64(headerSize) + uint64(count) * uint64(FileEntrySize) > uint64(data.len):
    return (0, 0'u32, "truncated CTFS root directory")
  (headerSize, count, "")

proc rootDirectoryFits*(data: openArray[byte]): bool =
  ## Whether the root directory the header of the container image `data`
  ## declares lies inside the image: `rootBlockCount` blocks of its
  ## `BlockSize`. `ctfs-container.md` §1 bounds the entry count by nothing
  ## else -- a root larger than block 0 continues into the blocks after it,
  ## and a writer may declare one up front (a checkpointed MCR recording
  ## declares 10,922 entries: 64 blocks of 4096 bytes) or grow it
  ## (`growRootDirectory`). A count no image of this size can hold is the
  ## nonsensical header; a fixed ceiling such as 4096 refused real recordings.
  if data.len < HeaderSize + ExtHeaderSize:
    return false
  let blockSize = readU32LE(data, 8)
  if blockSize == 0'u32:
    return false
  let blocks = rootBlockCount(blockSize, headerRootEntryCount(data), 0'u8,
                              containerHeaderSize(data))
  blocks * uint64(blockSize) <= uint64(data.len)

