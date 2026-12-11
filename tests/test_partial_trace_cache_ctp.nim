when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions]

## A file-backed partial trace cache writes a `.ctp` that another reader can
## use (`ctfs-container.md` §11, "Where a cached block lives"): the fetched
## blocks are the member `blocks.dat`, one `BlockSize` slot each, and
## `presence.idx` is an array of 16-byte `(remote_block, slot)` entries sorted
## by remote block. The `.ctp` is read back here with the container reader,
## not with the cache, so the layout is what is checked.

import results
import std/[options, os, strutils]
import codetracer_ctfs/[container, partial_trace_cache]

const blockSize = 4096

proc remoteBlock(b: uint64): seq[byte] =
  ## Block `b` of the fake remote: distinct bytes for every block.
  result = newSeq[byte](blockSize)
  for i in 0 ..< blockSize:
    result[i] = byte((b * 131 + uint64(i) * 7) and 0xFF)

proc readU64LE(data: openArray[byte], offset: int): uint64 =
  for j in 0 ..< 8:
    result = result or (uint64(data[offset + j]) shl (j * 8))

proc scratchPath(name: string): string =
  let dir = getTempDir() / ("ctp-test-" & $getCurrentProcessId())
  createDir(dir)
  result = dir / name
  if fileExists(result):
    removeFile(result)

proc member(data: openArray[byte], name: string): seq[byte] =
  let geo = declaredGeometry(data)
  doAssert hasInternalFile(data, name, geo.maxEntries),
    "the .ctp has no member " & name
  let r = readInternalFile(data, name, geo.blockSize, geo.maxEntries)
  doAssert r.isOk, "reading " & name & ": " & r.error
  r.get()

proc slotBytes(blocksDat: openArray[byte], slot: uint64): seq[byte] =
  let start = int(slot) * blockSize
  doAssert start + blockSize <= blocksDat.len,
    "slot " & $slot & " lies past the end of blocks.dat (" &
    $blocksDat.len & " bytes)"
  blocksDat[start ..< start + blockSize]

proc test_fetched_blocks_live_in_blocks_dat_slots() =
  let path = scratchPath("fetched.ctp")
  var fetches = 0
  let fetcher: BlockFetcher = proc(b: uint64): Result[seq[byte], string] =
    inc fetches
    ok(remoteBlock(b))

  var cache = openPartialTraceCache(path, fetcher, blockSize = blockSize).get()
  doAssert cache.fetchBlock(900).get() == remoteBlock(900)
  doAssert cache.fetchBlock(12).get() == remoteBlock(12)
  doAssert fetches == 2
  let closed = cache.close()
  doAssert closed.isOk, closed.error

  let data = readCtfsFromFile(path).get()
  let blocksDat = member(data, "blocks.dat")
  let idx = member(data, "presence.idx")
  doAssert idx.len == 32,
    "presence.idx must hold two 16-byte entries, got " & $idx.len & " bytes"
  let (r0, s12) = (readU64LE(idx, 0), readU64LE(idx, 8))
  let (r1, s900) = (readU64LE(idx, 16), readU64LE(idx, 24))
  doAssert r0 == 12 and r1 == 900,
    "presence.idx is not sorted by remote block: " & $r0 & ", " & $r1
  doAssert s12 != s900, "two remote blocks share slot " & $s12
  doAssert blocksDat.len mod blockSize == 0
  doAssert slotBytes(blocksDat, s900) == remoteBlock(900),
    "slot " & $s900 & " does not hold remote block 900"
  doAssert slotBytes(blocksDat, s12) == remoteBlock(12),
    "slot " & $s12 & " does not hold remote block 12"

  # Reopened, the cache serves both blocks from the .ctp without a fetch.
  let refusing: BlockFetcher = proc(b: uint64): Result[seq[byte], string] =
    err("remote block " & $b & " fetched although it is cached")
  var reopened = openPartialTraceCache(path, refusing,
                                       blockSize = blockSize).get()
  doAssert reopened.presenceCount() == 2
  doAssert reopened.fetchBlock(900).get() == remoteBlock(900)
  doAssert reopened.fetchBlock(12).get() == remoteBlock(12)
  doAssert reopened.close().isOk
  echo "PASS: test_fetched_blocks_live_in_blocks_dat_slots"

proc test_cache_that_fetched_nothing_has_empty_presence_idx() =
  let path = scratchPath("empty.ctp")
  let fetcher: BlockFetcher = proc(b: uint64): Result[seq[byte], string] =
    ok(remoteBlock(b))
  var cache = openPartialTraceCache(path, fetcher, blockSize = blockSize).get()
  doAssert cache.close().isOk
  let data = readCtfsFromFile(path).get()
  doAssert member(data, "presence.idx").len == 0
  doAssert member(data, "blocks.dat").len == 0
  echo "PASS: test_cache_that_fetched_nothing_has_empty_presence_idx"

proc test_evicted_slot_is_reused_only_after_its_entry_is_gone() =
  let path = scratchPath("reuse.ctp")
  let fetcher: BlockFetcher = proc(b: uint64): Result[seq[byte], string] =
    ok(remoteBlock(b))
  var cache = openPartialTraceCache(path, fetcher, blockSize = blockSize).get()
  for b in [5'u64, 6, 7]:
    doAssert cache.fetchBlock(b).isOk
  let slotOf6 = cache.slotOf(6).get()
  cache.invalidate([6'u64])
  doAssert cache.slotOf(6).isNone
  # The freed slot is taken by the next fetch, and no entry names it twice.
  doAssert cache.fetchBlock(40).isOk
  doAssert cache.slotOf(40).get() == slotOf6
  doAssert cache.close().isOk

  let data = readCtfsFromFile(path).get()
  let blocksDat = member(data, "blocks.dat")
  let idx = member(data, "presence.idx")
  doAssert idx.len == 3 * 16
  doAssert blocksDat.len == 3 * blockSize,
    "an evicted slot was not reused: blocks.dat has " &
    $(blocksDat.len div blockSize) & " slots"
  var remotes: seq[uint64]
  for k in 0 ..< 3:
    let r = readU64LE(idx, k * 16)
    let s = readU64LE(idx, k * 16 + 8)
    remotes.add r
    doAssert slotBytes(blocksDat, s) == remoteBlock(r),
      "slot " & $s & " does not hold remote block " & $r
  doAssert remotes == @[5'u64, 7, 40], "entries: " & $remotes
  echo "PASS: test_evicted_slot_is_reused_only_after_its_entry_is_gone"

proc writeCtp(path: string, slots: int,
              entries: openArray[tuple[remote, slot: uint64]]) =
  ## A `.ctp` written by hand: `slots` slots in blocks.dat and the given
  ## presence.idx entries, in the order given.
  var c = createCtfs(blockSize = blockSize)
  var blocksDat = c.addFile("blocks.dat").get()
  for s in 0 ..< slots:
    doAssert c.writeToFile(blocksDat, remoteBlock(uint64(s))).isOk
  var presence = c.addFile("presence.idx").get()
  var idx = newSeq[byte](entries.len * 16)
  for i, e in entries:
    for j in 0 ..< 8:
      idx[i * 16 + j] = byte((e.remote shr (j * 8)) and 0xFF)
      idx[i * 16 + 8 + j] = byte((e.slot shr (j * 8)) and 0xFF)
  if idx.len > 0:
    doAssert c.writeToFile(presence, idx).isOk
  doAssert writeCtfsToFile(c, path).isOk

proc test_inconsistent_ctp_is_refused() =
  ## An index that names a slot past the end of blocks.dat, names one slot
  ## twice, or is not sorted by remote block is refused on open rather than
  ## served.
  let fetcher: BlockFetcher = proc(b: uint64): Result[seq[byte], string] =
    ok(remoteBlock(b))
  let path = scratchPath("broken.ctp")

  writeCtp(path, 1, [(1'u64, 5'u64)])  # slot 5 of a one-slot blocks.dat
  var r = openPartialTraceCache(path, fetcher, blockSize = blockSize)
  doAssert r.isErr, "a presence entry naming an unwritten slot was accepted"
  doAssert "slot 5" in r.error, r.error

  writeCtp(path, 2, [(1'u64, 1'u64), (2'u64, 1'u64)])
  r = openPartialTraceCache(path, fetcher, blockSize = blockSize)
  doAssert r.isErr, "two presence entries naming one slot were accepted"
  doAssert "twice" in r.error, r.error

  writeCtp(path, 2, [(9'u64, 0'u64), (3'u64, 1'u64)])
  r = openPartialTraceCache(path, fetcher, blockSize = blockSize)
  doAssert r.isErr, "a presence.idx not sorted by remote block was accepted"
  doAssert "not sorted" in r.error, r.error

  # The control: the same two slots, indexed consistently, open.
  writeCtp(path, 2, [(3'u64, 1'u64), (9'u64, 0'u64)])
  r = openPartialTraceCache(path, fetcher, blockSize = blockSize)
  doAssert r.isOk, r.error
  doAssert r.get().slotOf(3).get() == 1 and r.get().slotOf(9).get() == 0
  echo "PASS: test_inconsistent_ctp_is_refused"

proc test_flush_uses_a_temporary_file_of_its_own() =
  ## `flush` writes through a temporary file no other writer can be using:
  ## a file at `<path>.tmp` (another writer's, as far as this cache knows)
  ## is neither truncated nor renamed over the `.ctp`, and the flush leaves
  ## no temporary file of its own behind.
  let path = scratchPath("own-tmp.ctp")
  let foreign = path & ".tmp"
  let foreignBytes = "another writer's half-written image"
  writeFile(foreign, foreignBytes)
  let fetcher: BlockFetcher = proc(b: uint64): Result[seq[byte], string] =
    ok(remoteBlock(b))
  var cache = openPartialTraceCache(path, fetcher, blockSize = blockSize).get()
  doAssert cache.fetchBlock(77).isOk
  let flushed = cache.flush()
  doAssert flushed.isOk, flushed.error
  doAssert fileExists(foreign) and readFile(foreign) == foreignBytes,
    "flush wrote through another writer's temporary file " & foreign
  doAssert member(readCtfsFromFile(path).get(), "presence.idx").len == 16
  var left: seq[string]
  for kind, f in walkDir(parentDir(path)):
    let n = extractFilename(f)
    if n.startsWith("own-tmp.ctp") and f != path and f != foreign:
      left.add n
  doAssert left.len == 0, "flush left temporary files behind: " & $left
  removeFile(foreign)
  echo "PASS: test_flush_uses_a_temporary_file_of_its_own"

test_fetched_blocks_live_in_blocks_dat_slots()
test_cache_that_fetched_nothing_has_empty_presence_idx()
test_evicted_slot_is_reused_only_after_its_entry_is_gone()
test_inconsistent_ctp_is_refused()
test_flush_uses_a_temporary_file_of_its_own()
removeDir(getTempDir() / ("ctp-test-" & $getCurrentProcessId()))
