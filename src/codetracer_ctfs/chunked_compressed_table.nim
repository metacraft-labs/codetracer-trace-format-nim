{.push raises: [].}

## ChunkedCompressedTable: groups fixed-size records into chunks, compresses
## each chunk independently with Zstd, and writes a companion index.
##
## The `.dat` file contains only compressed chunk data (no inline headers).
## The `.idx` file has:
##   [chunk_size: u32 LE]   # records per chunk
##   [offset_0: u64 LE]     # byte offset of chunk 0 in .dat
##   [offset_1: u64 LE]     # byte offset of chunk 1 in .dat
##   ...
##
## To seek to record N:
##   1. chunk = N / chunk_size
##   2. Read idx[4 + chunk * 8] for byte offset
##   3. Compressed chunk size = next offset - this offset (or data end for last)
##   4. Decompress
##   5. Extract record N % chunk_size from decompressed buffer

import results
import ./types
import ./container
import ./zstd_bindings
import ./frame_limit
import ./chunk_cache

const DefaultCompressionLevel* = 3

type
  ChunkedCompressedTableWriter* = object
    dataFile: CtfsInternalFile       ## foo.dat
    indexFile: CtfsInternalFile      ## foo.idx
    chunkSize: uint32                ## records per chunk
    recordSize: int                  ## bytes per record
    buffer: seq[byte]                ## accumulates records until chunk is full
    scratch: seq[byte]
      ## Compression destination, allocated ONCE here rather than per flush.
      ##
      ## `flushChunk` used to do `newSeq[byte](ZSTD_compressBound(srcSize))` on
      ## every single seal.  The size it was computing is not a runtime unknown:
      ## `srcSize` is `chunkSize * recordSize` for every chunk except the last
      ## partial one, and `ZSTD_compressBound` is monotonic in `srcSize`, so the
      ## bound for a FULL chunk bounds every chunk this writer will ever emit.
      ## A quantity that never changes was being recomputed and re-allocated at
      ## the one point in the writer that is already the latency spike (measured
      ## at 636 us median / 880 us p99 for a 256 KiB seal of real recorded event
      ## bytes — see `MCR-Ring-Drain-Modes.md` §6A), which is the worst place to
      ## put an allocator call: it lands inside the burst rather than between
      ## bursts, and on the pre-dyld recorder paths the allocator is reached
      ## from inside a hook on a thread the recorder does not own.
      ##
      ## It lives next to `buffer` and is allocated by the same `newSeq` at the
      ## same point in the same proc, deliberately.  A raw `alloc` would give
      ## this object one managed field and one unmanaged one, and since there is
      ## no close/destroy proc for this writer that means either a leak or a
      ## dangling pointer the moment the object is copied — while buying nothing,
      ## because `buffer` right above it already proves `newSeq` is available
      ## wherever this writer can be constructed at all.
      ##
      ## It is pure scratch: written by `ZSTD_compress`, copied to the container,
      ## and dead before `flushChunk` returns.  Nothing reads it across calls.
    recordCount: int                 ## records in current buffer
    totalRecords: uint64             ## total records written
    dataOffset: uint64               ## bytes written to .dat so far
    compressionLevel: int

  ChunkMeta = object
    ## No per-chunk derived state is needed here: records are fixed-size, so a
    ## record's position inside a decompressed chunk is pure arithmetic.
    discard

  ChunkedCompressedTableReader* = object
    data: seq[byte]          ## raw foo.dat content
    name: string             ## "foo.dat", for refusals
    chunkSize: uint32        ## from index header
    recordSize: int
    offsets: seq[uint64]     ## chunk offsets parsed from foo.idx
    totalRecords: uint64     ## computed from chunks
    cache: ChunkCache[ChunkMeta]
      ## Decompressed chunks, LRU by byte budget.  This used to be a single
      ## "last chunk" slot, which meant a random-access read pattern spanning
      ## more than one chunk re-inflated a whole Zstd frame on essentially
      ## every lookup.

proc initChunkedCompressedTableWriter*(
    ctfs: var Ctfs, baseName: string,
    recordSize: int, chunkSize: uint32 = DefaultChunkSize,
    compressionLevel: int = DefaultCompressionLevel
): Result[ChunkedCompressedTableWriter, string] =
  ## Create a new chunked compressed table in the CTFS container.
  ## Creates baseName.dat and baseName.idx files.
  if recordSize <= 0:
    return err("recordSize must be positive")
  if chunkSize == 0:
    return err("chunkSize must be > 0")

  let datRes = ctfs.addFile(baseName & ".dat")
  if datRes.isErr:
    return err("failed to create .dat file: " & datRes.error)

  let idxRes = ctfs.addFile(baseName & ".idx")
  if idxRes.isErr:
    return err("failed to create .idx file: " & idxRes.error)

  var writer = ChunkedCompressedTableWriter(
    dataFile: datRes.get(),
    indexFile: idxRes.get(),
    chunkSize: chunkSize,
    recordSize: recordSize,
    buffer: newSeq[byte](int(chunkSize) * recordSize),
    # `compressBound` of a FULL chunk, which bounds the partial final chunk too
    # (the bound is monotonic in srcSize).  See the field's comment for why this
    # is not computed inside `flushChunk`.
    scratch: newSeq[byte](
      int(ZSTD_compressBound(csize_t(int(chunkSize) * recordSize)))),
    recordCount: 0,
    totalRecords: 0,
    dataOffset: 0,
    compressionLevel: compressionLevel,
  )

  # Write chunk_size header to index file
  var hdr: array[4, byte]
  let le = toBytesLE(chunkSize)
  for i in 0 ..< 4:
    hdr[i] = le[i]
  let hdrRes = ctfs.writeToFile(writer.indexFile, hdr)
  if hdrRes.isErr:
    return err("failed to write idx header: " & hdrRes.error)

  ok(writer)

proc flushChunk(ctfs: var Ctfs, w: var ChunkedCompressedTableWriter): Result[void, string] =
  ## Compress and write buffered records as one chunk.
  if w.recordCount == 0:
    return ok()

  let srcSize = w.recordCount * w.recordSize
  # The pre-sized scratch must actually cover this chunk.  It always does for a
  # writer built by `initChunkedCompressedTableWriter`, so a failure here means
  # the writer was constructed some other way (a future zero-init, a hand-built
  # object literal) — and the alternative to saying so is `ZSTD_compress`
  # writing past the end of a short buffer, which is silent memory corruption
  # rather than a failed flush.
  let bound = ZSTD_compressBound(csize_t(srcSize))
  if w.scratch.len < int(bound):
    return err("compression scratch is " & $w.scratch.len &
      " bytes but this chunk needs " & $int(bound) &
      "; the writer was not initialised by initChunkedCompressedTableWriter")

  let compressedSize = ZSTD_compress(
    addr w.scratch[0], csize_t(w.scratch.len),
    addr w.buffer[0], csize_t(srcSize),
    cint(w.compressionLevel))

  if ZSTD_isError(compressedSize) != 0:
    return err("zstd compress failed: " & $ZSTD_getErrorName(compressedSize))

  # Write offset to index BEFORE writing data
  var offBytes: array[8, byte]
  let offLE = toBytesLE(w.dataOffset)
  for i in 0 ..< 8:
    offBytes[i] = offLE[i]
  let idxRes = ctfs.writeToFile(w.indexFile, offBytes)
  if idxRes.isErr:
    return err("failed to write offset to idx: " & idxRes.error)

  # Write compressed data to .dat
  let datRes = ctfs.writeToFile(w.dataFile,
    w.scratch.toOpenArray(0, int(compressedSize) - 1))
  if datRes.isErr:
    return err("failed to write compressed chunk: " & datRes.error)

  w.dataOffset += uint64(compressedSize)
  w.recordCount = 0
  ok()

proc append*(ctfs: var Ctfs, w: var ChunkedCompressedTableWriter,
    record: openArray[byte]): Result[void, string] =
  ## Append a fixed-size record. When the buffer fills a chunk, it is compressed and flushed.
  if record.len != w.recordSize:
    return err("record size mismatch: expected " & $w.recordSize & ", got " & $record.len)

  let offset = w.recordCount * w.recordSize
  for i in 0 ..< w.recordSize:
    w.buffer[offset + i] = record[i]
  w.recordCount += 1
  w.totalRecords += 1

  if w.recordCount == int(w.chunkSize):
    let r = ctfs.flushChunk(w)
    if r.isErr:
      return err(r.error)

  ok()

proc flush*(ctfs: var Ctfs, w: var ChunkedCompressedTableWriter): Result[void, string] =
  ## Flush any remaining buffered records as a partial final chunk.
  ## Must be called before serializing the CTFS.
  ctfs.flushChunk(w)

proc count*(w: ChunkedCompressedTableWriter): uint64 = w.totalRecords

# ---------------------------------------------------------------------------
# Reader
# ---------------------------------------------------------------------------

proc initChunkedCompressedTableReader*(
    ctfsBytes: openArray[byte], baseName: string,
    recordSize: int,
    blockSize: uint32 = DefaultBlockSize,
    maxEntries: uint32 = DefaultMaxRootEntries,
    cacheBytes: uint64 = DefaultChunkCacheBytes
): Result[ChunkedCompressedTableReader, string] =
  ## Read a chunked compressed table from CTFS bytes.
  if recordSize <= 0:
    return err("recordSize must be positive")

  let datRes = readInternalFile(ctfsBytes, baseName & ".dat", blockSize, maxEntries)
  if datRes.isErr:
    return err("failed to read .dat: " & datRes.error)
  let datData = datRes.get()

  let idxRes = readInternalFile(ctfsBytes, baseName & ".idx", blockSize, maxEntries)
  if idxRes.isErr:
    return err("failed to read .idx: " & idxRes.error)
  let idxData = idxRes.get()

  if idxData.len < 4:
    return err("index file too small for header")

  # Parse chunk_size from header
  var cs4: array[4, byte]
  for i in 0 ..< 4:
    cs4[i] = idxData[i]
  let chunkSize = fromBytesLE(uint32, cs4)

  if chunkSize == 0:
    return err("chunkSize in index is 0")

  # Parse offsets
  let offsetBytes = idxData.len - 4
  if offsetBytes mod 8 != 0:
    return err("index file has trailing bytes after offsets")
  let numChunks = offsetBytes div 8

  var offsets = newSeq[uint64](numChunks)
  for i in 0 ..< numChunks:
    var o8: array[8, byte]
    for j in 0 ..< 8:
      o8[j] = idxData[4 + i * 8 + j]
    offsets[i] = fromBytesLE(uint64, o8)

  # Compute totalRecords: for full chunks + last chunk partial
  var totalRecords: uint64 = 0
  if numChunks > 0:
    # All chunks except the last are full
    totalRecords = uint64(numChunks - 1) * uint64(chunkSize)

    # For the last chunk, determine decompressed size
    let lastOff = offsets[numChunks - 1]
    let compressedLen = uint64(datData.len) - lastOff
    if compressedLen == 0:
      return err("last chunk has zero compressed size")

    let frameSize = ZSTD_getFrameContentSize(
      unsafeAddr datData[int(lastOff)], csize_t(compressedLen))
    if frameSize == ZSTD_CONTENTSIZE_UNKNOWN or frameSize == ZSTD_CONTENTSIZE_ERROR:
      return err("cannot determine last chunk decompressed size")
    # The size counts the records the table holds, and is what reading one
    # of them inflates: a frame over the limit is refused here, at open.
    let lastSize = ? checkFrameContentSize(uint64(frameSize),
      baseName & ".dat: chunk " & $(numChunks - 1))

    let lastChunkRecords = uint64(lastSize) div uint64(recordSize)
    totalRecords += lastChunkRecords

  # Sized before `offsets` is handed to the reader: a field initialiser that
  # reads `offsets` after the one that takes it may see it moved out, and a
  # cache sized for no chunks misses on every read.
  var cache = initChunkCache[ChunkMeta](offsets.len, cacheBytes)
  ok(ChunkedCompressedTableReader(
    data: datData,
    name: baseName & ".dat",
    chunkSize: chunkSize,
    recordSize: recordSize,
    offsets: offsets,
    totalRecords: totalRecords,
    cache: move cache,
  ))

proc count*(r: ChunkedCompressedTableReader): uint64 = r.totalRecords

proc cacheHits*(r: ChunkedCompressedTableReader): uint64 = r.cache.hits
  ## Reads served from an already-decompressed chunk.
proc cacheMisses*(r: ChunkedCompressedTableReader): uint64 = r.cache.misses
  ## Reads that had to inflate a Zstd frame.
proc residentChunks*(r: ChunkedCompressedTableReader): int = r.cache.residentChunks
proc cacheSlotCount*(r: ChunkedCompressedTableReader): int = r.cache.slotCount
  ## Chunk buffers the reader holds, resident or pooled for reuse — the real
  ## memory bound, unlike ``residentChunks``.

proc chunkSlot(r: var ChunkedCompressedTableReader,
    chunkIdx: int): Result[int, string] =
  ## Return the cache slot holding chunk ``chunkIdx``, decompressing it first
  ## if it is not resident.
  let hit = r.cache.find(chunkIdx)
  if hit >= 0:
    return ok(hit)

  if chunkIdx >= r.offsets.len:
    return err("chunk index out of range: " & $chunkIdx)

  let startOff = r.offsets[chunkIdx]
  let endOff =
    if chunkIdx + 1 < r.offsets.len:
      r.offsets[chunkIdx + 1]
    else:
      uint64(r.data.len)
  let compressedLen = endOff - startOff
  if compressedLen == 0:
    return err("chunk " & $chunkIdx & " has zero compressed size")

  let frameSize = ZSTD_getFrameContentSize(
    unsafeAddr r.data[int(startOff)], csize_t(compressedLen))
  if frameSize == ZSTD_CONTENTSIZE_UNKNOWN or frameSize == ZSTD_CONTENTSIZE_ERROR:
    return err("cannot determine decompressed size for chunk " & $chunkIdx)
  if frameSize == 0:
    # The writer never emits an empty chunk, so this is a malformed file.
    # Guard it explicitly: cache slots start empty, so taking `addr data[0]`
    # below would index past the end.
    return err("chunk " & $chunkIdx & " decompresses to zero bytes")
  let size = ? checkFrameContentSize(uint64(frameSize),
    r.name & ": chunk " & $chunkIdx)

  let slot = r.cache.acquire()
  r.cache.prepare(slot, size)
  let decompSize = zstdDecompressShared(
    addr r.cache.data(slot)[0], csize_t(size),
    unsafeAddr r.data[int(startOff)], csize_t(compressedLen))

  if ZSTD_isError(decompSize) != 0:
    # The slot was never committed, so it stays free for the next acquire.
    return err("zstd decompress failed for chunk " & $chunkIdx & ": " &
      $ZSTD_getErrorName(decompSize))

  r.cache.commit(slot, chunkIdx)
  ok(slot)

proc read*(r: var ChunkedCompressedTableReader, index: uint64,
    output: var openArray[byte]): Result[void, string] =
  ## Read record at index into output buffer.
  if index >= r.totalRecords:
    return err("index out of range: " & $index & " >= " & $r.totalRecords)
  if output.len < r.recordSize:
    return err("output buffer too small")

  let chunkIdx = int(index div uint64(r.chunkSize))
  let recordInChunk = int(index mod uint64(r.chunkSize))

  let slot = ?r.chunkSlot(chunkIdx)

  let offset = recordInChunk * r.recordSize
  if offset + r.recordSize > r.cache.data(slot).len:
    return err("record " & $index & " extends past the end of chunk " & $chunkIdx)
  copyMem(addr output[0], addr r.cache.data(slot)[offset], r.recordSize)
  ok()
