when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions]

{.push raises: [].}

## `pathhash.dat` — the content hash of every source path a trace records
## (`internal-files.md` §"`pathhash.dat` — source content hashes").
##
## One 17-byte record per `paths.dat` id, in id order:
##
## ```
## kind: u8          -- 0 = no hash, 1 = xxh3-128
## hash: [u8; 16]    -- XXH3-128 of the file's whole content, canonical
##                      (big-endian) byte order; all zero when kind = 0
## ```
##
## The hash is an identity proof: it lets a reader that has no copy of a
## source in the trace check that a local file is the file that was recorded.
## A path the writer could not read as a regular file (a pseudo-file, a path
## that does not exist, a directory) records `kind = 0`, which matches no
## local file.

import results
import ../codetracer_ctfs/xxh3

const pathHashHasFilesystem = defined(posix) or defined(windows)
  ## A freestanding target (`--os:any`, the WebAssembly writer) has no file to
  ## read: there `hashSourceFile` records `kind = 0`, and a recorder that holds
  ## the source passes it to `hashSourceContent` instead.

when pathHashHasFilesystem:
  import std/os

const
  PathHashMember* = "pathhash.dat"
    ## The member's name in the container.
  PathHashRecordSize* = 17
    ## `kind` (1 byte) + the 16-byte digest.
  PathHashKindNone* = 0'u8
    ## No hash: the writer could not read the path's content.
  PathHashKindXxh3x128* = 1'u8
    ## XXH3-128 (seed 0, default secret) of the whole content.

type
  PathHash* = object
    ## One `pathhash.dat` record.
    kind*: uint8
    digest*: array[16, byte]
      ## Canonical (big-endian) XXH3-128 digest; all zero for `kind = 0`.

func noPathHash*(): PathHash =
  ## The `kind = 0` record.
  PathHash(kind: PathHashKindNone)

func hashSourceContent*(content: openArray[byte]): PathHash =
  ## The record for a source whose bytes the caller holds.
  PathHash(kind: PathHashKindXxh3x128, digest: xxh3x128Canonical(content))

func hashSourceContent*(content: string): PathHash =
  ## The record for a source whose bytes the caller holds as a string.
  hashSourceContent(content.toOpenArrayByte(0, content.len - 1))

proc hashSourceFile*(path: string): PathHash =
  ## The record for the file at `path`, read once, whole.
  ##
  ## Anything that is not a readable regular file (no such path, a directory,
  ## a device, a file that cannot be opened or read) gives `kind = 0`: there
  ## is no content to prove, so a reader is told there is no hash rather than
  ## handed one of something else.
  if path.len == 0:
    return noPathHash()
  when pathHashHasFilesystem:
    try:
      let info = getFileInfo(path, followSymlink = true)
      if info.kind != pcFile:
        return noPathHash()
      hashSourceContent(readFile(path))
    except CatchableError:
      noPathHash()
  else:
    noPathHash()

func encodePathHash*(h: PathHash): array[PathHashRecordSize, byte] =
  ## The record's on-disk bytes. A `kind = 0` record's digest is written as
  ## zeros whatever `h.digest` holds.
  result[0] = h.kind
  if h.kind != PathHashKindNone:
    for i in 0 ..< 16:
      result[1 + i] = h.digest[i]

proc decodePathHash*(raw: openArray[byte], off: int): Result[PathHash, string] =
  ## The record at byte `off` of `raw`. Refuses a kind this reader does not
  ## know, and a `kind = 0` record whose digest is not zero: neither can be
  ## paired with a local file without guessing what it states.
  if off < 0 or off + PathHashRecordSize > raw.len:
    return err("record truncated")
  var h = PathHash(kind: raw[off])
  for i in 0 ..< 16:
    h.digest[i] = raw[off + 1 + i]
  case h.kind
  of PathHashKindXxh3x128:
    discard
  of PathHashKindNone:
    for b in h.digest:
      if b != 0:
        return err("kind 0 (no hash) with a non-zero hash field")
  else:
    return err("unknown hash kind " & $h.kind)
  ok(h)
