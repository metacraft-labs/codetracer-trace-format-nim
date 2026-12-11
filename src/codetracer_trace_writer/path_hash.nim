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
## A path the writer could not read as a regular file (a FIFO, a pipe, a
## device, a path that does not exist, a directory) records `kind = 0`, which
## matches no local file.

import results
import ../codetracer_ctfs/xxh3

when defined(posix):
  import std/posix
elif defined(windows):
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

when defined(posix):
  proc hashRegularFileAt(path: string): PathHash =
    ## Open `path` once, without blocking and without following it into a
    ## device or a pipe's other end, check on the descriptor itself that it
    ## is a regular file, and hash what that descriptor reads.
    ##
    ## The check is made on the open descriptor, not on the path, so a FIFO,
    ## a pipe (`/dev/fd/N`, as a shell's `<(...)` hands a program its
    ## script), a character device (`/dev/null`, `/dev/zero`) or a socket is
    ## never read: reading one could block the recorded program, never end,
    ## or consume bytes the program was about to read itself. `O_NONBLOCK`
    ## makes the open of a FIFO with no writer return at once instead of
    ## waiting for one.
    var fd: cint
    while true:
      fd = posix.open(path.cstring, O_RDONLY or O_NONBLOCK or O_CLOEXEC)
      if fd >= 0 or errno != EINTR: break
    if fd < 0:
      return noPathHash()
    defer: discard posix.close(fd)
    var st: Stat
    if fstat(fd, st) != 0 or not S_ISREG(st.st_mode):
      return noPathHash()
    var content = newSeq[byte](max(int(st.st_size), 0))
    var filled = 0
    while true:
      if filled == content.len:
        content.setLen(content.len + 65536)
      let n = posix.read(fd, addr content[filled], content.len - filled)
      if n < 0:
        if errno == EINTR: continue
        return noPathHash()
      if n == 0: break
      filled += n
    content.setLen(filled)
    hashSourceContent(content)

proc hashSourceFile*(path: string): PathHash =
  ## The record for the file at `path`, read once, whole.
  ##
  ## Only a regular file is hashed. Anything else — no such path, a
  ## directory, a FIFO, a pipe, a device, a socket, a file that cannot be
  ## opened or read — gives `kind = 0`: there is no content to prove, so a
  ## reader is told there is no hash rather than handed one of something
  ## else, and the recorded program is never made to wait on, or lose input
  ## to, a read of a file that is not one. A freestanding target (`--os:any`,
  ## the WebAssembly writer) has no file to read and always gives `kind = 0`;
  ## a recorder there passes the source to `hashSourceContent` instead.
  if path.len == 0:
    return noPathHash()
  when defined(posix):
    hashRegularFileAt(path)
  elif defined(windows):
    try:
      let info = getFileInfo(path, followSymlink = true)
      if info.kind != pcFile or info.isSpecial:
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
