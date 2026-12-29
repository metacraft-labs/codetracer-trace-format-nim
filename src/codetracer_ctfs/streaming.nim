when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions]

{.push raises: [].}

## CTFS streaming mode — creates containers that stream writes to disk
## so concurrent readers can see data as it is written.

import results
import ./types
import ./container
import ./checked_io
import ./live_page
import ./block_mapping

proc startStreaming(file: File, name: string, blockSize, maxRootEntries: uint32,
                    encryption: CtfsEncryptionMethod, maxShards: uint8,
                    pageCapacity: int, livePage: LivePageMode,
                    calls = StreamFileCalls(), id = default(PageIdentity)):
                    Result[Ctfs, string] =
  ## The container on the empty open `file`, or on the one `calls` reach,
  ## which is `id`, for the overloads below. The file is closed when this
  ## fails.
  var c = createCtfs(blockSize, maxRootEntries, encryption, maxShards)
  c.streamFile = file
  c.streamCalls = calls
  let rootEntries = int(headerRootEntryCount(c.data))
  if livePage != lpmFileOnly:
    let page =
      if calls.write == nil:
        createLivePage(file, rootEntries, pageCapacity, name, livePage)
      else:
        createLivePage(id, rootEntries, pageCapacity, name, livePage,
                       calls.share, calls.context)
    if page.isErr:
      discard c.closeStreamFile()
      return err(page.error)
    c.page = page.get()
  c.streamPath = name
  c.streaming = true
  c.deferWrites = true
  let n = c.rootRegionBytes()
  if not c.handToOs(0, n):
    if c.page != nil: closeLivePage(c.page)
    c.page = nil
    discard c.closeStreamFile()
    return err("failed to write the root region of streaming file " & name &
      ": " & c.ioFailure)
  c.fileRoot = c.data[0 ..< n]
  ok(c)

proc createCtfsStreaming*(file: File, name: string,
                          blockSize: uint32 = DefaultBlockSize,
                          maxRootEntries: uint32 = DefaultMaxRootEntries,
                          encryption: CtfsEncryptionMethod = emNone,
                          maxShards: uint8 = DefaultMaxShards,
                          pageCapacity: int = DefaultPageCapacity,
                          livePage: LivePageMode = lpmHosted):
                          Result[Ctfs, string] =
  ## Create a new CTFS container (version 5) that streams writes to `file`,
  ## which the caller has already opened: a temporary file, for example. The
  ## container is the same as one created by path (the overload below).
  ##
  ## `file` must be empty and open for reading and writing. It belongs to the
  ## container from this call on: `closeCtfs` and `abortCtfs` close it, and so
  ## does this call when it fails. The caller neither uses nor closes its own
  ## `File` afterwards.
  ##
  ## `name` becomes the container's `streamPath`. It is never opened; it
  ## stands for the file in messages and in the list of containers with a seal
  ## observer (`registerSealObserver`). For a container that gets an observer
  ## it must therefore be the file's path, spelled as the calls that append to
  ## the file spell it.
  ##
  ## In the order `ctfs-container.md` §6 ("Lifetime", "Creation") gives: the
  ## container's live coordination page is created (exclusively, with the
  ## stale-page check) and this process registers in it as a writer and sets
  ## it `live`; only then is the root region (the header and the empty entry
  ## array) written, in one write. That write is not a seal (§6, "What counts
  ## as a seal"): it publishes no member.
  ##
  ## `livePage` says how this process hosts the page (§6, "How a writer's
  ## liveness is judged"). `lpmHosted`, the default: a heartbeat thread keeps
  ## it alive. `lpmInGuest`, for a writer that runs inside a process another
  ## tool records: the page is created here and no thread is started; after
  ## this returns the writer touches the page only with memory stores and
  ## clock reads inside its seals (and at close), and readers judge it alive
  ## by its pid and start time. `lpmFileOnly`: no page; readers follow the
  ## file alone until close, with the guarantees of a reader that cannot
  ## attach.
  if file.isNil:
    return err("no open file for the container " & name)
  var f = file
  proc closeGiven() = discard f.closeChecked()
  let refusal = blockSizeRefusal(blockSize)
  if refusal.len > 0:
    closeGiven()
    return err(refusal)
  try:
    if f.getFileSize() != 0:
      closeGiven()
      return err("the streaming file is not empty: " & name)
  except IOError, OSError:
    closeGiven()
    return err("cannot read the size of streaming file: " & name)
  startStreaming(f, name, blockSize, maxRootEntries, encryption, maxShards,
                 pageCapacity, livePage)

proc createCtfsStreaming*(calls: StreamFileCalls, name: string,
                          blockSize: uint32 = DefaultBlockSize,
                          maxRootEntries: uint32 = DefaultMaxRootEntries,
                          encryption: CtfsEncryptionMethod = emNone,
                          maxShards: uint8 = DefaultMaxShards,
                          pageCapacity: int = DefaultPageCapacity,
                          livePage: LivePageMode = lpmHosted):
                          Result[Ctfs, string] =
  ## The same on an empty file that only the caller has open: every call on it
  ## is one of `calls`. When they can't reach it the creation fails; the
  ## library doesn't try `name` instead. `calls.close` is called once, also
  ## when this call fails.
  template refuse(why: string) =
    if calls.close != nil: discard calls.close(calls.context)
    return err(why)
  if calls.write == nil or calls.close == nil or calls.identity == nil:
    refuse("a streaming file's write, close and identity are supplied together")
  let refusal = blockSizeRefusal(blockSize)
  if refusal.len > 0: refuse(refusal)
  var id: PageIdentity
  var size = 0'i64
  if not calls.identity(calls.context, id, size):
    refuse("cannot read the identity of streaming file: " & name)
  if size != 0: refuse("the streaming file is not empty: " & name)
  startStreaming(nil, name, blockSize, maxRootEntries, encryption, maxShards,
                 pageCapacity, livePage, calls, id)

proc createCtfsStreaming*(path: string, blockSize: uint32 = DefaultBlockSize,
                          maxRootEntries: uint32 = DefaultMaxRootEntries,
                          encryption: CtfsEncryptionMethod = emNone,
                          maxShards: uint8 = DefaultMaxShards,
                          pageCapacity: int = DefaultPageCapacity,
                          livePage: LivePageMode = lpmHosted):
                          Result[Ctfs, string] =
  ## Create a new CTFS container (version 5) at `path` that streams writes to
  ## disk. The file is created first, or truncated when it exists; the rest is
  ## the overload above, which also describes `livePage`.
  let refusal = blockSizeRefusal(blockSize)
  if refusal.len > 0:
    return err(refusal)
  var f: File
  try:
    f = open(path, fmReadWrite)
  except IOError, OSError:
    return err("failed to open streaming file: " & path)
  startStreaming(f, path, blockSize, maxRootEntries, encryption, maxShards,
                 pageCapacity, livePage)

proc syncEntry*(c: var Ctfs, f: CtfsInternalFile) =
  ## Publish the container (see `publish`) so concurrent readers see every
  ## member's current size, `f`'s included.
  c.publish()

proc syncAllEntries*(c: var Ctfs) =
  ## Publish the container (see `publish`): every member's data, then every
  ## entry that changed since the last publication.
  c.publish()
