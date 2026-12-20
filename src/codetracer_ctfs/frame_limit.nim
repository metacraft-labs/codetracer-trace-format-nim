{.push raises: [].}

## The limit this implementation states on the content a zstd frame of a
## container may declare.
##
## `internal-files.md` §"Chunking and compression of the runtime streams"
## (codetracer-trace-format-spec): a reader sizes a chunk's decompression
## buffer from the frame's declared `Frame_Content_Size`, "after checking it
## against a limit the reader states: a container is untrusted input, and a
## frame that declares more is refused by name as a resource error, never
## decompressed into memory the declaration chose."
##
## The declaration is the container's own: a frame of eighteen bytes can say
## it holds 64 GiB, and a reader that believed it allocated 64 GiB before the
## first block was decoded. Every frame this library inflates out of a
## container -- a chunk of a chunked stream, a `step-map.ns` chunk, a span
## chunk, the body of a whole-file zstd image, a page-store frame, a frame of
## a seekable-zstd stream, an MCR thread stream's frame -- has its declared
## size checked here before a buffer is sized from it, and the same holds for
## a size declared for the frame elsewhere in the container (a seek table's
## entry, a page store's cumulative index). Nothing else is refused here: a
## frame that declares a size within the limit is inflated as before, and the
## checks a site already made of the frame (that it declares a size at all,
## that it decodes to it) are unchanged.
##
## ## Why 1 GiB
##
## The limit has to clear every frame a conforming writer produces, and no
## writer of this format bounds a chunk's content: a `values.dat` chunk holds
## 256 steps' values whatever their size, and a `step-map.ns` chunk holds a
## line's whole list however long, so one hot line whose step ids alternate
## between two gaps costs about two bytes per step in a single frame (half a
## billion steps at this limit). The chunks the format's own measurements
## describe are four orders of magnitude smaller (a 64 KiB step-map target,
## chunks of 64-4096 records), and a compact container, the only one stored
## under the whole-file scheme, is recommended below 1 MiB. 1 GiB keeps every
## one of them readable, stays inside a wasm32 address space, and bounds what
## a declaration can make a reader allocate to one gibibyte per frame held:
## a frame declaring more is refused before any buffer is sized.

import results
import ./zstd_bindings

const
  MaxFrameContentSize*: uint64 = 1'u64 shl 30
    ## The most content, in bytes, this reader inflates out of one zstd frame
    ## (1 GiB). A frame that declares more is refused by name, as a resource
    ## error, before any buffer is sized from the declaration.

  MaxContentPerFrameByte*: uint64 = (128'u64 * 1024) div 4
    ## The most content a zstd frame holds per byte of its length: RFC 8878
    ## §3.1.1.2 caps every block's content at `Block_Maximum_Size`, never
    ## more than 128 KiB, and the block that spends the fewest bytes on it,
    ## an RLE block, spends four (its three-byte header and the byte it
    ## repeats). A frame's header holds no content, so a frame of `n` bytes
    ## holds less than `n` times this, and a frame that declares more
    ## declares content it does not hold.

func frameNamed(at: int): string =
  ## The frame of a chunk that starts at byte `at`, as a refusal names it.
  if at == 0: "the frame" else: "the frame at byte " & $at

func frameContentRefusal*(what: string, declared: uint64, at = 0): string =
  ## The refusal of `what`, a frame that declares `declared` bytes of content,
  ## more than `MaxFrameContentSize`. It names the frame, the declared size
  ## and the limit (`ctfs-container.md` §1c: a refusal names the value).
  ## `at` is where the frame starts in a chunk of several.
  what & ": " & frameNamed(at) & " declares " & $declared &
    " bytes of content, more than this reader's frame content limit of " &
    $MaxFrameContentSize & " bytes; refused as a resource error, not " &
    "decompressed"

func checkFrameContentSize*(declared: uint64,
    what: string): Result[int, string] =
  ## `declared`, the content size a frame declares (or that the container
  ## declares for it), as the length of the buffer it may be inflated into --
  ## or, when it is more than `MaxFrameContentSize`, the refusal of `what`.
  ## Call it before the buffer is sized, never after.
  if declared > MaxFrameContentSize:
    return err(frameContentRefusal(what, declared))
  ok(int(declared))

func hollowFrameRefusal*(what: string, at: int, declared: uint64,
    len: int): string

func checkFrameContentSize*(declared: uint64, what: string,
    len: int): Result[int, string] =
  ## As above, for a frame of `len` bytes: also refused, by name, when it
  ## declares more than a frame of that length can hold
  ## (`MaxContentPerFrameByte`), content it does not hold. The limit is
  ## checked first, so a declaration past it is refused as that.
  let size = ? checkFrameContentSize(declared, what)
  if declared > uint64(max(len, 0)) * MaxContentPerFrameByte:
    return err(hollowFrameRefusal(what, 0, declared, len))
  ok(size)

func framesTogetherRefusal*(what: string, at: int, total: uint64): string =
  ## The refusal of `what`, a chunk whose frames, up to the one at byte `at`,
  ## declare `total` bytes of content together, more than
  ## `MaxFrameContentSize`: what one inflation of the chunk would hold. It
  ## names the frame, the total and the limit.
  what & ": the frames up to " & frameNamed(at) & " declare " & $total &
    " bytes of content together, more than this reader's frame content " &
    "limit of " & $MaxFrameContentSize & " bytes; refused as a resource " &
    "error, not decompressed"

func hollowFrameRefusal*(what: string, at: int, declared: uint64,
    len: int): string =
  ## The refusal of `what`, a frame of `len` bytes that declares `declared`
  ## bytes of content, more than a frame of that length can hold
  ## (`MaxContentPerFrameByte`). It names the declaration, the length and
  ## what the length can hold.
  what & ": " & frameNamed(at) & " declares " & $declared &
    " bytes of content in " & $len & " bytes, more than the " &
    $(uint64(len) * MaxContentPerFrameByte) & " bytes a zstd frame of " &
    $len & " bytes can hold (RFC 8878 §3.1.1.2: a block holds at most " &
    "128 KiB, in no fewer than 4 bytes); refused, not decompressed"

proc checkChunkFrames*(src: pointer, srcLen: int,
    what: string): Result[int, string] =
  ## The content the frames of a chunk declare together, as the length of
  ## the buffer the chunk is inflated into -- or the refusal of `what`, by
  ## name, read from the frame headers before any buffer is sized: a frame
  ## whose header cannot be read; a frame that declares no
  ## `Frame_Content_Size`; a frame, or the frames up to one, that declare
  ## more than `MaxFrameContentSize`; a frame that declares more than a
  ## frame of its length can hold. The limit is checked over every frame
  ## before the lengths are, so a declaration past it is refused as that.
  ##
  ## `internal-files.md` §"Chunking and compression of the runtime streams":
  ## a chunk is one frame that declares its content size, and a reader sizes
  ## the chunk's buffer from that declaration after checking it against its
  ## limit. A chunk of several frames is not one a writer makes; it is held
  ## to what its frames declare together, which is what one inflation of
  ## the chunk holds. A skippable frame declares, and holds, nothing. A
  ## frame that cannot be measured is taken to run to the end of the chunk.
  var at = 0
  var total = 0'u64
  var hollow = ""
  while true:
    let here = cast[pointer](cast[uint](src) + uint(at))
    let left = csize_t(srcLen - at)
    let declared = ZSTD_getFrameContentSize(here, left)
    if declared == ZSTD_CONTENTSIZE_UNKNOWN:
      return err(what & ": " & frameNamed(at) & " declares no " &
        "Frame_Content_Size, which a chunk's frame declares and a reader " &
        "sizes its buffer from; refused, not decompressed")
    if declared == ZSTD_CONTENTSIZE_ERROR:
      return err(what & ": " & frameNamed(at) & " has no zstd frame header " &
        "this reader can read; refused, not decompressed")
    if uint64(declared) > MaxFrameContentSize:
      return err(frameContentRefusal(what, uint64(declared), at))
    total += uint64(declared)
    if total > MaxFrameContentSize:
      return err(framesTogetherRefusal(what, at, total))
    let measured = ZSTD_findFrameCompressedSize(here, left)
    let len = if ZSTD_isError(measured) != 0: srcLen - at else: int(measured)
    if hollow.len == 0 and
        uint64(declared) > uint64(len) * MaxContentPerFrameByte:
      hollow = hollowFrameRefusal(what, at, uint64(declared), len)
    at += len
    if at >= srcLen:
      break
  if hollow.len > 0:
    return err(hollow)
  ok(int(total))
