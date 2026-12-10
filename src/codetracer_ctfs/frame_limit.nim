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

const
  MaxFrameContentSize*: uint64 = 1'u64 shl 30
    ## The most content, in bytes, this reader inflates out of one zstd frame
    ## (1 GiB). A frame that declares more is refused by name, as a resource
    ## error, before any buffer is sized from the declaration.

func frameContentRefusal*(what: string, declared: uint64): string =
  ## The refusal of `what`, a frame that declares `declared` bytes of content,
  ## more than `MaxFrameContentSize`. It names the frame, the declared size
  ## and the limit (`ctfs-container.md` §1c: a refusal names the value).
  what & ": the frame declares " & $declared & " bytes of content, more " &
    "than this reader's frame content limit of " & $MaxFrameContentSize &
    " bytes; refused as a resource error, not decompressed"

func checkFrameContentSize*(declared: uint64,
    what: string): Result[int, string] =
  ## `declared`, the content size a frame declares (or that the container
  ## declares for it), as the length of the buffer it may be inflated into --
  ## or, when it is more than `MaxFrameContentSize`, the refusal of `what`.
  ## Call it before the buffer is sized, never after.
  if declared > MaxFrameContentSize:
    return err(frameContentRefusal(what, declared))
  ok(int(declared))
