when defined(nimPreviewSlimSystem):
  import std/[syncio, assertions, sysatomics]

{.push raises: [].}

## The live coordination page (`ctfs-container.md` §6, "In-place record
## publication: the live coordination page", byte layout version 1).
##
## A shared-memory region, one per container being written, that holds the
## container's live root state and the live copy of every word a writer
## updates in place, each under a sequence counter. Writers publish there
## first; a reader on the same machine attaches and reads consistent values
## with the memory atomics; the file receives the same words at each seal.
## Nothing in the container file depends on any of it, and no byte of the file
## changes because of it.
##
## Layout (every field a little-endian `u64` at an 8-byte-aligned offset):
##
## | Offset | Field |
## |---|---|
## | 0 | `CTLP`, then `version: u32` = 1, written last at creation, with release |
## | 8 | identity, 32 bytes |
## | 40 | capacity |
## | 48 | state: 0 creating, 1 live, 2 closed, 3 abandoned |
## | 56 | `seal_epoch` (every writer's seals) |
## | 64 | `overflowed` (mirror allocations refused) |
## | 128 + 64·w | writer slot w (0..15): pid, start time, heartbeat, `seal_epoch`, state, liveness, pid namespace, time namespace |
## | 1152 | `NextFreeBlock` |
## | 1160 + 8·f | family counter f (0..15) |
## | 1288 | `mirror_bump` |
## | 1296 | `extents_used` |
## | 4096 + 32·e | root mirror slot e: seq, Size, MapBlock, Name |
## | extents_off + 48·x | record-mirror extent x (0..255) |
## | slots_off .. capacity | mirror slots |
##
## `extents_off = 4096 + 4096 * ceil(32 * MaxRootEntries / 4096)` and
## `slots_off = extents_off + 12288`.
##
## Every procedure that publishes a value here runs the same protocol (§6,
## "Writing through the page", step 2): `seq + 1` (odd) with release, the
## payload words in the order the record kind requires, `seq + 2` (even) with
## release. A reader (§6, "Reading") loads `seq`, the payload and `seq` again,
## and accepts only when the two loads agree and are even.
##
## Two kinds of writer (§6, "How a writer's liveness is judged"). A **hosted**
## writer (the default) runs a heartbeat thread that stores the machine's
## monotonic clock (`machineMonotonicNs`) into its slot every 200 ms, and is
## dead once that heartbeat is 10 s old. An **in-guest** writer runs inside
## a process another tool records
## (the macOS recorder's injected and cooperative writers): it creates no
## thread, and after the container's creation it touches the page only with
## memory stores and clock reads inside the seals it already makes. It stores
## its heartbeat there, marks its slot `liveness = process`, and is judged
## alive by its pid and start time alone, so a guest that is quiet for
## minutes is not reaped.
##
## Time namespaces (Linux). A process reads another's start time, and its own
## `CLOCK_MONOTONIC`, shifted into its own time namespace. So a reader compares
## a slot's start time only when the slot states the reader's own time
## namespace (`+56`); for a writer in another one it applies the heartbeat
## alone (hosted) or keeps the writer alive (in-guest). The heartbeat is
## stored on the machine clock, `CLOCK_MONOTONIC` less the writer's time
## namespace's monotonic offset, which reads the same in every namespace.

import std/[widestrs, strutils]
import results
import ./sha256
import ./mutation_arms

const
  PageMagicVersion* = 0x504C5443'u64 or (1'u64 shl 32)
    ## The bytes `CTLP`, then version 1, read as one little-endian `u64`.
  PageVersion* = 1'u32
  DefaultPageCapacity* = 16 * 1024 * 1024
    ## `ctfs-container.md` §6: 16 MiB virtual by default (`CKF-3`, DR-12).
  PageStateCreating* = 0'u64
  PageStateLive* = 1'u64
  PageStateClosed* = 2'u64
  PageStateAbandoned* = 3'u64
  WriterSlotFree* = 0'u64
  WriterSlotLive* = 1'u64
  WriterSlotFinished* = 2'u64
  WriterSlotDead* = 3'u64
  PageWriterSlots* = 16
  PageFamilyCounters* = 16
  PageExtents* = 256
  HeartbeatDeadNs* = 10_000_000_000'u64
    ## A writer whose heartbeat is older than this is dead (§6, "A writer that
    ## dies"), when its slot's liveness is `heartbeat`.
  WriterLivenessHeartbeat* = 0'u64
    ## Writer slot `+40`, the slot's liveness rule (§6, "How a writer's
    ## liveness is judged"): legacy `0`, whose heartbeat uses the writer's
    ## raw monotonic clock, comparable only within one time namespace.
  WriterLivenessProcess* = 1'u64
    ## `1`: an in-guest writer, which runs no heartbeat thread; dead only when
    ## its pid no longer names a process with its start time.
  WriterLivenessMachineHeartbeat* = 2'u64
    ## Hosted writers store a machine-clock heartbeat, comparable across
    ## time namespaces.
  OffSlotLiveness* = 40
    ## The liveness word's offset inside a writer slot.
  OffSlotPidNs* = 48
    ## Writer slot `+48`, the writer's pid namespace (§6, "Claiming a writer
    ## slot"): on Linux the inode behind `/proc/self/ns/pid`; `0` (unstated)
    ## elsewhere, or when the writer cannot place itself (`currentNamespaces`).
    ## Readers and sweepers use it to decide whether the pid is comparable.
  OffSlotTimeNs* = 56
    ## Writer slot `+56`, the writer's time namespace: on Linux the inode
    ## behind `/proc/self/ns/time`, `0` on a kernel without time namespaces.
    ## The start time a process reads for a pid is in its own time namespace,
    ## so a reader and a sweeper compare start times only with writers in
    ## their own (§6, "How a writer's liveness is judged").

  OffIdentity* = 8
  OffCapacity* = 40
  OffState* = 48
  OffSealEpoch* = 56
  OffOverflowed* = 64
  OffWriters* = 128
  WriterSlotSize* = 64
  OffNextFreeBlock* = 1152
  OffFamilyCounters* = 1160
  OffMirrorBump* = 1288
  OffExtentsUsed* = 1296
  OffRootMirror* = 4096
  RootMirrorSlotSize* = 32
  ExtentSize* = 48
  ExtentTableBytes* = 12288

type MachineClock* = object
  ## The machine's monotonic clock as this process derives it (§6, "The
  ## heartbeat"): `CLOCK_MONOTONIC` less the monotonic offset of the
  ## process's own time namespace, so that it reads the same in every time
  ## namespace on the machine (the initial namespace's clock). `known` is
  ## false when the process cannot learn its offset; then the process cannot
  ## derive a machine-clock value and neither stores nor judges a heartbeat
  ## by it.
  known*: bool
  offset*: int64  ## nanoseconds the process's monotonic clock runs ahead

type
  LivePageMode* = enum
    ## How a streaming writer hosts its container's live coordination page
    ## (`ctfs-container.md` §6, "How a writer's liveness is judged").
    lpmHosted   ## the page, kept alive by a heartbeat thread (the default)
    lpmInGuest  ## the page, created with the container; no thread; after
                ## creation only memory stores and clock reads, inside the
                ## seals; liveness judged by pid and start time
    lpmFileOnly ## no page: readers follow the file alone until close

  PageIdentity* = array[32, byte]
    ## A container file's identity (§6, "Identity"), packed as 32 bytes.

  SharedPage* = enum
    ## What became of the caller's mapping of a shared memory object.
    spMapped
    spExists   ## asked for a new one, and the name is taken
    spNone     ## there is none, and the container does without a live page:
               ## its readers follow the file alone (`lpmFileOnly`)
  SharePage* = proc (context: pointer, name: cstring, create: bool,
                     base: var pointer, size: var int): SharedPage {.nimcall,
                     gcsafe, raises: [].}
    ## Maps the shared memory object `name` for reading and writing; it is a
    ## name for `shm_open` (on Android a path). `create`: a new one, `size`
    ## bytes long, which must not exist yet. Otherwise the one that exists,
    ## whole, and `size` is set. The library unmaps it. Not used on Windows,
    ## where the page is no such object.

  PageView* = object
    ## A mapped page, or a buffer laid out as one (a test's simulated page).
    base*: pointer
    len*: int

  PageTapKind* = enum
    ptWords      ## a seq-protected publication: `off` is the slot's `seq`
    ptStore      ## a plain store of one word (state, counters, extents)

  PageTap* = proc (kind: PageTapKind, off: int,
                   words: openArray[uint64]) {.closure, gcsafe, raises: [].}
    ## A test seam: called with every publication the writer makes in the
    ## page, in order, so a test can rebuild the page as of any point.

  HeartbeatCtl = object
    page: pointer
    slotOff: int
    clockOffset: int64  ## the writer's monotonic offset (`MachineClock`)
    stop: int64
    when defined(windows):
      thread: int
    else:
      thread: uint

  LivePageObj* = object
    view*: PageView
    name*: string
    identity*: PageIdentity
    rootEntries*: int
    extentsOff*: int
    slotsOff*: int
    writerSlot*: int
    tap*: PageTap
    closed*: bool
    liveness*: uint64
      ## This writer's slot liveness: `WriterLivenessMachineHeartbeat` (a
      ## heartbeat thread runs) or `WriterLivenessProcess` (in-guest, or a writer that
      ## cannot learn its monotonic offset: no reader judges its heartbeat).
    clock*: MachineClock
      ## The writer's monotonic offset, read at its slot claim: every
      ## heartbeat it stores is on the machine clock.
    hb: ptr HeartbeatCtl
    when defined(windows):
      handle: int
    else:
      owner: bool

  LivePage* = ref LivePageObj
    ## The writer's side of a page: it created the page or joined it.

  PageReader* = object
    ## The reader's side: a page attached read-only, or a test's buffer.
    view*: PageView
    name*: string
    rootEntries*: int
    extentsOff*: int
    slotsOff*: int
    when defined(windows):
      handle: int

  MirrorExtent* = object
    ## A record-mirror extent: `count` records of member entry `entry`, from
    ## record `first`, mirrored at `slotOff`, each `seq` then `words` words.
    index*: int
    entry*: uint64
    first*: uint64
    count*: uint64
    slotOff*: int
    words*: int

  SlotRead* = enum
    srNever     ## `seq` is 0: never published
    srOk        ## two equal, even `seq` loads around the payload
    srRetry     ## odd, or changed during the read

proc extentsOffset*(rootEntries: int): int =
  4096 + 4096 * ((32 * rootEntries + 4095) div 4096)

proc slotsOffset*(rootEntries: int): int =
  extentsOffset(rootEntries) + ExtentTableBytes

# ---------------------------------------------------------------------------
# Word access
# ---------------------------------------------------------------------------

proc wordPtr(v: PageView, off: int): ptr uint64 {.inline.} =
  cast[ptr uint64](cast[uint](v.base) + uint(off))

when defined(vcc) or defined(clang_cl):
  # This is a raw, cross-process mapped-page ABI, not an Atomic[T] object.
  # In particular PageReader has a read-only view: an InterlockedOr(0) "load"
  # would write to it and fault. Windows SDK accessors preserve the aligned
  # 64-bit layout and supply the architecture's acquire/release barriers.
  # https://learn.microsoft.com/windows/win32/sync/interlocked-variable-access
  proc readAcquire64(p: ptr int64): int64 {.importc: "ReadAcquire64",
    header: "<windows.h>".}
  proc readNoFence64(p: ptr int64): int64 {.importc: "ReadNoFence64",
    header: "<windows.h>".}
  proc writeRelease64(p: ptr int64, x: int64) {.importc: "WriteRelease64",
    header: "<windows.h>".}
  proc writeNoFence64(p: ptr int64, x: int64) {.importc: "WriteNoFence64",
    header: "<windows.h>".}
  proc exchangeAdd64(p: ptr int64, x: int64): int64 {.
    importc: "InterlockedExchangeAdd64", header: "<windows.h>".}
  proc compareExchange64(p: ptr int64, desired, expected: int64): int64 {.
    importc: "InterlockedCompareExchange64", header: "<windows.h>".}
  proc memoryBarrier() {.importc: "MemoryBarrier", header: "<windows.h>".}

  proc load*(v: PageView, off: int): uint64 {.inline.} =
    cast[uint64](readAcquire64(cast[ptr int64](wordPtr(v, off))))

  proc loadRelaxed*(v: PageView, off: int): uint64 {.inline.} =
    cast[uint64](readNoFence64(cast[ptr int64](wordPtr(v, off))))

  proc store*(v: PageView, off: int, x: uint64) {.inline.} =
    writeRelease64(cast[ptr int64](wordPtr(v, off)), cast[int64](x))

  proc storeRelaxed*(v: PageView, off: int, x: uint64) {.inline.} =
    writeNoFence64(cast[ptr int64](wordPtr(v, off)), cast[int64](x))

  proc fetchAdd*(v: PageView, off: int, x: uint64): uint64 {.inline.} =
    # Interlocked operations are full barriers (stronger than acq_rel).
    cast[uint64](exchangeAdd64(cast[ptr int64](wordPtr(v, off)), cast[int64](x)))

  proc casWord(v: PageView, off: int, expected, desired: uint64): bool =
    cast[uint64](compareExchange64(cast[ptr int64](wordPtr(v, off)),
      cast[int64](desired), cast[int64](expected))) == expected

  proc fenceRelease*() {.inline.} = memoryBarrier()
  proc fenceAcquire*() {.inline.} = memoryBarrier()
else:
  proc load*(v: PageView, off: int): uint64 {.inline.} =
    atomicLoadN(wordPtr(v, off), ATOMIC_ACQUIRE)

  proc loadRelaxed*(v: PageView, off: int): uint64 {.inline.} =
    atomicLoadN(wordPtr(v, off), ATOMIC_RELAXED)

  proc store*(v: PageView, off: int, x: uint64) {.inline.} =
    atomicStoreN(wordPtr(v, off), x, ATOMIC_RELEASE)

  proc storeRelaxed*(v: PageView, off: int, x: uint64) {.inline.} =
    atomicStoreN(wordPtr(v, off), x, ATOMIC_RELAXED)

  proc fetchAdd*(v: PageView, off: int, x: uint64): uint64 {.inline.} =
    atomicFetchAdd(wordPtr(v, off), x, ATOMIC_ACQ_REL)

  proc casWord(v: PageView, off: int, expected, desired: uint64): bool =
    var e = expected
    atomicCompareExchangeN(wordPtr(v, off), addr e, desired, false,
      ATOMIC_ACQ_REL, ATOMIC_RELAXED)

  proc fenceRelease*() {.inline.} = atomicThreadFence(ATOMIC_RELEASE)
  proc fenceAcquire*() {.inline.} = atomicThreadFence(ATOMIC_ACQUIRE)

# ---------------------------------------------------------------------------
# The machine's monotonic clock, process start times
# ---------------------------------------------------------------------------

when defined(windows):
  proc queryPerformanceCounter(c: ptr int64): int32 {.stdcall,
    dynlib: "kernel32", importc: "QueryPerformanceCounter".}
  proc queryPerformanceFrequency(c: ptr int64): int32 {.stdcall,
    dynlib: "kernel32", importc: "QueryPerformanceFrequency".}
  proc openProcess(access: uint32, inherit: int32, pid: uint32): int {.
    stdcall, dynlib: "kernel32", importc: "OpenProcess".}
  proc closeHandleW(h: int): int32 {.stdcall, dynlib: "kernel32",
    importc: "CloseHandle".}
  proc getExitCodeProcess(h: int, code: ptr uint32): int32 {.stdcall,
    dynlib: "kernel32", importc: "GetExitCodeProcess".}
  proc getProcessTimes(h: int, c, e, k, u: ptr uint64): int32 {.stdcall,
    dynlib: "kernel32", importc: "GetProcessTimes".}
  proc getCurrentProcessId(): uint32 {.stdcall, dynlib: "kernel32",
    importc: "GetCurrentProcessId".}
  proc sleepMs(ms: uint32) {.stdcall, dynlib: "kernel32", importc: "Sleep".}
  const
    ProcessQueryLimitedInformation = 0x1000'u32
    StillActive = 259'u32
elif defined(macosx):
  type MachTimebase {.pure.} = object
    numer, denom: uint32
  proc mach_continuous_time(): uint64 {.importc, header: "<mach/mach_time.h>".}
  proc mach_timebase_info(info: ptr MachTimebase): cint {.importc,
    header: "<mach/mach_time.h>".}
  import std/posix
  # A process's start time comes from `sysctl(KERN_PROC_PID)`, on every Apple
  # platform.  `proc_pidinfo` answers EPERM for another user's process, which
  # would judge a live writer that joined under `sudo` dead, and the iOS SDKs
  # ship no `<libproc.h>` at all.  `sysctl` reads any user's process, so a
  # writer records the same `sec*1e6+usec+1` that a reader of any user reads.
  # iOS builds use `--os:macosx -d:ios`, so this arm covers them too.  The
  # struct layouts come from the SDK headers.
  type
    ExternProc {.importc: "struct extern_proc", header: "<sys/proc.h>",
                 bycopy.} = object
      p_starttime {.importc: "p_starttime".}: Timeval
      p_stat {.importc: "p_stat".}: cchar
    KinfoProc {.importc: "struct kinfo_proc", header: "<sys/sysctl.h>",
                bycopy.} = object
      kp_proc {.importc: "kp_proc".}: ExternProc
  var CTL_KERN {.importc, header: "<sys/sysctl.h>".}: cint
  var KERN_PROC {.importc, header: "<sys/sysctl.h>".}: cint
  var KERN_PROC_PID {.importc, header: "<sys/sysctl.h>".}: cint
  var SZOMB {.importc, header: "<sys/proc.h>".}: cint
  proc c_sysctl(name: ptr cint, namelen: cuint, oldp: pointer,
                oldlenp: ptr csize_t, newp: pointer, newlen: csize_t): cint
    {.importc: "sysctl", header: "<sys/sysctl.h>".}
else:
  import std/posix

when defined(macosx):
  var machNumer, machDenom: uint32

proc monotonicNs*(): uint64 {.stackTrace: off.} =
  ## Nanoseconds of the monotonic clock as this process reads it. On Linux
  ## that is `CLOCK_MONOTONIC` in the process's own time namespace, which a
  ## monotonic offset may shift; the heartbeat is stored on the machine clock
  ## instead (`machineMonotonicNs`, §6, "The heartbeat").
  when defined(windows):
    var c, f: int64
    discard queryPerformanceCounter(addr c)
    discard queryPerformanceFrequency(addr f)
    if f <= 0: return 0
    uint64(c div f) * 1_000_000_000'u64 +
      uint64(c mod f) * 1_000_000_000'u64 div uint64(f)
  elif defined(macosx):
    # The timebase is read once and kept: an in-guest writer's first clock
    # read is its slot claim, at the container's creation, so a seal's
    # heartbeat store calls no kernel trap (mach_continuous_time reads the
    # commpage).
    var numer = atomicLoadN(addr machNumer, ATOMIC_RELAXED)
    var denom = atomicLoadN(addr machDenom, ATOMIC_RELAXED)
    if denom == 0:
      var tb: MachTimebase
      if mach_timebase_info(addr tb) == 0 and tb.denom != 0:
        numer = tb.numer
        denom = tb.denom
        atomicStoreN(addr machNumer, numer, ATOMIC_RELAXED)
        atomicStoreN(addr machDenom, denom, ATOMIC_RELAXED)
    let t = mach_continuous_time()
    if denom == 0: t else: t div uint64(denom) * uint64(numer)
  else:
    var ts: Timespec
    discard clock_gettime(CLOCK_MONOTONIC, ts)
    uint64(ts.tv_sec) * 1_000_000_000'u64 + uint64(ts.tv_nsec)

proc currentPid*(): uint64 =
  when defined(windows): uint64(getCurrentProcessId())
  else: uint64(getpid())

proc processStartTime*(pid: uint64): uint64 =
  ## The operating system's creation time of process `pid`, or 0 when no live
  ## process has that pid (§6: "The process start time is the operating
  ## system's creation time for the pid"). A zombie counts as gone.
  when defined(windows):
    let h = openProcess(ProcessQueryLimitedInformation, 0, uint32(pid))
    if h == 0: return 0
    var code: uint32
    var c, e, k, u: uint64
    let okCode = getExitCodeProcess(h, addr code)
    let okTimes = getProcessTimes(h, addr c, addr e, addr k, addr u)
    discard closeHandleW(h)
    if okCode == 0 or okTimes == 0 or code != StillActive: return 0
    c
  elif defined(macosx):
    # A pid that names no process answers with an empty buffer, not an error.
    var mib = [CTL_KERN, KERN_PROC, KERN_PROC_PID, cint(pid)]
    var info: KinfoProc
    var size = csize_t(sizeof(KinfoProc))
    if c_sysctl(addr mib[0], cuint(mib.len), addr info, addr size, nil, 0) != 0 or
        size != csize_t(sizeof(KinfoProc)):
      return 0
    if cint(info.kp_proc.p_stat) == SZOMB: return 0
    let tv = info.kp_proc.p_starttime
    uint64(tv.tv_sec) * 1_000_000'u64 + uint64(tv.tv_usec) + 1
  else:
    var f: File
    try:
      if not open(f, "/proc/" & $pid & "/stat", fmRead): return 0
    except IOError, OSError:
      return 0
    var s = ""
    try:
      s = f.readAll()
    except IOError, OSError:
      discard
    try: close(f) except IOError: discard
    var close = -1
    for i in countdown(s.len - 1, 0):
      if s[i] == ')':
        close = i
        break
    if close < 0: return 0
    var fields: seq[string]
    var cur = ""
    for ch in s[close + 1 .. ^1]:
      if ch in {' ', '\n', '\t'}:
        if cur.len > 0:
          fields.add cur
          cur = ""
      else:
        cur.add ch
    if cur.len > 0: fields.add cur
    if fields.len < 20 or fields[0] == "Z": return 0
    var v = 0'u64
    for ch in fields[19]:
      if ch notin {'0'..'9'}: return 0
      v = v * 10 + uint64(ord(ch) - ord('0'))
    v + 1

type SlotNamespaces* = object
  ## The namespaces a writer slot states (§6, "Claiming a writer slot"): the
  ## ones in which its pid and start time mean something. `pid == 0` is
  ## "unstated": such a slot is never judged by a sweeper.
  pid*: uint64   ## slot `+48`
  time*: uint64  ## slot `+56`

proc currentNamespaces*(): SlotNamespaces =
  ## This process's namespaces, as a writer slot states them and as a sweeper
  ## compares them. On Linux: the inode numbers behind `/proc/self/ns/pid` and
  ## `/proc/self/ns/time` (`time` is `0` on a kernel without time
  ## namespaces). `pid` is `0`, and so the whole answer unstated:
  ##
  ## - on every other platform;
  ## - when either cannot be read;
  ## - when `/proc` is not a /proc of this process's pid namespace (its
  ##   `/proc/self` does not name `getpid()`): a process in a child pid
  ##   namespace that still sees its parent's /proc reads another process's
  ##   start time for its own pid, so its pid and start time prove nothing to
  ##   anyone.
  ##
  ## It is read anew on every call, never cached: a child created into a new
  ## pid namespace (`clone(CLONE_NEWPID)`, or `fork` after
  ## `unshare(CLONE_NEWPID)`) would inherit a cached answer that names its
  ## parent's namespace.
  when defined(linux):
    var link: array[32, char]
    let n = readlink("/proc/self", cast[cstring](addr link[0]), link.len)
    if n <= 0 or n >= link.len: return
    var self = newString(n)
    copyMem(addr self[0], addr link[0], n)
    if self != $getpid(): return
    var st: Stat
    if stat("/proc/self/ns/pid", st) != 0: return
    let pidNs = uint64(st.st_ino)
    var timeNs = 0'u64
    if stat("/proc/self/ns/time", st) == 0:
      timeNs = uint64(st.st_ino)
    elif errno != ENOENT:
      return
    SlotNamespaces(pid: pidNs, time: timeNs)
  else:
    SlotNamespaces()

proc currentMachineClock*(): MachineClock =
  ## This process's monotonic offset, read anew on every call (never cached:
  ## a child forked into a new time namespace would inherit a cached answer).
  ## On Linux it is the `monotonic` line of `/proc/self/timens_offsets`
  ## (https://man7.org/linux/man-pages/man7/time_namespaces.7.html). That file
  ## shows the namespace the process's CHILDREN get, so it is the process's
  ## own only when `/proc/self/ns/time` and `/proc/self/ns/time_for_children`
  ## are the same namespace; after `unshare(CLONE_NEWTIME)` they differ and
  ## the offset is unknown. It is unknown too when `/proc` is not this
  ## process's (`currentNamespaces` unstated). A kernel without time
  ## namespaces has no `/proc/self/ns/time`: offset 0. Elsewhere: offset 0.
  when defined(linux):
    if mutated("heartbeat-raw-clock"):
      return MachineClock(known: true)
    if currentNamespaces().pid == 0: return
    var own, children: Stat
    if stat("/proc/self/ns/time", own) != 0:
      if errno == ENOENT: return MachineClock(known: true)
      return
    if stat("/proc/self/ns/time_for_children", children) != 0 or
        own.st_ino != children.st_ino:
      return
    var text = ""
    try:
      text = readFile("/proc/self/timens_offsets")
    except IOError, OSError:
      return
    for line in text.splitLines():
      let parts = line.splitWhitespace()
      if parts.len == 3 and parts[0] == "monotonic":
        try:
          let secs = parseBiggestInt(parts[1])
          let nsecs = parseBiggestInt(parts[2])
          return MachineClock(known: true,
            offset: int64(secs) * 1_000_000_000'i64 + int64(nsecs))
        except ValueError:
          return
    MachineClock()
  else:
    MachineClock(known: true)

proc nowOn*(c: MachineClock): uint64 {.inline, stackTrace: off.} =
  ## The machine clock now, for a process whose offset is `c` (only
  ## arithmetic after the clock read: an in-guest seal calls it).
  uint64(int64(monotonicNs()) - c.offset)

proc machineMonotonicNs*(): tuple[known: bool, ns: uint64] =
  ## The machine clock now, as this process reads it; `known` as in
  ## `MachineClock`.
  let c = currentMachineClock()
  (c.known, if c.known: c.nowOn() else: 0'u64)

# ---------------------------------------------------------------------------
# Identity and name
# ---------------------------------------------------------------------------

when defined(windows):
  proc getFileInformationByHandleEx(h: int, cls: int32, info: pointer,
                                    size: uint32): int32 {.stdcall,
    dynlib: "kernel32", importc: "GetFileInformationByHandleEx".}
  const FileIdInfoClass = 18'i32
elif defined(macosx):
  proc c_fstat(fd: cint, buf: pointer): cint {.importc: "fstat",
    header: "<sys/stat.h>".}
else:
  proc c_syscall(n: clong): clong {.importc: "syscall", varargs,
    header: "<unistd.h>".}
  when defined(amd64):
    const SysStatx = 332
  elif defined(arm64):
    const SysStatx = 291
  else:
    const SysStatx = -1

proc putU64(id: var PageIdentity, at: int, v: uint64) =
  for i in 0 ..< 8: id[at + i] = byte((v shr (8 * i)) and 0xff)

proc fileIdentity*(handle: FileHandle): Result[PageIdentity, string] =
  ## The identity of an open container file (§6, "Identity"):
  ## Windows `VolumeSerialNumber` as `u64`, the 16-byte `FileId`, 8 zero bytes;
  ## Linux `st_dev`, `st_ino`, `stx_btime.tv_sec`, `stx_btime.tv_nsec` as `u32`
  ## and 4 zero bytes (the birth time is zero where `statx` does not report
  ## it); macOS `st_dev`, `st_ino` and `st_birthtimespec`, packed like Linux's.
  var id: PageIdentity
  when defined(windows):
    var info: array[24, byte]
    let h = handle
    if getFileInformationByHandleEx(h, FileIdInfoClass, addr info[0],
        uint32(info.len)) == 0:
      return err("GetFileInformationByHandleEx(FileIdInfo) failed")
    for i in 0 ..< 24: id[i] = info[i]
  elif defined(macosx):
    var st: array[144, byte]
    if c_fstat(handle, addr st[0]) != 0:
      return err("fstat failed")
    var dev: int32
    var ino, bsec, bnsec: uint64
    copyMem(addr dev, addr st[0], 4)
    copyMem(addr ino, addr st[8], 8)
    copyMem(addr bsec, addr st[80], 8)
    copyMem(addr bnsec, addr st[88], 8)
    id.putU64(0, uint64(cast[uint32](dev)))
    id.putU64(8, ino)
    id.putU64(16, bsec)
    id.putU64(24, bnsec and 0xFFFF_FFFF'u64)
  else:
    var st: Stat
    if fstat(handle, st) != 0:
      return err("fstat failed")
    id.putU64(0, uint64(st.st_dev))
    id.putU64(8, uint64(st.st_ino))
    when SysStatx > 0:
      var sx: array[256, byte]
      let empty: cstring = ""
      let rc = c_syscall(clong(SysStatx), cint(handle), empty,
        cint(0x1000), cuint(0x800), addr sx[0])
      if rc == 0:
        var mask: uint32
        copyMem(addr mask, addr sx[0], 4)
        if (mask and 0x800'u32) != 0:
          var sec: int64
          var nsec: uint32
          copyMem(addr sec, addr sx[80], 8)
          copyMem(addr nsec, addr sx[88], 4)
          id.putU64(16, cast[uint64](sec))
          id.putU64(24, uint64(nsec))
  ok(id)

proc fileIdentity*(f: File): Result[PageIdentity, string] =
  ## The same for an open `File`.
  when defined(windows): fileIdentity(FileHandle(getOsFileHandle(f)))
  else: fileIdentity(getFileHandle(f))

proc pageName*(id: PageIdentity): string =
  ## `ctfs.` and the first 24 lowercase hexadecimal digits of SHA-256 over the
  ## identity's bytes.
  "ctfs." & toHexLower(sha256(id))[0 ..< 24]

# ---------------------------------------------------------------------------
# Shared memory
# ---------------------------------------------------------------------------

when defined(windows):
  proc createFileMappingW(h: int, attrs: pointer, protect: uint32,
                          sizeHigh, sizeLow: uint32, name: WideCString): int {.
    stdcall, dynlib: "kernel32", importc: "CreateFileMappingW".}
  proc openFileMappingW(access: uint32, inherit: int32, name: WideCString): int {.
    stdcall, dynlib: "kernel32", importc: "OpenFileMappingW".}
  proc mapViewOfFile(h: int, access: uint32, offHigh, offLow: uint32,
                     n: uint): pointer {.stdcall, dynlib: "kernel32",
    importc: "MapViewOfFile".}
  proc unmapViewOfFile(p: pointer): int32 {.stdcall, dynlib: "kernel32",
    importc: "UnmapViewOfFile".}
  proc getLastErrorW(): uint32 {.stdcall, dynlib: "kernel32",
    importc: "GetLastError".}
  type MemoryBasicInformation {.pure.} = object
    baseAddress: pointer
    allocationBase: pointer
    allocationProtect: uint32
    partitionId: uint16
    regionSize: uint
    state: uint32
    protect: uint32
    typ: uint32
  proc virtualQuery(p: pointer, info: ptr MemoryBasicInformation,
                    n: uint): uint {.stdcall, dynlib: "kernel32",
    importc: "VirtualQuery".}
  const
    PageReadWrite = 0x04'u32
    FileMapAllAccess = 0x000F001F'u32
    FileMapRead = 0x0004'u32
    ErrorAlreadyExists = 183'u32
    InvalidHandleValue = -1

  proc sectionName(name: string): string = "Local\\" & name
elif defined(android):
  # Android's bionic has no POSIX shared memory: shm_open and shm_unlink are
  # not declared, and the cooperative recorder's Android build failed to
  # compile here. A named region is a file in a directory both sides reach
  # (CT_SHM_DIR, else TMPDIR, else /data/local/tmp), mapped as shm_open's would
  # be; shmPath gives its full path, so open/unlink stand in for
  # shm_open/shm_unlink.
  proc c_getenv(name: cstring): cstring {.importc: "getenv", header: "<stdlib.h>".}
  proc shmDir(): string =
    for v in ["CT_SHM_DIR", "TMPDIR"]:
      let d = c_getenv(cstring(v))
      if d != nil and d[0] != '\0':
        return $d
    "/data/local/tmp"
  proc shmPath(name: string): string = shmDir() & "/ctfs-shm-" & name
  proc shm_open(name: cstring, oflag: cint, mode: Mode): cint =
    posix.open(name, oflag, mode)
  proc shm_unlink(name: cstring): cint = posix.unlink(name)
else:
  proc shm_open(name: cstring, oflag: cint, mode: Mode): cint {.importc,
    header: "<sys/mman.h>".}
  proc shm_unlink(name: cstring): cint {.importc, header: "<sys/mman.h>".}
  proc shmPath(name: string): string = "/" & name

type ShmOpen = enum soCreated, soExists, soFailed, soNone

proc shmCreate(name: string, capacity: int, view: var PageView,
               handle: var int, why: var string): ShmOpen =
  when defined(windows):
    let w = newWideCString(sectionName(name))
    let h = createFileMappingW(InvalidHandleValue, nil, PageReadWrite,
      uint32(uint64(capacity) shr 32), uint32(uint64(capacity) and 0xFFFF_FFFF'u64), w)
    if h == 0:
      why = "CreateFileMappingW failed: error " & $getLastErrorW()
      return soFailed
    if getLastErrorW() == ErrorAlreadyExists:
      discard closeHandleW(h)
      return soExists
    let p = mapViewOfFile(h, FileMapAllAccess, 0, 0, uint(capacity))
    if p == nil:
      why = "MapViewOfFile failed: error " & $getLastErrorW()
      discard closeHandleW(h)
      return soFailed
    view = PageView(base: p, len: capacity)
    handle = h
    soCreated
  else:
    let fd = shm_open(cstring(shmPath(name)), O_CREAT or O_EXCL or O_RDWR,
      Mode(0o600))
    if fd < 0:
      if errno == EEXIST: return soExists
      why = "shm_open failed: errno " & $errno
      return soFailed
    if ftruncate(fd, Off(capacity)) != 0:
      why = "ftruncate failed: errno " & $errno
      discard close(fd)
      discard shm_unlink(cstring(shmPath(name)))
      return soFailed
    let p = mmap(nil, capacity, PROT_READ or PROT_WRITE, MAP_SHARED, fd, 0)
    discard close(fd)
    if p == MAP_FAILED:
      why = "mmap failed: errno " & $errno
      discard shm_unlink(cstring(shmPath(name)))
      return soFailed
    view = PageView(base: p, len: capacity)
    handle = 0
    soCreated

proc shmOpen(name: string, write: bool, view: var PageView,
             handle: var int): bool =
  ## Open an existing page object; false when there is none (or no access).
  when defined(windows):
    let acc = if write: FileMapAllAccess else: FileMapRead
    let h = openFileMappingW(acc, 0, newWideCString(sectionName(name)))
    if h == 0: return false
    let p = mapViewOfFile(h, acc, 0, 0, 0)
    if p == nil:
      discard closeHandleW(h)
      return false
    var mbi: MemoryBasicInformation
    if virtualQuery(p, addr mbi, uint(sizeof(mbi))) == 0:
      discard unmapViewOfFile(p)
      discard closeHandleW(h)
      return false
    view = PageView(base: p, len: int(mbi.regionSize))
    handle = h
    true
  else:
    let fd = shm_open(cstring(shmPath(name)),
      if write: O_RDWR else: O_RDONLY, Mode(0))
    if fd < 0: return false
    var st: Stat
    if fstat(fd, st) != 0 or int(st.st_size) < 4096:
      discard close(fd)
      return false
    let len = int(st.st_size)
    let prot = if write: PROT_READ or PROT_WRITE else: PROT_READ
    let p = mmap(nil, len, prot, MAP_SHARED, fd, 0)
    discard close(fd)
    if p == MAP_FAILED: return false
    view = PageView(base: p, len: len)
    handle = 0
    true

proc shmUnmap(view: var PageView, handle: int) =
  if view.base == nil: return
  when defined(windows):
    discard unmapViewOfFile(view.base)
    if handle != 0: discard closeHandleW(handle)
  else:
    discard munmap(view.base, view.len)
  view.base = nil
  view.len = 0

proc shmUnlink(name: string) =
  ## Remove the name (POSIX); on Windows the section goes with its last handle.
  when not defined(windows):
    discard shm_unlink(cstring(shmPath(name)))

proc pageObjectExists*(name: string): bool =
  ## True when a page object of this name can be opened for reading.
  var v: PageView
  var h: int
  if shmOpen(name, false, v, h):
    shmUnmap(v, h)
    return true
  false

# ---------------------------------------------------------------------------
# Reading (shared by the writer's own checks and by readers)
# ---------------------------------------------------------------------------

proc readSlot*(v: PageView, seqOff: int, words: var openArray[uint64]): SlotRead =
  ## One attempt of §6's read: `seq` as `s1` (0: never published; odd:
  ## retry), the payload, `seq` as `s2`; the payload is accepted only when
  ## `s2 == s1`.
  let s1 = v.load(seqOff)
  if s1 == 0: return srNever
  if (s1 and 1) == 1: return srRetry
  for i in 0 ..< words.len:
    words[i] = v.loadRelaxed(seqOff + 8 + 8 * i)
  fenceAcquire()
  let s2 = v.loadRelaxed(seqOff)
  if s2 == s1: srOk else: srRetry

proc readSlotSkippingSecondSeq*(v: PageView, seqOff: int,
                                words: var openArray[uint64]): SlotRead =
  ## The unprotected reader of the `test_live_page_torn` mutation arm: it
  ## skips the second `seq` load, so it can accept a payload torn by a writer
  ## that is between its odd and even stores. Never used by a reader.
  let s1 = v.load(seqOff)
  if s1 == 0: return srNever
  if (s1 and 1) == 1: return srRetry
  for i in 0 ..< words.len:
    words[i] = v.loadRelaxed(seqOff + 8 + 8 * i)
  srOk

proc readSlotIgnoringSeq*(v: PageView, seqOff: int,
                          words: var openArray[uint64]): SlotRead =
  ## The no-seq control of `test_live_page_torn`: it loads no `seq` word at
  ## all, so it accepts whatever bytes the payload holds, including those of
  ## a writer that is between its odd and even stores. It shows that the
  ## hostile injector really tears the payload. Never used by a reader.
  for i in 0 ..< words.len:
    words[i] = v.loadRelaxed(seqOff + 8 + 8 * i)
  srOk

proc identityOf(v: PageView): PageIdentity =
  for i in 0 ..< 4:
    let w = v.loadRelaxed(OffIdentity + 8 * i)
    for j in 0 ..< 8: result[8 * i + j] = byte((w shr (8 * j)) and 0xff)

proc writerAlive*(v: PageView, slot: int, nowNs: uint64,
                  own = currentNamespaces(),
                  clockKnown = currentMachineClock().known): bool =
  ## Writer slot `slot` is live (§6, "How a writer's liveness is judged"),
  ## for a reader in the namespaces `own` whose machine clock reads `nowNs`
  ## (`clockKnown` false: the reader cannot place its clock). The slot must
  ## be claimed, and:
  ##
  ## - when it states the reader's own pid and time namespaces (`+48`, `+56`), its pid names
  ##   a process with its recorded start time. A slot in another time
  ##   namespace recorded its start time on another clock (Linux shifts the
  ##   start time it reports into the reader's time namespace), so it is not
  ##   compared;
  ## - for a machine-heartbeat slot, its heartbeat (on the machine clock)
  ##   is younger than 10 seconds, when the reader knows its clock. A slot of
  ##   process liveness (an in-guest writer) has no heartbeat requirement, so
  ##   one in another time namespace is kept alive. Legacy heartbeat slots
  ##   use their writer's local clock, compared only in that time namespace;
  ##   a reader that cannot place it keeps the writer alive.
  let b = OffWriters + slot * WriterSlotSize
  if v.load(b + 32) != WriterSlotLive: return false
  let pid = v.loadRelaxed(b)
  let start = v.loadRelaxed(b + 8)
  let liveness = v.loadRelaxed(b + OffSlotLiveness)
  let timeNs = v.loadRelaxed(b + OffSlotTimeNs)
  let hb = v.load(b + 16)
  if start == 0: return false
  let comparable =
    when defined(linux):
      own.pid != 0 and v.loadRelaxed(b + OffSlotPidNs) == own.pid and
        timeNs == own.time
    else:
      true
  if comparable or mutated("timens-start-time-compared"):
    if processStartTime(pid) != start: return false
  if liveness == WriterLivenessProcess: return true
  if not clockKnown: return true
  var machineHb = hb
  if liveness == WriterLivenessHeartbeat:
    # Existing pages used the writer's raw CLOCK_MONOTONIC. Only a reader
    # in that time namespace knows how to put that value on the machine
    # clock. A cross-namespace reader keeps it instead of inventing an age.
    when defined(linux):
      if own.pid == 0 or v.loadRelaxed(b + OffSlotPidNs) == 0 or
          timeNs != own.time:
        return true
    let c = currentMachineClock()
    if not c.known: return true
    machineHb = uint64(int64(hb) - c.offset)
  elif liveness != WriterLivenessMachineHeartbeat:
    return true  # A future liveness rule cannot prove death to this reader.
  nowNs < machineHb or nowNs - machineHb < HeartbeatDeadNs

proc liveWritersAt*(v: PageView, nowNs: uint64,
                    own = currentNamespaces(),
                    clockKnown = currentMachineClock().known): seq[int] =
  ## The live writer slots as judged at machine clock value `nowNs` (a test
  ## passes a time past the heartbeat's limit).
  for i in 0 ..< PageWriterSlots:
    if writerAlive(v, i, nowNs, own, clockKnown): result.add i

proc liveWriters*(v: PageView): seq[int] =
  let clock = machineMonotonicNs()
  liveWritersAt(v, clock.ns, currentNamespaces(), clock.known)

# ---------------------------------------------------------------------------
# The writer's side
# ---------------------------------------------------------------------------

proc tapStore(p: LivePage, off: int, x: uint64) =
  p.view.store(off, x)
  if p.tap != nil: p.tap(ptStore, off, [x])

proc publishWords*(p: LivePage, seqOff: int, words: openArray[uint64]) =
  ## Publish one in-place value under the slot's sequence counter (§6,
  ## "Writing through the page", step 2): `seq` odd with release, the payload
  ## in the order given, `seq` even with release.
  let s = p.view.loadRelaxed(seqOff)
  p.view.storeRelaxed(seqOff, s + 1)
  fenceRelease()
  for i in 0 ..< words.len:
    p.view.storeRelaxed(seqOff + 8 + 8 * i, words[i])
  p.view.store(seqOff, s + 2)
  if p.tap != nil: p.tap(ptWords, seqOff, words)

proc publishWordsOrdered*(p: LivePage, seqOff: int, words: openArray[uint64],
                          order: openArray[int]) =
  ## As `publishWords`, the payload words stored in `order` (indices into
  ## `words`): the store order a record kind requires (for a stream
  ## reference, `MapBlock` before `Size`), which is what makes a prefix of a
  ## dead writer's stores a valid record (§6, "the crash rule").
  let s = p.view.loadRelaxed(seqOff)
  p.view.storeRelaxed(seqOff, s + 1)
  fenceRelease()
  for i in order:
    p.view.storeRelaxed(seqOff + 8 + 8 * i, words[i])
  p.view.store(seqOff, s + 2)
  if p.tap != nil: p.tap(ptWords, seqOff, words)

proc heartbeat*(p: LivePage) =
  if p == nil or p.closed: return
  p.view.store(OffWriters + p.writerSlot * WriterSlotSize + 16, p.clock.nowOn())

proc publishRoot*(p: LivePage, entry: int, size, mapBlock, name: uint64) =
  ## The root mirror of entry `entry`: `seq` odd, then `Name`, `MapBlock` and
  ## `Size` in that order, then `seq` even (§6, "The root mirror").
  if p == nil or p.closed or entry >= p.rootEntries: return
  let off = OffRootMirror + RootMirrorSlotSize * entry
  let s = p.view.loadRelaxed(off)
  p.view.storeRelaxed(off, s + 1)
  fenceRelease()
  p.view.storeRelaxed(off + 24, name)
  p.view.storeRelaxed(off + 16, mapBlock)
  p.view.storeRelaxed(off + 8, size)
  p.view.store(off, s + 2)
  if p.tap != nil: p.tap(ptWords, off, [size, mapBlock, name])

proc allocExtent*(p: LivePage, entry: uint64, first, count: uint64,
                  words: int): Result[MirrorExtent, void] =
  ## Claim a record-mirror extent: a fetch-add on `extents_used` and on
  ## `mirror_bump`. Either one past its end is an overflow: `overflowed` is
  ## incremented, and the records are followed in the file only.
  let idx = int(p.view.fetchAdd(OffExtentsUsed, 1))
  let need = uint64(8 + 8 * words) * count
  let slotOff = int(p.view.fetchAdd(OffMirrorBump, need))
  if idx >= PageExtents or slotOff + int(need) > p.view.len:
    discard p.view.fetchAdd(OffOverflowed, 1)
    if p.tap != nil: p.tap(ptStore, OffOverflowed, [p.view.load(OffOverflowed)])
    return err()
  let e = p.extentsOff + ExtentSize * idx
  p.view.storeRelaxed(e, entry)
  p.view.storeRelaxed(e + 8, first)
  p.view.storeRelaxed(e + 16, count)
  p.view.storeRelaxed(e + 24, uint64(slotOff))
  p.view.store(e + 32, uint64(words))
  if p.tap != nil:
    p.tap(ptStore, e, [entry])
    p.tap(ptStore, e + 8, [first])
    p.tap(ptStore, e + 16, [count])
    p.tap(ptStore, e + 24, [uint64(slotOff)])
    p.tap(ptStore, e + 32, [uint64(words)])
  ok(MirrorExtent(index: idx, entry: entry, first: first, count: count,
                  slotOff: slotOff, words: words))

proc slotOffset*(x: MirrorExtent, rec: uint64): int =
  x.slotOff + int(rec - x.first) * (8 + 8 * x.words)

proc publishRecord*(p: LivePage, x: MirrorExtent, rec: uint64,
                    words: openArray[uint64]) =
  if p == nil or p.closed: return
  p.publishWords(x.slotOffset(rec), words)

proc sealDone*(p: LivePage) =
  ## §6 step 4: the writer's `seal_epoch`, then the page's; then the
  ## heartbeat, the only place an in-guest writer stores it.
  if p == nil or p.closed: return
  let w = OffWriters + p.writerSlot * WriterSlotSize
  discard p.view.fetchAdd(w + 24, 1)
  discard p.view.fetchAdd(OffSealEpoch, 1)
  p.view.store(w + 16, p.clock.nowOn())
  if p.tap != nil:
    p.tap(ptStore, w + 24, [p.view.load(w + 24)])
    p.tap(ptStore, OffSealEpoch, [p.view.load(OffSealEpoch)])

proc writerSealEpoch*(p: LivePage): uint64 =
  if p == nil: return 0
  p.view.load(OffWriters + p.writerSlot * WriterSlotSize + 24)

proc nextFreeBlockWord*(p: LivePage): uint64 = p.view.load(OffNextFreeBlock)

proc setNextFreeBlock*(p: LivePage, n: uint64) =
  if p == nil or p.closed: return
  p.tapStore(OffNextFreeBlock, n)

# The heartbeat thread: a native thread that touches no Nim-managed memory,
# so it is safe under every memory manager a consumer builds with. On POSIX
# it blocks every signal (see `startHeartbeat`); Windows delivers no signal to
# an arbitrary thread (a console control handler runs on a thread of its
# own), so there is nothing to block there.

when defined(windows):
  proc createThreadW(attrs: pointer, stack: uint, start: pointer, arg: pointer,
                     flags: uint32, tid: ptr uint32): int {.stdcall,
    dynlib: "kernel32", importc: "CreateThread".}
  proc waitForSingleObject(h: int, ms: uint32): uint32 {.stdcall,
    dynlib: "kernel32", importc: "WaitForSingleObject".}

  proc heartbeatMain(arg: pointer): uint32 {.stdcall, stackTrace: off,
      gcsafe.} =
    let ctl = cast[ptr HeartbeatCtl](arg)
    while PageView(base: addr ctl.stop, len: 8).load(0) == 0:
      PageView(base: ctl.page).store(ctl.slotOff,
        uint64(int64(monotonicNs()) - ctl.clockOffset))
      sleepMs(200)
    0
else:
  proc heartbeatMain(arg: pointer): pointer {.noconv, stackTrace: off,
      gcsafe.} =
    let ctl = cast[ptr HeartbeatCtl](arg)
    while PageView(base: addr ctl.stop, len: 8).load(0) == 0:
      PageView(base: ctl.page).store(ctl.slotOff,
        uint64(int64(monotonicNs()) - ctl.clockOffset))
      var ts = Timespec(tv_sec: posix.Time(0), tv_nsec: 200_000_000)
      var rem: Timespec
      discard nanosleep(ts, rem)
    nil

proc startHeartbeat(p: LivePage) =
  let ctl = cast[ptr HeartbeatCtl](allocShared0(sizeof(HeartbeatCtl)))
  ctl.page = p.view.base
  ctl.slotOff = OffWriters + p.writerSlot * WriterSlotSize + 16
  ctl.clockOffset = p.clock.offset
  when defined(windows):
    ctl.thread = createThreadW(nil, 0, cast[pointer](heartbeatMain),
      cast[pointer](ctl), 0, nil)
    if ctl.thread == 0:
      deallocShared(ctl)
      return
  else:
    # The heartbeat thread runs inside a host process (php-fpm, a Ruby or
    # Python interpreter, ...) that owns its signal handling. A
    # process-directed signal is delivered to any one thread that does not
    # block it (`signal(7)`, "Signal mask and pending signals":
    # https://man7.org/linux/man-pages/man7/signal.7.html), so a thread that
    # blocks nothing can receive the host's SIGTERM or SIGQUIT, and the
    # host's handler then runs on it while another thread may be closing the
    # container. The heartbeat thread handles no signal, so it blocks them
    # all. A new thread inherits its creator's mask (`pthread_sigmask(3)`:
    # https://man7.org/linux/man-pages/man3/pthread_sigmask.3.html), so the
    # creating thread blocks every signal around `pthread_create` and then
    # restores its own mask, on every path. SIGKILL and SIGSTOP cannot be
    # blocked and are left out silently; a synchronous fault (SIGSEGV, ...)
    # raised by the thread itself still terminates the process.
    var all, old: Sigset
    if sigfillset(all) != 0 or pthread_sigmask(SIG_SETMASK, all, old) != 0:
      # Without a blocked mask the thread would take the host's signals:
      # start none, as when `pthread_create` fails.
      deallocShared(ctl)
      return
    var t: Pthread
    let created = pthread_create(addr t, nil, heartbeatMain,
                                 cast[pointer](ctl))
    # Restoring the mask this thread had a moment ago cannot fail: SIG_SETMASK
    # is valid and `old` was filled by the call above.
    discard pthread_sigmask(SIG_SETMASK, old, all)
    if created != 0:
      deallocShared(ctl)
      return
    ctl.thread = cast[uint](t)
  p.hb = ctl

proc stopHeartbeat(p: LivePage) =
  let ctl = p.hb
  if ctl == nil: return
  PageView(base: addr ctl.stop, len: 8).store(0, 1)
  when defined(windows):
    discard waitForSingleObject(ctl.thread, 0xFFFF_FFFF'u32)
    discard closeHandleW(ctl.thread)
  else:
    discard pthread_join(cast[Pthread](ctl.thread), nil)
  deallocShared(ctl)
  p.hb = nil

proc claimWriterSlot(p: LivePage): Result[int, string] =
  ## A compare-exchange of a slot's state from 0 to 1, tried on slots 0 to 15
  ## in order (a bounded scan), then the slot's liveness, namespaces, pid,
  ## start time and heartbeat, the heartbeat stored with release. A slot is
  ## never reused within a page's life. A sweeper that sees the slot `live`
  ## before its pid namespace is stored reads `0` there and keeps the page.
  ##
  ## The heartbeat is on the machine clock (`currentMachineClock`, read here,
  ## at each claim). A writer that cannot learn its monotonic offset marks its
  ## slot `process`: no reader can judge a heartbeat it would store, so it is
  ## judged by its pid and start time alone, as an in-guest writer is.
  let pid = currentPid()
  let ns = currentNamespaces()
  p.clock = currentMachineClock()
  if not p.clock.known:
    p.liveness = WriterLivenessProcess
  for i in 0 ..< PageWriterSlots:
    let b = OffWriters + i * WriterSlotSize
    if p.view.casWord(b + 32, WriterSlotFree, WriterSlotLive):
      p.view.storeRelaxed(b + OffSlotLiveness, p.liveness)
      p.view.storeRelaxed(b + OffSlotTimeNs, ns.time)
      p.view.storeRelaxed(b + OffSlotPidNs, ns.pid)
      p.view.storeRelaxed(b, pid)
      p.view.storeRelaxed(b + 8, processStartTime(pid))
      p.view.store(b + 16, p.clock.nowOn())
      return ok(i)
  err("live coordination page " & p.name & ": all " & $PageWriterSlots &
    " writer slots are taken (a page has 16, so at most 15 producer " &
    "processes beside the coordinator)")

proc closeLivePage*(p: LivePage) {.gcsafe.}
  ## `createLivePage` calls this before its body below. State the effect here
  ## so that the writer's inferred GC-safety does not depend on declaration
  ## order; Nim still checks the implementation against it.

proc slotLiveness(mode: LivePageMode): uint64 =
  ## The arm `inguest-heartbeat-liveness` marks an in-guest slot with the
  ## heartbeat rule, which `test_live_page_in_guest` must catch: a quiet
  ## guest is then judged dead and its page reaped.
  if mode == lpmInGuest and not mutated("inguest-heartbeat-liveness"):
    WriterLivenessProcess
  else:
    WriterLivenessMachineHeartbeat

proc startHeartbeatFor(p: LivePage, mode: LivePageMode) =
  ## A hosted writer's heartbeat thread. An in-guest writer starts none (§6,
  ## "How a writer's liveness is judged"); the arm `inguest-starts-heartbeat`
  ## starts it anyway, which `test_live_page_in_guest` must catch.
  if mode == lpmInGuest and not mutated("inguest-starts-heartbeat"):
    return
  p.startHeartbeat()

var hostedPages {.threadvar.}: seq[LivePage]
  ## The pages this process hosts and has not closed.

proc initFresh(p: LivePage, capacity: int) =
  ## Lay out a page that has just been created (all zero).
  for i in 0 ..< 4:
    var w = 0'u64
    for j in 0 ..< 8: w = w or (uint64(p.identity[8 * i + j]) shl (8 * j))
    p.view.storeRelaxed(OffIdentity + 8 * i, w)
  p.view.storeRelaxed(OffCapacity, uint64(capacity))
  p.view.storeRelaxed(OffState, PageStateCreating)
  p.view.storeRelaxed(OffMirrorBump, uint64(p.slotsOff))
  p.view.store(0, PageMagicVersion)

proc clearUsed(v: PageView, slotsOff: int) =
  ## Zero what a previous page under the same name used: the header, the root
  ## mirror, the extents and the slots up to its bump.
  let bump = int(min(uint64(v.len), max(v.loadRelaxed(OffMirrorBump),
    uint64(slotsOff))))
  v.store(0, 0)
  var off = 8
  while off + 8 <= bump:
    v.storeRelaxed(off, 0)
    off += 8

proc create(share: SharePage, context: pointer, name: string, capacity: int,
            view: var PageView, handle: var int, why: var string): ShmOpen =
  ## The page's new object, by the caller's `share` or the library.
  when not defined(windows):
    if share != nil:
      var size = capacity
      return case share(context, cstring(shmPath(name)), true, view.base, size)
        of spMapped:
          view.len = capacity
          soCreated
        of spExists: soExists
        of spNone: soNone
  shmCreate(name, capacity, view, handle, why)

proc open(share: SharePage, context: pointer, name: string, view: var PageView,
          handle: var int): ShmOpen =
  ## The page's object that exists already, the same way.
  when not defined(windows):
    if share != nil:
      if share(context, cstring(shmPath(name)), false, view.base,
               view.len) != spMapped: return soNone
      if view.len >= 4096: return soExists
      shmUnmap(view, 0)
      return soNone
  if shmOpen(name, true, view, handle): soExists else: soFailed

proc createLivePage*(id: PageIdentity, rootEntries: int, capacity: int,
                     containerName: string, mode: LivePageMode,
                     share: SharePage = nil,
                     context: pointer = nil): Result[LivePage, string] =
  ## Create the page of the container whose file is `id` (§6, "Lifetime",
  ## "Creation"): exclusively. An existing object of the same name is opened
  ## and inspected first; if every writer it names is dead it is marked
  ## abandoned and replaced, otherwise creation fails, naming the container.
  ## The creator registers as a writer and sets the state to `live`; the caller
  ## publishes the root region only after this returns.
  ##
  ## `mode` is `lpmHosted` (a heartbeat thread keeps the slot alive) or
  ## `lpmInGuest` (no thread; the slot's liveness is `process`). Every call
  ## into the operating system an in-guest page needs is made here, at
  ## creation; after this returns it is touched only by memory stores and
  ## clock reads inside the seals, and at close.
  ##
  ## `share`: the caller's way to create and open the object, or nil. When it
  ## gives none the page is nil, and that is no failure: the container is one
  ## without a page.
  if mode == lpmFileOnly:
    return err("createLivePage: lpmFileOnly has no page")
  let what = if containerName.len > 0: containerName else: "the container"
  let name = pageName(id)
  # A page this process hosts for the same file belongs to a container this
  # process created on the file and never closed; creating a container on the
  # file again (which truncates it) supersedes that one: its page is closed.
  var kept: seq[LivePage]
  for old in hostedPages:
    if old.closed: continue
    if old.name == name and old.identity == id:
      closeLivePage(old)
    else:
      kept.add old
  hostedPages = kept
  let ext = extentsOffset(rootEntries)
  let slots = slotsOffset(rootEntries)
  if slots + 4096 > capacity:
    return err("live coordination page of " & what & ": capacity " &
      $capacity & " cannot hold the root mirror of " & $rootEntries & " entries")
  var p = LivePage(name: name, identity: id, rootEntries: rootEntries,
                   extentsOff: ext, slotsOff: slots,
                   liveness: slotLiveness(mode))
  var why = ""
  var handle = 0
  var view: PageView
  case share.create(context, name, capacity, view, handle, why)
  of soNone: return ok(LivePage(nil))
  of soCreated:
    p.view = view
    when defined(windows): p.handle = handle
    else: p.owner = true
    p.initFresh(capacity)
  of soFailed:
    return err("live coordination page " & name & " of " & what & ": " & why)
  of soExists:
    var old: PageView
    var oh = 0
    case share.open(context, name, old, oh)
    of soNone: return ok(LivePage(nil))
    of soExists: discard
    else:
      return err("live coordination page " & name & " of " & what &
        " exists and cannot be opened to inspect it")
    if liveWriters(old).len > 0:
      shmUnmap(old, oh)
      return err("live coordination page " & name & " of " & what &
        " has live writers: the container is being written by another process")
    old.store(OffState, PageStateAbandoned)
    when defined(windows):
      # The section stays while any handle names it; reuse it in place.
      if old.len < capacity:
        shmUnmap(old, oh)
        return err("live coordination page " & name & " of " & what &
          " was abandoned but is still mapped by another process, with " &
          $old.len & " bytes")
      clearUsed(old, slots)
      p.view = PageView(base: old.base, len: capacity)
      p.handle = oh
      p.initFresh(capacity)
    else:
      shmUnmap(old, oh)
      shmUnlink(name)
      case share.create(context, name, capacity, view, handle, why)
      of soNone: return ok(LivePage(nil))
      of soCreated:
        p.view = view
        p.owner = true
        p.initFresh(capacity)
      else:
        return err("live coordination page " & name & " of " & what &
          ": recreating it after removing an abandoned one failed: " & why)
  p.writerSlot = ? p.claimWriterSlot()
  p.view.store(OffState, PageStateLive)
  p.startHeartbeatFor(mode)
  hostedPages.add p
  ok(p)

proc createLivePage*(f: File, rootEntries: int,
                     capacity: int = DefaultPageCapacity,
                     containerName = "",
                     mode: LivePageMode = lpmHosted): Result[LivePage, string] =
  ## The page of the container open as `f`, made by the library's own calls.
  if mode == lpmFileOnly:
    return err("createLivePage: lpmFileOnly has no page")
  let id = ? fileIdentity(f).mapErr(proc (e: string): string =
    "live coordination page of " &
      (if containerName.len > 0: containerName else: "the container") & ": " & e)
  createLivePage(id, rootEntries, capacity, containerName, mode)

proc closeLivePage*(p: LivePage) =
  ## §6, "Close": the final seal is the caller's (every in-place word written
  ## to the file); then the writer's slot is finished, the state `closed`, and
  ## the name removed. Readers still mapping the page see `closed`.
  if p == nil or p.closed: return
  p.stopHeartbeat()
  let w = OffWriters + p.writerSlot * WriterSlotSize
  p.tapStore(w + 32, WriterSlotFinished)
  p.tapStore(OffState, PageStateClosed)
  shmUnlink(p.name)
  when defined(windows): shmUnmap(p.view, p.handle)
  else: shmUnmap(p.view, 0)
  p.closed = true

proc abandonLivePage*(p: LivePage) =
  ## Release this process's mapping without closing the page: what a writer
  ## that dies leaves behind (for tests of the abandonment path).
  if p == nil or p.closed: return
  p.stopHeartbeat()
  when defined(windows): shmUnmap(p.view, p.handle)
  else: shmUnmap(p.view, 0)
  p.closed = true

proc joinLivePage*(f: File, rootEntries: int,
                   mode: LivePageMode = lpmHosted): Result[LivePage, string] =
  ## Join the page of a container another process created, as an additional
  ## writer (`ctfs-container.md` §6, W2 and the hybrid): the page must be
  ## `live` and carry this file's identity; a writer slot is claimed (16 per
  ## page, so at most 15 producers beside the coordinator, a 16th refused by
  ## name) and kept alive by this process's heartbeat, or, for `lpmInGuest`,
  ## judged by its pid and start time with no thread. The joiner never
  ## creates, closes or removes the page.
  if mode == lpmFileOnly:
    return err("joinLivePage: lpmFileOnly has no page")
  let id = ? fileIdentity(f)
  let name = pageName(id)
  var v: PageView
  var h = 0
  if not shmOpen(name, true, v, h):
    return err("live coordination page " & name & ": none to join")
  if v.load(0) != PageMagicVersion or identityOf(v) != id or
      v.load(OffState) != PageStateLive:
    shmUnmap(v, h)
    return err("live coordination page " & name & " is not a live page of this file")
  var p = LivePage(view: v, name: name, identity: id, rootEntries: rootEntries,
                   extentsOff: extentsOffset(rootEntries),
                   slotsOff: slotsOffset(rootEntries),
                   liveness: slotLiveness(mode))
  when defined(windows): p.handle = h
  let slot = p.claimWriterSlot()
  if slot.isErr:
    shmUnmap(p.view, h)
    return err(slot.error)
  p.writerSlot = slot.get()
  p.startHeartbeatFor(mode)
  ok(p)

proc settleDeadWriters*(p: LivePage): seq[int] =
  ## A surviving writer's duty under W2 (§6, "A writer that dies"): every
  ## writer slot whose writer is dead (`writerAlive`: its pid no longer names
  ## a process with its start time, compared only for a writer in this
  ## process's time namespace, or, for a slot of heartbeat liveness, its
  ## heartbeat is older than 10 seconds on the machine clock) is marked dead,
  ## and every root mirror slot left odd is settled. A root entry is
  ## prefix-valid (`MapBlock` before `Size`), so the settled value is the
  ## page's payload: its `seq` is made even. A record slot left odd is left to
  ## its readers, which retry a bounded number of times and then read the
  ## record from the file: the crash rule's value for a record kind that is
  ## not prefix-valid. Returns the slots marked dead.
  let clock = machineMonotonicNs()
  let own = currentNamespaces()
  for i in 0 ..< PageWriterSlots:
    let b = OffWriters + i * WriterSlotSize
    if p.view.load(b + 32) == WriterSlotLive and i != p.writerSlot and
        not writerAlive(p.view, i, clock.ns, own, clock.known):
      p.view.store(b + 32, WriterSlotDead)
      result.add i
  if result.len > 0:
    for e in 0 ..< p.rootEntries:
      let off = OffRootMirror + RootMirrorSlotSize * e
      let s = p.view.load(off)
      if (s and 1'u64) == 1'u64:
        p.view.store(off, s + 1)

# ---------------------------------------------------------------------------
# The reader's side
# ---------------------------------------------------------------------------

proc pageReaderOfView*(v: PageView, rootEntries: int): PageReader =
  ## A reader over a buffer laid out as a page (a test's simulated page).
  PageReader(view: v, rootEntries: rootEntries,
             extentsOff: extentsOffset(rootEntries),
             slotsOff: slotsOffset(rootEntries))

proc reapAbandonedPage*(f: File): tuple[found, reaped: bool] {.gcsafe.}
  ## Readers call this before its body below. State the effect here so that
  ## their inferred GC-safety does not depend on declaration order; Nim still
  ## checks the implementation against it.

proc attachLivePage*(f: File, rootEntries: int,
                     skipIdentityCheck = false,
                     reapIfAbandoned = true): Result[PageReader, string] =
  ## Attach to the page of the container open as `f`, read-only (§6,
  ## "Discovery"): only if the object exists, its magic and version are known,
  ## the identity stored in it equals the opened file's, and its state is
  ## `live`. Anything else is "not attached", with the reason.
  ##
  ## A `live` page that names no live writer is not attached either: every
  ## writer died, and the opener is "the next process to open the container"
  ## of §6, "Every writer dies", which sets `state = abandoned` and removes
  ## the name. On Linux and macOS the object outlives its processes, so
  ## without this a reader would follow a dead writer's page. The salvage
  ## tool, which reads such a page before reaping it itself, passes
  ## `reapIfAbandoned = false`.
  ## `skipIdentityCheck` is the mutation arm of `test_live_page_lifetime`;
  ## no reader passes it.
  let id = ? fileIdentity(f)
  let name = pageName(id)
  var v: PageView
  var h = 0
  if not shmOpen(name, false, v, h):
    return err("no live coordination page " & name)
  var r = pageReaderOfView(v, rootEntries)
  r.name = name
  when defined(windows): r.handle = h
  template refuse(msg: string) =
    # The message is evaluated BEFORE the page is unmapped: a template's
    # argument is substituted, not evaluated at the call, and a message that
    # reads the page (the state it found) would otherwise read it after
    # `munmap` -- a SIGSEGV for a reader that meets a page whose state is not
    # `live`, such as one whose creator was killed while creating it.
    let refusal = msg
    shmUnmap(r.view, h)
    return err(refusal)
  if v.len < r.slotsOff:
    refuse("live coordination page " & name & " is too small")
  if v.load(0) != PageMagicVersion:
    refuse("live coordination page " & name & " has an unknown magic or version")
  if not skipIdentityCheck and identityOf(v) != id:
    refuse("live coordination page " & name & " belongs to another file " &
      "(its identity differs from the container's)")
  if v.load(OffState) != PageStateLive:
    refuse("live coordination page " & name & " is not live (state " &
      $v.load(OffState) & ")")
  if reapIfAbandoned and liveWriters(v).len == 0:
    shmUnmap(r.view, h)
    let (_, reaped) = reapAbandonedPage(f)
    return err("live coordination page " & name & " names no live writer " &
      "(every writer died); " &
      (if reaped: "it was marked abandoned and its name removed"
       else: "it could not be marked abandoned") &
      " (ctfs-container.md §6, \"Every writer dies\")")
  ok(r)

proc detach*(r: var PageReader) =
  when defined(windows): shmUnmap(r.view, r.handle)
  else: shmUnmap(r.view, 0)

proc state*(r: PageReader): uint64 = r.view.load(OffState)
proc sealEpoch*(r: PageReader): uint64 = r.view.load(OffSealEpoch)
proc overflowed*(r: PageReader): uint64 = r.view.load(OffOverflowed)
proc writerEpoch*(r: PageReader, slot: int): uint64 =
  r.view.load(OffWriters + slot * WriterSlotSize + 24)

proc readRoot*(r: PageReader, entry: int, retries = 8):
    tuple[state: SlotRead, size, mapBlock, name: uint64] =
  ## Entry `entry`'s root mirror, retried a bounded number of times.
  var w: array[3, uint64]
  for _ in 0 ..< retries:
    case readSlot(r.view, OffRootMirror + RootMirrorSlotSize * entry, w)
    of srOk: return (srOk, w[0], w[1], w[2])
    of srNever: return (srNever, 0'u64, 0'u64, 0'u64)
    of srRetry: discard
  (srRetry, 0'u64, 0'u64, 0'u64)

proc extentAt*(r: PageReader, idx: int): Result[MirrorExtent, void] =
  let e = r.extentsOff + ExtentSize * idx
  let words = r.view.load(e + 32)
  if words == 0: return err()
  ok(MirrorExtent(index: idx, entry: r.view.loadRelaxed(e),
    first: r.view.loadRelaxed(e + 8), count: r.view.loadRelaxed(e + 16),
    slotOff: int(r.view.loadRelaxed(e + 24)), words: int(words)))

proc findExtent*(r: PageReader, entry: uint64, rec: uint64):
    Result[MirrorExtent, void] =
  ## The extent that mirrors record `rec` of member entry `entry`.
  let used = min(int(r.view.load(OffExtentsUsed)), PageExtents)
  for i in 0 ..< used:
    let x = r.extentAt(i)
    if x.isOk:
      let e = x.get()
      if e.entry == entry and rec >= e.first and rec < e.first + e.count and
          e.slotOffset(rec) + 8 + 8 * e.words <= r.view.len:
        return ok(e)
  err()

proc reapAbandonedPage*(f: File): tuple[found, reaped: bool] =
  ## The next opener's duty (§6, "Every writer dies"): if the container's page
  ## exists and every writer it names is dead, mark it `abandoned` and remove
  ## its name.
  let id = fileIdentity(f)
  if id.isErr: return (false, false)
  let name = pageName(id.get())
  var v: PageView
  var h = 0
  if not shmOpen(name, true, v, h):
    return (false, false)
  if v.len < OffWriters + PageWriterSlots * WriterSlotSize or
      v.load(0) != PageMagicVersion:
    shmUnmap(v, h)
    return (true, false)
  if identityOf(v) != id.get():
    shmUnmap(v, h)
    return (true, false)
  if v.load(OffState) == PageStateLive and liveWriters(v).len > 0:
    shmUnmap(v, h)
    return (true, false)
  v.store(OffState, PageStateAbandoned)
  shmUnmap(v, h)
  shmUnlink(name)
  (true, true)

# ---------------------------------------------------------------------------
# The sweeper's side: pages no process opens (Linux)
# ---------------------------------------------------------------------------

when defined(linux):
  type PageSweepVerdict* = enum
    ## What a page says about its writers, for a sweeper that has no
    ## container in hand (§6, "A page no process opens"). Only `psDead` lets
    ## the page be removed.
    psNotAPage = "not a live coordination page (too small, or an unknown magic or version)"
    psCreating = "the page is still being created"
    psNoWriter = "no writer slot was ever claimed"
    psUnstated = "a live writer slot states no pid namespace, or the sweeper cannot place itself"
    psOtherNamespace = "a live writer slot is in another pid or time namespace"
    psAlive = "a writer is alive, or cannot be proven dead"
    psDead = "every writer is proven dead: the page is stale"

  proc pageSweepVerdict*(v: PageView, own: SlotNamespaces): PageSweepVerdict =
    ## The sweeper's judgement of the page mapped as `v`, for a sweeper in the
    ## namespaces `own` (`currentNamespaces`): strictly narrower than a
    ## reader's (`liveWriters`). Every slot whose state is `live` must state
    ## the sweeper's own pid namespace (non-zero) and time namespace, and its
    ## pid must no longer name a process with its recorded start time. The
    ## heartbeat plays no part: it would also judge a writer in another
    ## namespace, whose pid means nothing here, and a quiet in-guest writer.
    ## A slot whose pid or start time is 0 cannot be compared, so it keeps
    ## the page.
    if v.base == nil or v.len < OffWriters + PageWriterSlots * WriterSlotSize or
        v.load(0) != PageMagicVersion:
      return psNotAPage
    if v.load(OffState) == PageStateCreating:
      return psCreating
    var claimed = false
    for i in 0 ..< PageWriterSlots:
      let b = OffWriters + i * WriterSlotSize
      let slotState = v.load(b + 32)
      if slotState == WriterSlotFree: continue
      claimed = true
      if slotState != WriterSlotLive: continue
      let pidNs = v.loadRelaxed(b + OffSlotPidNs)
      if pidNs == 0 or own.pid == 0: return psUnstated
      if pidNs != own.pid or v.loadRelaxed(b + OffSlotTimeNs) != own.time:
        return psOtherNamespace
      let pid = v.loadRelaxed(b)
      let start = v.loadRelaxed(b + 8)
      if pid == 0 or start == 0 or processStartTime(pid) == start:
        return psAlive
    if not claimed: psNoWriter else: psDead

  proc sweepAbandonedPages*(): int {.discardable.} =
    ## §6, "A page no process opens": walk `/dev/shm/ctfs.*` and, for each page
    ## this process can open read-write whose verdict is `psDead`, set
    ## `state = abandoned` and remove its name, as "Every writer dies" does.
    ## Returns the count removed. Anything that cannot be read or proven is
    ## left alone: a leak is a cost someone can name later; a deleted live
    ## page breaks a recording now.
    ##
    ## Before removing the name it checks that the name still names the
    ## object it inspected (the same device and inode), so a page recreated
    ## under that name before the check is not removed. POSIX has no
    ## conditional unlink, so a recreation between that check and the
    ## `shm_unlink` (a window of two system calls, and only for a container
    ## whose own page was dead) is not excluded; a reader's reap
    ## (`reapAbandonedPage`) and `createLivePage`'s replacement of an
    ## abandoned page have the same window.
    let own = currentNamespaces()
    if own.pid == 0:
      return 0
    let d = opendir("/dev/shm")
    if d == nil:
      return 0
    while true:
      let e = readdir(d)
      if e == nil: break
      let base = $cast[cstring](addr e.d_name[0])
      # `ctfs.` and 24 lowercase hexadecimal digits (`pageName`).
      if base.len != 29 or base[0 .. 4] != "ctfs.": continue
      var hex = true
      for ch in base[5 .. ^1]:
        if ch notin {'0'..'9', 'a'..'f'}:
          hex = false
          break
      if not hex: continue
      let fd = shm_open(cstring(shmPath(base)), O_RDWR, Mode(0))
      if fd < 0: continue
      var st: Stat
      if fstat(fd, st) != 0 or int(st.st_size) < 4096:
        discard close(fd)
        continue
      let p = mmap(nil, 4096, PROT_READ or PROT_WRITE, MAP_SHARED, fd, 0)
      discard close(fd)
      if p == MAP_FAILED: continue
      let v = PageView(base: p, len: 4096)
      if pageSweepVerdict(v, own) == psDead:
        v.store(OffState, PageStateAbandoned)
        var now: Stat
        if stat(cstring("/dev/shm/" & base), now) == 0 and
            now.st_dev == st.st_dev and now.st_ino == st.st_ino:
          if shm_unlink(cstring(shmPath(base))) == 0:
            inc result
      discard munmap(p, 4096)
    discard closedir(d)
