## This process's peak resident memory, for the tests that hold a reader to a
## memory bound while it refuses a container's declaration: the bound is on
## what the reader did, so it is read from the system's own high-water mark
## of the process, not estimated from what the test allocated.

when defined(windows):
  import std/winlean
else:
  import std/posix

when defined(windows):
  type ProcessMemoryCountersEx = object
    ## `PROCESS_MEMORY_COUNTERS_EX`, as `test_ct_print_full_streams.nim`
    ## declares it.
    cb: uint32
    pageFaultCount: uint32
    peakWorkingSetSize: uint
    workingSetSize: uint
    quotaPeakPagedPoolUsage: uint
    quotaPagedPoolUsage: uint
    quotaPeakNonPagedPoolUsage: uint
    quotaNonPagedPoolUsage: uint
    pagefileUsage: uint
    peakPagefileUsage: uint
    privateUsage: uint

  proc k32GetProcessMemoryInfo(process: Handle,
      counters: ptr ProcessMemoryCountersEx, cb: uint32): WINBOOL
    {.stdcall, dynlib: "kernel32", importc: "K32GetProcessMemoryInfo".}

proc peakResidentBytes*(): int64 =
  ## This process's peak resident memory: `ru_maxrss` (KiB on Linux, bytes
  ## on macOS), or on Windows the larger of the peak working set and the peak
  ## private commit.
  when defined(windows):
    var c: ProcessMemoryCountersEx
    c.cb = uint32(sizeof(c))
    doAssert k32GetProcessMemoryInfo(getCurrentProcess(), addr c, c.cb) != 0
    int64(max(c.peakWorkingSetSize, c.peakPagefileUsage))
  else:
    var ru: Rusage
    doAssert getrusage(RUSAGE_SELF, addr ru) == 0
    when defined(macosx): int64(ru.ru_maxrss)
    else: int64(ru.ru_maxrss) * 1024
