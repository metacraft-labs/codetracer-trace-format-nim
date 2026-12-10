{.push raises: [].}

## XXH3-128 — the content hash `pathhash.dat` records for each source path
## (`internal-files.md` §"`pathhash.dat` — source content hashes").
##
## Only the default form is implemented: seed 0, the default 192-byte secret.
## That is the only form the format uses, and it is what `XXH3_128bits` in the
## reference C library, `xxhash_rust::xxh3::xxh3_128` and .NET's `XxHash128`
## compute with no arguments, so a digest written here can be checked by a
## reader in any of those languages.
##
## The digest is stored in the canonical byte order
## (`XXH128_canonicalFromHash`): the high 64 bits big-endian, then the low 64
## bits big-endian. `xxh3x128Canonical` returns that form.
##
## The reference vectors in `tests/test_xxh3.nim` were produced by the
## reference C implementation, not by this one, and cover every length class
## the algorithm branches on (0, 1-3, 4-8, 9-16, 17-128, 129-240, and the
## striped long path with and without a partial last block).

type
  Xxh128* = object
    lo*: uint64
    hi*: uint64

const
  Prime32_1 = 0x9E3779B1'u64
  Prime32_2 = 0x85EBCA77'u64
  Prime32_3 = 0xC2B2AE3D'u64
  Prime64_1 = 0x9E3779B185EBCA87'u64
  Prime64_2 = 0xC2B2AE3D27D4EB4F'u64
  Prime64_3 = 0x165667B19E3779F9'u64
  Prime64_4 = 0x85EBCA77C2B2AE63'u64
  Prime64_5 = 0x27D4EB2F165667C5'u64
  PrimeMx1 = 0x165667919E3779F9'u64
  PrimeMx2 = 0x9FB21C651E98DF25'u64

  StripeLen = 64
  SecretConsumeRate = 8
  SecretSizeMin = 136
  MidSizeStartOffset = 3
  MidSizeLastOffset = 17
  SecretLastAccStart = 7
  SecretMergeAccsStart = 11

  KSecret: array[192, byte] = [
    0xb8'u8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e]

func rd64(data: openArray[byte], off: int): uint64 {.inline.} =
  for i in 0 ..< 8:
    result = result or (uint64(data[off + i]) shl (i * 8))

func rd32(data: openArray[byte], off: int): uint64 {.inline.} =
  for i in 0 ..< 4:
    result = result or (uint64(data[off + i]) shl (i * 8))

func sec64(off: int): uint64 {.inline.} = rd64(KSecret, off)

func rotl64(x: uint64, r: int): uint64 {.inline.} =
  (x shl r) or (x shr (64 - r))

func rotl32(x: uint32, r: int): uint32 {.inline.} =
  (x shl r) or (x shr (32 - r))

func swap32(x: uint32): uint32 {.inline.} =
  ((x shl 24) and 0xff000000'u32) or ((x shl 8) and 0x00ff0000'u32) or
    ((x shr 8) and 0x0000ff00'u32) or ((x shr 24) and 0x000000ff'u32)

func swap64(x: uint64): uint64 {.inline.} =
  for i in 0 ..< 8:
    result = (result shl 8) or ((x shr (i * 8)) and 0xff'u64)

func mult32to64(a, b: uint64): uint64 {.inline.} =
  (a and 0xffffffff'u64) * (b and 0xffffffff'u64)

func mult64to128(a, b: uint64): Xxh128 {.inline.} =
  let lolo = mult32to64(a, b)
  let hilo = mult32to64(a shr 32, b)
  let lohi = mult32to64(a, b shr 32)
  let hihi = mult32to64(a shr 32, b shr 32)
  let cross = (lolo shr 32) + (hilo and 0xffffffff'u64) + lohi
  Xxh128(lo: (cross shl 32) or (lolo and 0xffffffff'u64),
    hi: (hilo shr 32) + (cross shr 32) + hihi)

func mul128Fold64(a, b: uint64): uint64 {.inline.} =
  let p = mult64to128(a, b)
  p.lo xor p.hi

func xxh64Avalanche(h0: uint64): uint64 {.inline.} =
  var h = h0
  h = h xor (h shr 33)
  h = h * Prime64_2
  h = h xor (h shr 29)
  h = h * Prime64_3
  h xor (h shr 32)

func xxh3Avalanche(h0: uint64): uint64 {.inline.} =
  var h = h0 xor (h0 shr 37)
  h = h * PrimeMx1
  h xor (h shr 32)

func mix16B(data: openArray[byte], off: int, secOff: int): uint64 {.inline.} =
  mul128Fold64(rd64(data, off) xor sec64(secOff),
    rd64(data, off + 8) xor sec64(secOff + 8))

func mix32B(acc: var Xxh128, data: openArray[byte], off1, off2: int,
    secOff: int) {.inline.} =
  acc.lo = acc.lo + mix16B(data, off1, secOff)
  acc.lo = acc.lo xor (rd64(data, off2) + rd64(data, off2 + 8))
  acc.hi = acc.hi + mix16B(data, off2, secOff + 16)
  acc.hi = acc.hi xor (rd64(data, off1) + rd64(data, off1 + 8))

func len1to3(data: openArray[byte]): Xxh128 =
  let n = data.len
  let c1 = uint32(data[0])
  let c2 = uint32(data[n shr 1])
  let c3 = uint32(data[n - 1])
  let combinedl = (c1 shl 16) or (c2 shl 24) or c3 or (uint32(n) shl 8)
  let combinedh = rotl32(swap32(combinedl), 13)
  let bitflipl = rd32(KSecret, 0) xor rd32(KSecret, 4)
  let bitfliph = rd32(KSecret, 8) xor rd32(KSecret, 12)
  Xxh128(lo: xxh64Avalanche(uint64(combinedl) xor bitflipl),
    hi: xxh64Avalanche(uint64(combinedh) xor bitfliph))

func len4to8(data: openArray[byte]): Xxh128 =
  let n = data.len
  let input64 = rd32(data, 0) + (rd32(data, n - 4) shl 32)
  let bitflip = sec64(16) xor sec64(24)
  var m = mult64to128(input64 xor bitflip, Prime64_1 + (uint64(n) shl 2))
  m.hi = m.hi + (m.lo shl 1)
  m.lo = m.lo xor (m.hi shr 3)
  m.lo = m.lo xor (m.lo shr 35)
  m.lo = m.lo * PrimeMx2
  m.lo = m.lo xor (m.lo shr 28)
  m.hi = xxh3Avalanche(m.hi)
  m

func len9to16(data: openArray[byte]): Xxh128 =
  let n = data.len
  let bitflipl = sec64(32) xor sec64(40)
  let bitfliph = sec64(48) xor sec64(56)
  let inputLo = rd64(data, 0)
  var inputHi = rd64(data, n - 8)
  var m = mult64to128(inputLo xor inputHi xor bitflipl, Prime64_1)
  m.lo = m.lo + (uint64(n - 1) shl 54)
  inputHi = inputHi xor bitfliph
  m.hi = m.hi + inputHi + mult32to64(inputHi, Prime32_2 - 1)
  m.lo = m.lo xor swap64(m.hi)
  var h = mult64to128(m.lo, Prime64_2)
  h.hi = h.hi + m.hi * Prime64_2
  Xxh128(lo: xxh3Avalanche(h.lo), hi: xxh3Avalanche(h.hi))

func len17to128(data: openArray[byte]): Xxh128 =
  let n = data.len
  var acc = Xxh128(lo: uint64(n) * Prime64_1, hi: 0)
  if n > 32:
    if n > 64:
      if n > 96:
        mix32B(acc, data, 48, n - 64, 96)
      mix32B(acc, data, 32, n - 48, 64)
    mix32B(acc, data, 16, n - 32, 32)
  mix32B(acc, data, 0, n - 16, 0)
  let lo = acc.lo + acc.hi
  let hi = acc.lo * Prime64_1 + acc.hi * Prime64_4 + uint64(n) * Prime64_2
  Xxh128(lo: xxh3Avalanche(lo), hi: 0'u64 - xxh3Avalanche(hi))

func len129to240(data: openArray[byte]): Xxh128 =
  let n = data.len
  var acc = Xxh128(lo: uint64(n) * Prime64_1, hi: 0)
  var i = 32
  while i < 160:
    mix32B(acc, data, i - 32, i - 16, i - 32)
    i += 32
  acc.lo = xxh3Avalanche(acc.lo)
  acc.hi = xxh3Avalanche(acc.hi)
  i = 160
  while i <= n:
    mix32B(acc, data, i - 32, i - 16, MidSizeStartOffset + i - 160)
    i += 32
  # The last 32 bytes, with the halves swapped and seed negated (0 here).
  mix32B(acc, data, n - 16, n - 32, SecretSizeMin - MidSizeLastOffset - 16)
  let lo = acc.lo + acc.hi
  let hi = acc.lo * Prime64_1 + acc.hi * Prime64_4 + uint64(n) * Prime64_2
  Xxh128(lo: xxh3Avalanche(lo), hi: 0'u64 - xxh3Avalanche(hi))

func accumulate512(acc: var array[8, uint64], data: openArray[byte],
    off: int, secOff: int) {.inline.} =
  for i in 0 ..< 8:
    let dataVal = rd64(data, off + 8 * i)
    let dataKey = dataVal xor sec64(secOff + 8 * i)
    acc[i xor 1] = acc[i xor 1] + dataVal
    acc[i] = acc[i] + mult32to64(dataKey, dataKey shr 32)

func scrambleAcc(acc: var array[8, uint64], secOff: int) {.inline.} =
  for i in 0 ..< 8:
    var a = acc[i]
    a = a xor (a shr 47)
    a = a xor sec64(secOff + 8 * i)
    acc[i] = a * Prime32_1

func mergeAccs(acc: array[8, uint64], secOff: int, start: uint64): uint64 =
  var r = start
  for i in 0 ..< 4:
    r = r + mul128Fold64(acc[2 * i] xor sec64(secOff + 16 * i),
      acc[2 * i + 1] xor sec64(secOff + 16 * i + 8))
  xxh3Avalanche(r)

func hashLong(data: openArray[byte]): Xxh128 =
  let n = data.len
  const secretSize = KSecret.len
  const stripesPerBlock = (secretSize - StripeLen) div SecretConsumeRate
  const blockLen = StripeLen * stripesPerBlock
  var acc = [Prime32_3, Prime64_1, Prime64_2, Prime64_3,
             Prime64_4, Prime32_2, Prime64_5, Prime32_1]
  let nbBlocks = (n - 1) div blockLen
  for b in 0 ..< nbBlocks:
    for s in 0 ..< stripesPerBlock:
      accumulate512(acc, data, b * blockLen + s * StripeLen,
        s * SecretConsumeRate)
    scrambleAcc(acc, secretSize - StripeLen)
  let nbStripes = ((n - 1) - blockLen * nbBlocks) div StripeLen
  for s in 0 ..< nbStripes:
    accumulate512(acc, data, nbBlocks * blockLen + s * StripeLen,
      s * SecretConsumeRate)
  accumulate512(acc, data, n - StripeLen,
    secretSize - StripeLen - SecretLastAccStart)
  Xxh128(
    lo: mergeAccs(acc, SecretMergeAccsStart, uint64(n) * Prime64_1),
    hi: mergeAccs(acc, secretSize - StripeLen - SecretMergeAccsStart,
      not (uint64(n) * Prime64_2)))

func xxh3x128*(data: openArray[byte]): Xxh128 =
  ## XXH3-128 of `data` with seed 0 and the default secret.
  let n = data.len
  if n == 0:
    Xxh128(lo: xxh64Avalanche(sec64(64) xor sec64(72)),
      hi: xxh64Avalanche(sec64(80) xor sec64(88)))
  elif n <= 3: len1to3(data)
  elif n <= 8: len4to8(data)
  elif n <= 16: len9to16(data)
  elif n <= 128: len17to128(data)
  elif n <= 240: len129to240(data)
  else: hashLong(data)

func canonical*(h: Xxh128): array[16, byte] =
  ## The canonical (`XXH128_canonicalFromHash`) byte order: high 64 bits
  ## big-endian, then low 64 bits big-endian.
  for i in 0 ..< 8:
    result[i] = byte((h.hi shr (56 - 8 * i)) and 0xff)
    result[8 + i] = byte((h.lo shr (56 - 8 * i)) and 0xff)

func xxh3x128Canonical*(data: openArray[byte]): array[16, byte] =
  ## XXH3-128 of `data` in the canonical byte order `pathhash.dat` stores.
  canonical(xxh3x128(data))
