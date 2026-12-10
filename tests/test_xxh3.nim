## XXH3-128 reference vectors — the contract for `pathhash.dat` digests.
##
## A `pathhash.dat` digest is compared by a reader against the hash of a local
## file, computed by whatever XXH3-128 that reader's language ships. If this
## implementation disagreed with the reference, every recorded source would
## read as "a different file" with no error, so it is pinned by vectors and not
## by a round trip through itself.
##
## Every constant below was produced by the reference C implementation
## (xxHash v0.8.3, `XXH3_128bits` then `XXH128_canonicalFromHash`), not by this
## one. The inputs are the pattern `byte((i * 131 + 7) and 0xff)` of each
## length; the lengths cover every branch the algorithm takes: empty, 1-3,
## 4-8, 9-16, 17-128 (each of its four mix counts), 129-240, and the striped
## long path with no, one, and several full 1024-byte blocks and a partial
## last stripe.
##
## Re-derive with:
##   cc -O2 -DXXH_INLINE_ALL -o oracle oracle.c   # prints the canonical hex

import std/strutils
import ../src/codetracer_ctfs/xxh3

proc pattern(n: int): seq[byte] =
  result = newSeq[byte](n)
  for i in 0 ..< n:
    result[i] = byte((i * 131 + 7) and 0xff)

proc hexOf(d: array[16, byte]): string =
  for b in d:
    result.add(toHex(b, 2).toLowerAscii)

proc bytesOf(s: string): seq[byte] =
  result = newSeq[byte](s.len)
  for i, c in s:
    result[i] = byte(c)

const Vectors = [
  (0, "99aa06d3014798d86001c324468d497f"),
  (1, "495b62073ef70ca44c5cca45d0f4811f"),
  (2, "f1b5eec902a1eb5e29c60963cbfa4e6e"),
  (3, "390cdc5b4a895dd76e3e2670e61106ac"),
  (4, "aa6e2f274640a3f43d668af6f2a44d77"),
  (5, "d9da89da8d7e169a62853c5f1a6eda6e"),
  (8, "6a86a3bda6af4e3d61ddbe7f31a6100d"),
  (9, "664c7ca18afd62558c7b67fd458a936b"),
  (12, "dab57051afe30b1dcdeba3d6707f8f04"),
  (16, "7f9a218b0425449ae2ce54a7c19c730d"),
  (17, "66fc23f6439dbd778d96ef110fcdebb4"),
  (33, "7228d9284a8116f6f8994653f4bfe6da"),
  (64, "e0faf20e0e0fe0ddba7e015a54f14be1"),
  (65, "9397df27b7a9871385326f4078a61329"),
  (96, "fb78ac185ef554438b8720f565dcf40c"),
  (97, "9cfc8c7d6e7815c8bb385623e598c6d4"),
  (128, "aec730751478556cff361dec1385710a"),
  (129, "98cd36ccbb5579264545b3a09738e31a"),
  (160, "832af93acbf14d0b10963bc4f63e0de8"),
  (161, "e7eef57c483dd6cc7ad98310db13778d"),
  (200, "26d28d07860728f6a4773493fbbe3543"),
  (240, "5293e17bf553903d3f2c53e72293711f"),
  (241, "b53840fe3fedf161956cae592c67279e"),
  (256, "d0d2829a226d0edbb15e550733c5dfac"),
  (1023, "0990de11f2b13621a94ffcd2254368e4"),
  (1024, "f69630613f24324d70bd377d9574f4bb"),
  (1025, "621af7b8277effa466c4487c41e127a7"),
  (1088, "0b03b0c7bdc5b078f43dc77e28a9acbc"),
  (2048, "56b77f207158a2ba8b46caa67dab3a30"),
  (2049, "9d5d5fbfe401ce28581cd184fd9b76c5"),
  (4096, "3e0ff38fa88a55ea9ddd66c14af0daff"),
  (10000, "97edc2800f0e8bbb9e5d23d943285455"),
  (100000, "e9e46da59b77e42314ce8d6fc2c4868b"),
]

proc test_reference_vectors() =
  for (n, want) in Vectors:
    let got = hexOf(xxh3x128Canonical(pattern(n)))
    doAssert got == want, "length " & $n & ": got " & got & ", want " & want

proc test_known_strings() =
  # The published XXH3-128 of "abc", in canonical order.
  doAssert hexOf(xxh3x128Canonical(bytesOf("abc"))) ==
    "06b05ab6733a618578af5f94892f3950"

proc test_canonical_is_high_then_low_big_endian() =
  let h = xxh3x128(pattern(0))
  let c = canonical(h)
  for i in 0 ..< 8:
    doAssert c[i] == byte((h.hi shr (56 - 8 * i)) and 0xff)
    doAssert c[8 + i] == byte((h.lo shr (56 - 8 * i)) and 0xff)

test_reference_vectors()
test_known_strings()
test_canonical_is_high_then_low_big_endian()
echo "test_xxh3: PASS"
