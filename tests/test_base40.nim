{.push raises: [].}

## Base40 encoding/decoding roundtrip tests.

import std/strutils
import codetracer_ctfs/base40

proc test_roundtrip_basic() {.raises: [].} =
  ## Test roundtrip for common filenames.
  let names = ["events.log", "meta.json", "a", "big.dat", "stream.dat", "test.dat"]
  for name in names:
    let encoded = base40Encode(name)
    let decoded = base40Decode(encoded)
    doAssert decoded == name,
      "roundtrip failed for '" & name & "': got '" & decoded & "'"
  echo "PASS: test_roundtrip_basic"

proc test_roundtrip_special_chars() {.raises: [].} =
  ## Test filenames with special characters: . / -
  let names = ["a.b", "a/b", "a-b", "foo.bar", "x/y/z", "a-b-c"]
  for name in names:
    let encoded = base40Encode(name)
    let decoded = base40Decode(encoded)
    doAssert decoded == name,
      "roundtrip failed for '" & name & "': got '" & decoded & "'"
  echo "PASS: test_roundtrip_special_chars"

proc test_roundtrip_max_length() {.raises: [].} =
  ## Test 12-character name (maximum for base40 in uint64).
  let name = "abcdefghijkl"
  let encoded = base40Encode(name)
  let decoded = base40Decode(encoded)
  doAssert decoded == name,
    "roundtrip failed for max-length name: got '" & decoded & "'"
  echo "PASS: test_roundtrip_max_length"

proc test_roundtrip_digits() {.raises: [].} =
  ## Test filenames with digits.
  let names = ["file01", "123", "0", "9a8b7c"]
  for name in names:
    let encoded = base40Encode(name)
    let decoded = base40Decode(encoded)
    doAssert decoded == name,
      "roundtrip failed for '" & name & "': got '" & decoded & "'"
  echo "PASS: test_roundtrip_digits"

proc test_empty_name() {.raises: [].} =
  ## Test that encoding an empty string produces 0 and decoding 0 produces "".
  let encoded = base40Encode("")
  doAssert encoded == 0, "empty name should encode to 0"
  let decoded = base40Decode(0)
  doAssert decoded == "", "decoding 0 should produce empty string, got '" & decoded & "'"
  echo "PASS: test_empty_name"

proc test_single_chars() {.raises: [].} =
  ## Test each character in the base40 alphabet individually.
  let chars = "0123456789abcdefghijklmnopqrstuvwxyz./-"
  for c in chars:
    let name = $c
    let encoded = base40Encode(name)
    let decoded = base40Decode(encoded)
    doAssert decoded == name,
      "roundtrip failed for single char '" & name & "': got '" & decoded & "'"
  echo "PASS: test_single_chars"

const MemberAlphabet = {'0' .. '9', 'a' .. 'z', '.', '/', '-'}
  ## `ctfs-container.md` §3: the characters a member name may use.

proc test_each_character_packs_to_its_alphabet_index() {.raises: [].} =
  ## The packed word is part of the on-disk format, so each character's digit
  ## is fixed: index 0 is padding, then 0-9 = 1..10, a-z = 11..36, '.' = 37,
  ## '/' = 38, '-' = 39. A roundtrip alone would not notice two characters
  ## trading digits, so the expected digit is spelled out here.
  for c in '0' .. '9':
    doAssert base40Encode($c) == uint64(ord(c) - ord('0') + 1), $c
  for c in 'a' .. 'z':
    doAssert base40Encode($c) == uint64(ord(c) - ord('a') + 11), $c
  doAssert base40Encode(".") == 37
  doAssert base40Encode("/") == 38
  doAssert base40Encode("-") == 39
  for i in 1 ..< 40:
    doAssert base40Decode(uint64(i)) == $Base40Chars[i], $i
  echo "PASS: test_each_character_packs_to_its_alphabet_index"

proc test_first_character_is_the_least_significant_digit() {.raises: [].} =
  ## Character i is digit i of the base-40 word, little end first.
  doAssert base40Encode("ab") == 11'u64 + 12'u64 * 40
  doAssert base40Encode("a.b") == 11'u64 + 37'u64 * 40 + 12'u64 * 1600
  # Twelve '-' (digit 39) is the largest word a name can pack to: 40^12 - 1.
  var top: uint64 = 1
  for _ in 0 ..< 12:
    top = top * 40
  doAssert base40Encode("------------") == top - 1
  doAssert base40Decode(top - 1) == "------------"
  echo "PASS: test_first_character_is_the_least_significant_digit"

proc test_padding_digit_decodes_as_nul() {.raises: [].} =
  ## A word with an interior padding digit (what a name with a character
  ## outside the alphabet used to pack to) decodes with NUL there: decoding
  ## never invents a printable character, so such a word cannot read back as
  ## an ordinary member name.
  let word = 11'u64 + 0'u64 * 40 + 12'u64 * 1600   # 'a', padding, 'b'
  doAssert base40Decode(word) == "a\0b",
    "got " & escape(base40Decode(word))
  echo "PASS: test_padding_digit_decodes_as_nul"

proc test_encodable_accepts_exactly_the_alphabet() {.raises: [].} =
  ## Every one of the 256 byte values, alone and inside a name: accepted if
  ## and only if it is in the member-name alphabet. The characters next to
  ## each range ('/' ':' '`' '{') are the ones a shifted bound would let in or
  ## shut out.
  for b in 0 .. 255:
    let c = char(b)
    let want = c in MemberAlphabet
    doAssert base40Encodable($c) == want, "single " & escape($c)
    doAssert base40Encodable("a" & $c & "9") == want, "inside " & escape($c)
    doAssert (base40Refusal($c) == "") == want, "refusal " & escape($c)
  doAssert base40Encodable("0123456789")
  doAssert base40Encodable("xyz.-/")
  echo "PASS: test_encodable_accepts_exactly_the_alphabet"

proc test_encodable_length_is_one_to_twelve() {.raises: [].} =
  doAssert not base40Encodable(""), "the empty name is not a member name"
  doAssert base40Encodable("a")
  doAssert base40Encodable("abcdefghijkl")
  doAssert not base40Encodable("abcdefghijklm")
  echo "PASS: test_encodable_length_is_one_to_twelve"

proc test_refusal_names_the_rule_it_breaks() {.raises: [].} =
  ## `base40Refusal` names the name and the reason: empty, too long, or the
  ## first character outside the alphabet.
  let empty = base40Refusal("")
  doAssert "it is empty" in empty, empty
  let long = base40Refusal("abcdefghijklm")
  doAssert "\"abcdefghijklm\"" in long, long
  doAssert "it is 13 characters long" in long, long
  # Twelve characters is a legal length, so the reason is the character.
  let twelve = base40Refusal("abcdefghijk!")
  doAssert "it contains \"!\"" in twelve, twelve
  doAssert "characters long" notin twelve, twelve
  # The first offending character is the one named.
  let two = base40Refusal("a!b?")
  doAssert "it contains \"!\"" in two, two
  doAssert "\"?\"" notin two.split("cannot be stored")[1], two
  doAssert base40Refusal("steps.dat") == ""
  echo "PASS: test_refusal_names_the_rule_it_breaks"

# Run all tests
test_roundtrip_basic()
test_roundtrip_special_chars()
test_roundtrip_max_length()
test_roundtrip_digits()
test_empty_name()
test_single_chars()
test_each_character_packs_to_its_alphabet_index()
test_first_character_is_the_least_significant_digit()
test_padding_digit_decodes_as_nul()
test_encodable_accepts_exactly_the_alphabet()
test_encodable_length_is_one_to_twelve()
test_refusal_names_the_rule_it_breaks()
