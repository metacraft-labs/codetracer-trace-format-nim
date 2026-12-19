## Is a byte string well-formed UTF-8?
##
## ct-print copies recorded bytes (value blobs, I/O payloads and their
## metadata slots, exception messages) into JSON strings. ``std/json``'s
## ``escapeJson`` writes every byte at or above 0x20 through unchanged, so
## each such field is gated on ``isWellFormedUtf8`` and the bytes it refuses
## are printed encoded instead. A leaf module so that ``native_decoder`` and
## ``full_document_json`` share the one gate.

proc isWellFormedUtf8*(data: openArray[byte]): bool =
  ## Is ``data`` well-formed UTF-8 as RFC 3629 §4 defines it? The empty
  ## sequence is.
  ##
  ## ``std/unicode.validateUtf8`` cannot be this gate: it accepts
  ## UTF-16 surrogates (``ED A0 80``), three- and four-byte overlong forms
  ## (``E0 80 80``, ``F0 80 80 80``) and code points above U+10FFFF
  ## (``F4 90 80 80``, ``F5``-``F7`` leads), all of which a strict parser
  ## such as ``serde_json::from_slice`` rejects.
  var i = 0
  let n = data.len
  template tailIn(k: int, lo, hi: byte): bool =
    i + k < n and data[i + k] >= lo and data[i + k] <= hi
  while i < n:
    let b = data[i]
    if b <= 0x7F'u8:
      inc i
    elif b >= 0xC2'u8 and b <= 0xDF'u8:
      if not tailIn(1, 0x80'u8, 0xBF'u8): return false
      inc i, 2
    elif b >= 0xE0'u8 and b <= 0xEF'u8:
      # The second byte's range is what excludes overlongs (E0) and
      # surrogates (ED).
      let (lo, hi) =
        if b == 0xE0'u8: (0xA0'u8, 0xBF'u8)
        elif b == 0xED'u8: (0x80'u8, 0x9F'u8)
        else: (0x80'u8, 0xBF'u8)
      if not (tailIn(1, lo, hi) and tailIn(2, 0x80'u8, 0xBF'u8)):
        return false
      inc i, 3
    elif b >= 0xF0'u8 and b <= 0xF4'u8:
      # Excludes overlongs (F0) and code points past U+10FFFF (F4).
      let (lo, hi) =
        if b == 0xF0'u8: (0x90'u8, 0xBF'u8)
        elif b == 0xF4'u8: (0x80'u8, 0x8F'u8)
        else: (0x80'u8, 0xBF'u8)
      if not (tailIn(1, lo, hi) and tailIn(2, 0x80'u8, 0xBF'u8) and
          tailIn(3, 0x80'u8, 0xBF'u8)):
        return false
      inc i, 4
    else:
      # 80-BF (a tail with no lead), C0-C1 (overlong), F5-FF (never used).
      return false
  true
