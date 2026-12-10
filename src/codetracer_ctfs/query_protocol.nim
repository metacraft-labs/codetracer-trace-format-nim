{.push raises: [].}

## Storage Query Protocol definitions (M49).
##
## Defines message types, request/response enums, and serialization
## helpers for the CTFS remote query protocol.
##
## This module contains only the protocol definition and serialization.
## No networking code is included.
##
## Session negotiation: the client's ``Authenticate`` names the highest
## protocol version it speaks and the set of response compressions it
## accepts; the server's ``AuthResult`` answers with the version of the
## connection and the compression it chose (`negotiateSession`). A client
## version of 0 is answered with status `AuthStatusUnsupportedVersion` (4).
## Once an ``AuthResult`` selects `cfZstd`, every later response payload
## starts with a one-byte flag, ``0x00`` raw or ``0x01`` Zstd, chosen per
## response (`wrapResponse` / `unwrapResponse`); the ``AuthResult`` itself
## and every response before it carry no flag.

import results
import codetracer_trace_writer/varint
import codetracer_trace_writer/step_encoding
import codetracer_trace_writer/exec_stream
import ./zstd_bindings

export step_encoding.StepEventKind

# ---------------------------------------------------------------------------
# Message type codes
# ---------------------------------------------------------------------------

type
  RequestKind* = enum
    ## Wire values: use `requestKindToByte` / `byteToRequestKind` for mapping.
    rkFetchBlock
    rkFetchRange
    rkQueryMetadata
    rkQueryStep
    rkQueryValues
    rkQueryCall
    rkQueryEvents
    rkAuthenticate
    rkPing

  ResponseType* = enum
    rsBlockData      = 0x81
    rsRangeData      = 0x82
    rsMetadataResult = 0x83
    rsStepResult     = 0x84
    rsValuesResult   = 0x85
    rsCallResult     = 0x86
    rsEventsResult   = 0x87
    rsAuthResult     = 0x88
    rsPong           = 0x89
    rsError          = 0xFE

  ErrorCode* = enum
    ecNone             = 0
    ecNotAuthenticated = 1
    ecUnknownRequest   = 2
    ecOutOfRange       = 3
    ecInternal         = 255

  CompressionFlag* = enum
    ## The compression an ``AuthResult`` selects (a varint), and the flag
    ## byte of a wrapped response.
    cfNone = 0x00
    cfZstd = 0x01

const
  QueryProtocolVersion*: uint64 = 1
    ## The protocol version this implementation speaks. Version 0 is the
    ## unversioned protocol and is refused.

  AuthStatusOk*: uint64 = 0
    ## ``AuthResult`` status of an accepted connection; any other is an error.

  AuthStatusUnsupportedVersion*: uint64 = 4
    ## ``AuthResult`` status for a client whose version the server does not
    ## speak (a client version of 0).

  CompressionZstdBit*: uint64 = 1
    ## Bit 0 of Authenticate's ``compression`` set: the client accepts Zstd.
    ## Other bits are compressions this implementation does not know; they
    ## decode, and negotiation never selects them.

  RecordingFieldVersion*: uint64 = 2
    ## The first protocol version whose Authenticate carries ``recording``.

  RequestKindWireBytes*: array[RequestKind, byte] = [
    rkFetchBlock:    0x01'u8,
    rkFetchRange:    0x02,
    rkQueryMetadata: 0x03,
    rkQueryStep:     0x04,
    rkQueryValues:   0x05,
    rkQueryCall:     0x06,
    rkQueryEvents:   0x07,
    rkAuthenticate:  0x08,
    rkPing:          0x09,
  ]

proc requestKindToByte*(k: RequestKind): byte =
  RequestKindWireBytes[k]

proc byteToRequestKind*(b: byte): Result[RequestKind, string] =
  for k in RequestKind:
    if RequestKindWireBytes[k] == b:
      return ok(k)
  err("unknown request type: 0x" & $int(b))

# ---------------------------------------------------------------------------
# Request structures
# ---------------------------------------------------------------------------

type
  FetchBlockRequest* = object
    blockId*: uint64

  FetchRangeRequest* = object
    blockId*: uint64
    count*: uint64

  QueryStepRequest* = object
    stepIndex*: uint64

  QueryValuesRequest* = object
    stepIndex*: uint64

  QueryCallRequest* = object
    callKey*: uint64

  QueryEventsRequest* = object
    start*: uint64
    count*: uint64

  AuthenticateRequest* = object
    ## Wire: ``version: varint``, ``compression: varint`` (a bit set),
    ## ``token: bytes``, and from version 2 ``recording: bytes``.
    version*: uint64
      ## The highest protocol version the client speaks.
    compression*: uint64
      ## Bit set of the response compressions the client accepts
      ## (`CompressionZstdBit`).
    token*: seq[byte]
    recording*: seq[byte]
      ## On the wire only when ``version >= RecordingFieldVersion``.

  PingRequest* = object
    nonce*: uint64

  Request* = object
    case kind*: RequestKind
    of rkFetchBlock:
      fetchBlock*: FetchBlockRequest
    of rkFetchRange:
      fetchRange*: FetchRangeRequest
    of rkQueryMetadata:
      discard
    of rkQueryStep:
      queryStep*: QueryStepRequest
    of rkQueryValues:
      queryValues*: QueryValuesRequest
    of rkQueryCall:
      queryCall*: QueryCallRequest
    of rkQueryEvents:
      queryEvents*: QueryEventsRequest
    of rkAuthenticate:
      authenticate*: AuthenticateRequest
    of rkPing:
      ping*: PingRequest

# ---------------------------------------------------------------------------
# Response structures
# ---------------------------------------------------------------------------

type
  ValueEntry* = object
    varnameId*: uint64
    typeId*: uint64
    data*: seq[byte]

  ErrorResponse* = object
    requestType*: uint64
    errorCode*: uint64
    message*: string

  MetadataResponse* = object
    program*: string
    workdir*: string
    args*: seq[string]
    paths*: seq[string]
    execRecords*: uint64
      ## Every exec record, steps or not: every valid ``step_index`` is
      ## below it.
    totalSteps*: uint64
      ## Logical steps only (``AbsoluteStep`` and ``DeltaStep`` records).
    recorderId*: string

  PongResponse* = object
    nonce*: uint64

  AuthResponse* = object
    status*: uint64
      ## `AuthStatusOk` (0) or an error code.
    message*: string
    version*: uint64
      ## The protocol version of the connection (the server's highest on a
      ## refusal).
    compression*: CompressionFlag
      ## The compression later responses may use; `cfNone` on an error.

  StepResponse* = object
    ## ``step_index``, ``event_kind``, ``thread_id``, then fields that
    ## depend on the kind.
    stepIndex*: uint64
    eventKind*: StepEventKind
      ## On the wire, the exec record's tag in ``steps.dat``.
    threadId*: uint64
      ## The thread the record runs on; for a thread record, the thread it
      ## names.
    globalPositionIndex*: uint64
      ## Position records (``AbsoluteStep``, ``DeltaStep``) only, and always
      ## absolute: a ``DeltaStep`` is resolved by the server, never sent as
      ## its delta.
    fields*: StepEvent
      ## ``Raise``, ``Catch`` and ``SourceReload`` only: the record, whose
      ## fields follow as ``steps.dat`` encodes them. Its kind must be
      ## ``eventKind``.

  SessionParams* = object
    ## What `negotiateSession` selected for an accepted client.
    version*: uint64
    compression*: CompressionFlag

# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------

proc encodeBytes*(data: openArray[byte], buf: var seq[byte]) =
  ## Encode a length-prefixed byte sequence.
  encodeVarint(uint64(data.len), buf)
  let start = buf.len
  buf.setLen(start + data.len)
  for i in 0 ..< data.len:
    buf[start + i] = data[i]

proc encodeString*(s: string, buf: var seq[byte]) =
  ## Encode a length-prefixed string.
  encodeVarint(uint64(s.len), buf)
  let start = buf.len
  buf.setLen(start + s.len)
  for i in 0 ..< s.len:
    buf[start + i] = byte(s[i])

proc decodeBytes*(buf: openArray[byte], pos: var int): Result[seq[byte], string] =
  ## Decode a length-prefixed byte sequence.
  let lenRes = decodeVarint(buf, pos)
  if lenRes.isErr:
    return err("failed to decode bytes length: " & lenRes.error)
  # Bounded while still a uint64: a hostile length (2^63, 2^64 - 1) must be
  # refused, not converted to an int, which raises a RangeDefect.
  if lenRes.get() > uint64(buf.len - pos):
    return err("bytes length exceeds buffer: need " & $lenRes.get() &
      " have " & $(buf.len - pos))
  let length = int(lenRes.get())
  var data = newSeq[byte](length)
  for i in 0 ..< length:
    data[i] = buf[pos + i]
  pos += length
  ok(data)

proc decodeString*(buf: openArray[byte], pos: var int): Result[string, string] =
  ## Decode a length-prefixed string.
  let bytesRes = decodeBytes(buf, pos)
  if bytesRes.isErr:
    return err(bytesRes.error)
  let data = bytesRes.get()
  var s = newString(data.len)
  for i in 0 ..< data.len:
    s[i] = char(data[i])
  ok(s)

# ---------------------------------------------------------------------------
# Typed decoding of the responses a client reads
# ---------------------------------------------------------------------------

type
  QueryDecodeErrorKind* = enum
    qdeTruncated
      ## The payload ends inside a field.
    qdeLengthOutOfBounds
      ## A length or count is larger than the bytes that remain can hold.
    qdeTooLarge
      ## A response is larger than the caller's limit (`unwrapResponse`).
    qdeMalformed
      ## Anything else: an unknown tag, flag or value, a varint that does
      ## not fit 64 bits, invalid Zstd data.

  QueryDecodeError* = object
    kind*: QueryDecodeErrorKind
    msg*: string

proc `$`*(e: QueryDecodeError): string = $e.kind & ": " & e.msg

template qerr(k: QueryDecodeErrorKind, m: string): untyped =
  err(QueryDecodeError(kind: k, msg: m))

proc readVarintQ(buf: openArray[byte], pos: var int,
    what: string): Result[uint64, QueryDecodeError] =
  let start = pos
  let v = decodeVarint(buf, pos)
  if v.isOk:
    return ok(v.get())
  pos = start
  var i = start
  while i < buf.len and (buf[i] and 0x80'u8) != 0:
    inc i
  # Ran out of bytes with the continuation bit still set: truncated.
  let kind = if i >= buf.len: qdeTruncated else: qdeMalformed
  qerr(kind, what & ": " & v.error)

proc readLengthQ(buf: openArray[byte], pos: var int, what: string,
    minItemBytes = 1): Result[int, QueryDecodeError] =
  ## A length or count read off the wire, bounded against the bytes that
  ## remain (each item taking at least ``minItemBytes``) while still a
  ## uint64, so that no hostile value reaches an ``int`` conversion, an
  ## allocation or a slice.
  let n = ? readVarintQ(buf, pos, what)
  if n > uint64(buf.len - pos) div uint64(minItemBytes):
    return qerr(qdeLengthOutOfBounds, what & " " & $n & " exceeds the " &
      $(buf.len - pos) & " bytes that remain")
  ok(int(n))

proc readBytesQ(buf: openArray[byte], pos: var int,
    what: string): Result[seq[byte], QueryDecodeError] =
  let n = ? readLengthQ(buf, pos, what & " length")
  result = ok(@(buf.toOpenArray(pos, pos + n - 1)))
  pos += n

proc readStringQ(buf: openArray[byte], pos: var int,
    what: string): Result[string, QueryDecodeError] =
  let n = ? readLengthQ(buf, pos, what & " length")
  var s = newString(n)
  for i in 0 ..< n:
    s[i] = char(buf[pos + i])
  pos += n
  ok(s)

proc readCompressionQ(buf: openArray[byte],
    pos: var int): Result[CompressionFlag, QueryDecodeError] =
  ## An ``AuthResult`` compression: a varint, 0 or 1.
  let v = ? readVarintQ(buf, pos, "auth compression")
  case v
  of 0: ok(cfNone)
  of 1: ok(cfZstd)
  else: qerr(qdeMalformed, "auth compression: unknown value " & $v)

# ---------------------------------------------------------------------------
# Frame encoding/decoding
# ---------------------------------------------------------------------------

proc encodeFrame*(payload: openArray[byte]): seq[byte] =
  ## Wrap a payload in a length-prefixed frame.
  ## Frame format: [length: 4 bytes LE uint32][payload]
  let length = uint32(payload.len)
  result = newSeq[byte](4 + payload.len)
  result[0] = byte(length and 0xFF)
  result[1] = byte((length shr 8) and 0xFF)
  result[2] = byte((length shr 16) and 0xFF)
  result[3] = byte((length shr 24) and 0xFF)
  for i in 0 ..< payload.len:
    result[4 + i] = payload[i]

proc decodeFrameLength*(header: openArray[byte]): Result[uint32, string] =
  ## Decode the 4-byte frame length header.
  if header.len < 4:
    return err("frame header too short")
  let length =
    uint32(header[0]) or
    (uint32(header[1]) shl 8) or
    (uint32(header[2]) shl 16) or
    (uint32(header[3]) shl 24)
  ok(length)

# ---------------------------------------------------------------------------
# Request serialization
# ---------------------------------------------------------------------------

proc encodeRequest*(req: Request): seq[byte] =
  ## Serialize a request to bytes (without frame).
  var buf: seq[byte]
  buf.add(requestKindToByte(req.kind))

  case req.kind
  of rkFetchBlock:
    encodeVarint(req.fetchBlock.blockId, buf)
  of rkFetchRange:
    encodeVarint(req.fetchRange.blockId, buf)
    encodeVarint(req.fetchRange.count, buf)
  of rkQueryMetadata:
    discard
  of rkQueryStep:
    encodeVarint(req.queryStep.stepIndex, buf)
  of rkQueryValues:
    encodeVarint(req.queryValues.stepIndex, buf)
  of rkQueryCall:
    encodeVarint(req.queryCall.callKey, buf)
  of rkQueryEvents:
    encodeVarint(req.queryEvents.start, buf)
    encodeVarint(req.queryEvents.count, buf)
  of rkAuthenticate:
    encodeVarint(req.authenticate.version, buf)
    encodeVarint(req.authenticate.compression, buf)
    encodeBytes(req.authenticate.token, buf)
    if req.authenticate.version >= RecordingFieldVersion:
      encodeBytes(req.authenticate.recording, buf)
  of rkPing:
    encodeVarint(req.ping.nonce, buf)

  result = buf

proc decodeRequest*(buf: openArray[byte]): Result[Request, string] =
  ## Deserialize a request from bytes (without frame).
  if buf.len < 1:
    return err("empty request")

  var pos = 0
  let typeByte = buf[pos]
  pos += 1

  let kindRes = byteToRequestKind(typeByte)
  if kindRes.isErr:
    return err(kindRes.error)
  let kind = kindRes.get()

  case kind
  of rkFetchBlock:
    let v = decodeVarint(buf, pos)
    if v.isErr: return err("FetchBlock: " & v.error)
    var req = Request(kind: rkFetchBlock)
    req.fetchBlock = FetchBlockRequest(blockId: v.get())
    ok(req)
  of rkFetchRange:
    let v1 = decodeVarint(buf, pos)
    if v1.isErr: return err("FetchRange blockId: " & v1.error)
    let v2 = decodeVarint(buf, pos)
    if v2.isErr: return err("FetchRange count: " & v2.error)
    var req = Request(kind: rkFetchRange)
    req.fetchRange = FetchRangeRequest(blockId: v1.get(), count: v2.get())
    ok(req)
  of rkQueryMetadata:
    ok(Request(kind: rkQueryMetadata))
  of rkQueryStep:
    let v = decodeVarint(buf, pos)
    if v.isErr: return err("QueryStep: " & v.error)
    var req = Request(kind: rkQueryStep)
    req.queryStep = QueryStepRequest(stepIndex: v.get())
    ok(req)
  of rkQueryValues:
    let v = decodeVarint(buf, pos)
    if v.isErr: return err("QueryValues: " & v.error)
    var req = Request(kind: rkQueryValues)
    req.queryValues = QueryValuesRequest(stepIndex: v.get())
    ok(req)
  of rkQueryCall:
    let v = decodeVarint(buf, pos)
    if v.isErr: return err("QueryCall: " & v.error)
    var req = Request(kind: rkQueryCall)
    req.queryCall = QueryCallRequest(callKey: v.get())
    ok(req)
  of rkQueryEvents:
    let v1 = decodeVarint(buf, pos)
    if v1.isErr: return err("QueryEvents start: " & v1.error)
    let v2 = decodeVarint(buf, pos)
    if v2.isErr: return err("QueryEvents count: " & v2.error)
    var req = Request(kind: rkQueryEvents)
    req.queryEvents = QueryEventsRequest(start: v1.get(), count: v2.get())
    ok(req)
  of rkAuthenticate:
    let versionRes = decodeVarint(buf, pos)
    if versionRes.isErr: return err("Authenticate version: " & versionRes.error)
    let compRes = decodeVarint(buf, pos)
    if compRes.isErr: return err("Authenticate compression: " & compRes.error)
    let tokenRes = decodeBytes(buf, pos)
    if tokenRes.isErr: return err("Authenticate token: " & tokenRes.error)
    var req = Request(kind: rkAuthenticate)
    req.authenticate = AuthenticateRequest(version: versionRes.get(),
      compression: compRes.get(), token: tokenRes.get())
    if versionRes.get() >= RecordingFieldVersion:
      let recRes = decodeBytes(buf, pos)
      if recRes.isErr: return err("Authenticate recording: " & recRes.error)
      req.authenticate.recording = recRes.get()
    ok(req)
  of rkPing:
    let v = decodeVarint(buf, pos)
    if v.isErr: return err("Ping: " & v.error)
    var req = Request(kind: rkPing)
    req.ping = PingRequest(nonce: v.get())
    ok(req)

# ---------------------------------------------------------------------------
# Error response serialization
# ---------------------------------------------------------------------------

proc encodeError*(reqType: uint64, code: ErrorCode, message: string): seq[byte] =
  ## Encode an error response.
  var buf: seq[byte]
  buf.add(byte(rsError))
  encodeVarint(reqType, buf)
  encodeVarint(uint64(code), buf)
  encodeString(message, buf)
  result = buf

proc decodeErrorResponse*(buf: openArray[byte], pos: var int): Result[ErrorResponse, string] =
  ## Decode an error response body (after the type byte has been consumed).
  let reqTypeRes = decodeVarint(buf, pos)
  if reqTypeRes.isErr: return err("error reqType: " & reqTypeRes.error)
  let codeRes = decodeVarint(buf, pos)
  if codeRes.isErr: return err("error code: " & codeRes.error)
  let msgRes = decodeString(buf, pos)
  if msgRes.isErr: return err("error message: " & msgRes.error)
  ok(ErrorResponse(
    requestType: reqTypeRes.get(),
    errorCode: codeRes.get(),
    message: msgRes.get()
  ))

proc encodeAuthResult*(status: uint64, message: string, version: uint64,
    compression: CompressionFlag): seq[byte] =
  ## Encode an authentication result: ``status: varint``,
  ## ``message: bytes``, ``version: varint``, ``compression: varint``.
  ## A nonzero status always carries compression 0.
  var buf: seq[byte]
  buf.add(byte(rsAuthResult))
  encodeVarint(status, buf)
  encodeString(message, buf)
  encodeVarint(version, buf)
  let c = if status == AuthStatusOk: compression else: cfNone
  encodeVarint(uint64(ord(c)), buf)
  result = buf

proc encodeAuthResponse*(a: AuthResponse): seq[byte] =
  encodeAuthResult(a.status, a.message, a.version, a.compression)

proc decodeAuthResponse*(buf: openArray[byte],
    pos: var int): Result[AuthResponse, QueryDecodeError] =
  ## Decode an auth response body (after the type byte has been consumed).
  let status = ? readVarintQ(buf, pos, "auth status")
  let message = ? readStringQ(buf, pos, "auth message")
  let version = ? readVarintQ(buf, pos, "auth version")
  let compression = ? readCompressionQ(buf, pos)
  if status != AuthStatusOk and compression != cfNone:
    return qerr(qdeMalformed, "auth compression: an AuthResult with status " &
      $status & " selects a compression")
  ok(AuthResponse(status: status, message: message, version: version,
    compression: compression))

proc checkAuthResult*(offeredVersion, offeredCompression: uint64,
    a: AuthResponse): Result[void, string] =
  ## The client's check of an accepted ``AuthResult`` against its own
  ## Authenticate: the connection's version is never above the highest the
  ## client offered, and the compression is never one it did not offer. An
  ## error result is not checked: it carries the server's own highest
  ## version.
  if a.status != AuthStatusOk:
    return ok()
  if a.version > offeredVersion:
    return err("server chose protocol version " & $a.version &
      ", above the client's highest, " & $offeredVersion)
  if a.compression == cfZstd and (offeredCompression and
      CompressionZstdBit) == 0:
    return err("server selected Zstd, which the client did not offer")
  ok()

proc negotiateSession*(req: AuthenticateRequest,
    serverVersion: uint64 = QueryProtocolVersion,
    zstdAvailable = true): Result[SessionParams, AuthResponse] =
  ## The server's side of the handshake, before the token is checked.
  ##
  ## A client version of 0 is malformed: the error is the ``AuthResult`` to
  ## send (after which the server closes the connection), status
  ## `AuthStatusUnsupportedVersion`, carrying the server's highest version
  ## and compression 0. Otherwise the connection speaks the lower of the two
  ## highest versions and uses Zstd only when the client offered it and the
  ## server has it; offered bits it does not know are ignored.
  if req.version == 0:
    return err(AuthResponse(status: AuthStatusUnsupportedVersion,
      message: "unsupported protocol version",
      version: serverVersion, compression: cfNone))
  let compression =
    if (req.compression and CompressionZstdBit) != 0 and zstdAvailable: cfZstd
    else: cfNone
  ok(SessionParams(version: min(req.version, serverVersion),
    compression: compression))

# ---------------------------------------------------------------------------
# Response compression
# ---------------------------------------------------------------------------

proc ZSTD_getErrorCode(code: csize_t): cint
  {.importc, header: "<zstd_errors.h>".}

const
  ZstdErrorDstSizeTooSmall = cint(70)
    ## ``ZSTD_error_dstSize_tooSmall``, a stable value of ``zstd_errors.h``.

  DefaultMaxResponseBytes* = 64 * 1024 * 1024
    ## The default ceiling on a decompressed response (`unwrapResponse`):
    ## 64 MiB, far above any metadata, step, value or call result, and room
    ## for a 16 384-block ``RangeData`` of 4 KiB blocks. A client that asks
    ## for larger ranges passes its own ``maxBytes``. It bounds what one
    ## frame can make the client allocate: Zstd frame headers declare their
    ## content size, and that declaration is the sender's to choose.

proc wrapResponse*(payload: openArray[byte], session: CompressionFlag,
    compress = true): Result[seq[byte], string] =
  ## The frame payload of a response sent after the ``AuthResult``.
  ##
  ## Under a session without compression, the response itself. Under a Zstd
  ## session, ``[flag: 1 byte][payload]``: ``0x01`` and the response
  ## compressed when ``compress``, else ``0x00`` and the response as is.
  case session
  of cfNone:
    ok(@payload)
  of cfZstd:
    if not compress:
      var raw = newSeqOfCap[byte](payload.len + 1)
      raw.add(byte(cfNone))
      raw.add(payload)
      return ok(raw)
    let bound = ZSTD_compressBound(csize_t(payload.len))
    var dst = newSeq[byte](1 + int(bound))
    dst[0] = byte(cfZstd)
    let src = if payload.len == 0: nil else: unsafeAddr payload[0]
    let written = ZSTD_compress(addr dst[1], csize_t(dst.len - 1), src,
      csize_t(payload.len), 3)
    if ZSTD_isError(written) != 0:
      return err("zstd compress failed: " & $ZSTD_getErrorName(written))
    dst.setLen(1 + int(written))
    ok(dst)

proc unwrapResponse*(payload: openArray[byte], session: CompressionFlag,
    maxBytes: int = DefaultMaxResponseBytes):
    Result[seq[byte], QueryDecodeError] =
  ## Inverse of `wrapResponse`: the response (message type and fields).
  ##
  ## Under a Zstd session the first byte is the flag; any flag but ``0x00``
  ## and ``0x01`` is refused. A ``0x01`` body is Zstd data (one frame or
  ## several, skippable frames included, with or without a recorded content
  ## size) that must decompress to at most ``maxBytes``: a declared size
  ## above it is refused before anything is allocated (`qdeTooLarge`), and no
  ## buffer larger than ``maxBytes`` is ever allocated.
  case session
  of cfNone:
    return ok(@payload)
  of cfZstd:
    discard
  if payload.len == 0:
    return qerr(qdeTruncated, "response has no compression flag")
  case payload[0]
  of 0x00:
    return ok(@(payload.toOpenArray(1, payload.len - 1)))
  of 0x01:
    discard
  else:
    return qerr(qdeMalformed,
      "unknown compression flag: 0x" & $int(payload[0]))
  if payload.len == 1:
    return qerr(qdeTruncated, "Zstd response has no data")
  let src = unsafeAddr payload[1]
  let srcLen = csize_t(payload.len - 1)
  let size = ZSTD_getFrameContentSize(src, srcLen)
  if size == ZSTD_CONTENTSIZE_ERROR:
    return qerr(qdeMalformed, "response is not Zstd data")
  var capacity: int
  var exact = false
  if size != ZSTD_CONTENTSIZE_UNKNOWN:
    if size > culonglong(maxBytes):
      return qerr(qdeTooLarge, "Zstd response declares " & $uint64(size) &
        " bytes, above the limit of " & $maxBytes)
    capacity = int(size)
    # Exact only when the data is a single frame; concatenated frames (and a
    # skippable frame, whose content size reads as 0) grow below.
    let frameLen = ZSTD_findFrameCompressedSize(src, srcLen)
    exact = ZSTD_isError(frameLen) == 0 and frameLen == srcLen
  else:
    capacity = min(maxBytes, max(4096, 4 * int(srcLen)))
  while true:
    var dst = newSeq[byte](max(capacity, 1))
    let n = zstdDecompressShared(addr dst[0], csize_t(capacity), src, srcLen)
    if ZSTD_isError(n) == 0:
      dst.setLen(int(n))
      return ok(dst)
    if ZSTD_getErrorCode(n) != ZstdErrorDstSizeTooSmall or exact:
      return qerr(qdeMalformed, "zstd decompress failed: " &
        $ZSTD_getErrorName(n))
    if capacity >= maxBytes:
      return qerr(qdeTooLarge, "Zstd response exceeds the limit of " &
        $maxBytes & " bytes")
    # Grow with a floor, so that a capacity of 0 (a declared size of 0
    # followed by more data) still grows; capped at maxBytes, so the loop
    # ends there.
    capacity =
      if capacity > maxBytes div 2: maxBytes
      else: min(maxBytes, max(2 * capacity, 4096))

# ---------------------------------------------------------------------------
# MetadataResult / StepResult
# ---------------------------------------------------------------------------

proc encodeStringList(items: openArray[string], buf: var seq[byte]) =
  encodeVarint(uint64(items.len), buf)
  for it in items:
    encodeString(it, buf)

proc readStringListQ(buf: openArray[byte], pos: var int,
    what: string): Result[seq[string], QueryDecodeError] =
  # Every string takes at least its one-byte length.
  let n = ? readLengthQ(buf, pos, what & " count")
  var items = newSeqOfCap[string](n)
  for _ in 0 ..< n:
    items.add(? readStringQ(buf, pos, what))
  ok(items)

proc encodeMetadataResult*(m: MetadataResponse): seq[byte] =
  ## Encode a metadata result: ``program``, ``workdir``, ``num_args`` and
  ## ``args``, ``num_paths`` and ``paths``, ``exec_records``,
  ## ``total_steps``, ``recorder_id``.
  var buf: seq[byte]
  buf.add(byte(rsMetadataResult))
  encodeString(m.program, buf)
  encodeString(m.workdir, buf)
  encodeStringList(m.args, buf)
  encodeStringList(m.paths, buf)
  encodeVarint(m.execRecords, buf)
  encodeVarint(m.totalSteps, buf)
  encodeString(m.recorderId, buf)
  result = buf

proc decodeMetadataResponse*(buf: openArray[byte],
    pos: var int): Result[MetadataResponse, QueryDecodeError] =
  ## Decode a metadata result body (after the type byte has been consumed).
  var m: MetadataResponse
  m.program = ? readStringQ(buf, pos, "metadata program")
  m.workdir = ? readStringQ(buf, pos, "metadata workdir")
  m.args = ? readStringListQ(buf, pos, "metadata args")
  m.paths = ? readStringListQ(buf, pos, "metadata paths")
  m.execRecords = ? readVarintQ(buf, pos, "metadata exec_records")
  m.totalSteps = ? readVarintQ(buf, pos, "metadata total_steps")
  m.recorderId = ? readStringQ(buf, pos, "metadata recorder_id")
  ok(m)

const StepEventKindTags: array[StepEventKind, byte] = [
  sekAbsoluteStep: TagAbsoluteStep,
  sekDeltaStep: TagDeltaStep,
  sekRaise: TagRaise,
  sekCatch: TagCatch,
  sekThreadSwitch: TagThreadSwitch,
  sekThreadStart: TagThreadStart,
  sekThreadExit: TagThreadExit,
  sekDeltaColumn: TagDeltaColumn,
  sekSourceReload: TagSourceReload,
]

const
  PositionKinds = {sekAbsoluteStep, sekDeltaStep}
  ThreadKinds = {sekThreadSwitch, sekThreadStart, sekThreadExit}
  FieldKinds = {sekRaise, sekCatch, sekSourceReload}

proc encodeStepResult*(s: StepResponse): Result[seq[byte], string] =
  ## Encode a step result: ``step_index``, ``event_kind`` (the exec record's
  ## tag), ``thread_id``, all varints, then by kind: a position record's
  ## absolute ``global_position_index``; nothing for a thread record;
  ## ``Raise``, ``Catch`` and ``SourceReload`` fields as ``steps.dat``
  ## encodes them. Other kinds have no StepResult form and are refused.
  var buf: seq[byte]
  buf.add(byte(rsStepResult))
  encodeVarint(s.stepIndex, buf)
  encodeVarint(uint64(StepEventKindTags[s.eventKind]), buf)
  encodeVarint(s.threadId, buf)
  if s.eventKind in PositionKinds:
    encodeVarint(s.globalPositionIndex, buf)
  elif s.eventKind in ThreadKinds:
    discard
  elif s.eventKind in FieldKinds:
    if s.fields.kind != s.eventKind:
      return err("StepResult of kind " & $s.eventKind & " given fields of " &
        $s.fields.kind)
    var rec: seq[byte]
    encodeStepEvent(s.fields, rec)
    buf.add(rec.toOpenArray(1, rec.len - 1))  # the fields, without the tag
  else:
    return err("no StepResult form for a " & $s.eventKind & " record")
  ok(buf)

proc decodeStepFieldsQ(buf: openArray[byte], pos: var int,
    kind: StepEventKind): Result[StepEvent, QueryDecodeError] =
  ## The fields of a ``Raise``, ``Catch`` or ``SourceReload`` record, laid
  ## out as ``steps.dat`` encodes them after the tag (`encodeStepEvent`).
  ## Every length and count is bounded by `readLengthQ`.
  case kind
  of sekRaise:
    let typeId = ? readVarintQ(buf, pos, "raise exception type id")
    let msg = ? readBytesQ(buf, pos, "raise message")
    ok(StepEvent(kind: sekRaise, exceptionTypeId: typeId, message: msg))
  of sekCatch:
    let typeId = ? readVarintQ(buf, pos, "catch exception type id")
    ok(StepEvent(kind: sekCatch, catchExceptionTypeId: typeId))
  of sekSourceReload:
    let ordinal = ? readVarintQ(buf, pos, "source reload ordinal")
    # A change is three varints, at least three bytes.
    let count = ? readLengthQ(buf, pos, "source reload change count",
      minItemBytes = 3)
    var changed = newSeq[SourceReloadChange](count)
    for i in 0 ..< count:
      changed[i].oldPathId = ? readVarintQ(buf, pos, "source reload old id")
      changed[i].newPathId = ? readVarintQ(buf, pos, "source reload new id")
      changed[i].generation = ? readVarintQ(buf, pos,
        "source reload generation")
    let inFlight = ? readVarintQ(buf, pos, "source reload in-flight frames")
    ok(StepEvent(kind: sekSourceReload, reloadOrdinal: ordinal,
      changed: changed, inFlightFrames: inFlight))
  else:
    qerr(qdeMalformed, "no StepResult fields for a " & $kind & " record")

proc decodeStepResponse*(buf: openArray[byte],
    pos: var int): Result[StepResponse, QueryDecodeError] =
  ## Decode a step result body (after the type byte has been consumed).
  let idx = ? readVarintQ(buf, pos, "step step_index")
  let tag = ? readVarintQ(buf, pos, "step event_kind")
  var kind: StepEventKind
  var found = false
  for k in StepEventKind:
    if uint64(StepEventKindTags[k]) == tag:
      kind = k
      found = true
  if not found:
    return qerr(qdeMalformed, "step event_kind: unknown exec record tag " &
      $tag)
  let tid = ? readVarintQ(buf, pos, "step thread_id")
  var s = StepResponse(stepIndex: idx, eventKind: kind, threadId: tid)
  if kind in PositionKinds:
    s.globalPositionIndex = ? readVarintQ(buf, pos,
      "step global_position_index")
  elif kind in ThreadKinds:
    discard
  elif kind in FieldKinds:
    s.fields = ? decodeStepFieldsQ(buf, pos, kind)
  else:
    return qerr(qdeMalformed, "step event_kind: no StepResult form for a " &
      $kind & " record")
  ok(s)

proc stepResultFor*(r: var ExecStreamReader, stepIndex: uint64,
    threadId: uint64): Result[StepResponse, string] =
  ## The ``StepResult`` for exec record ``stepIndex``. A position record
  ## carries its absolute ``global_position_index``, resolved through its
  ## chunk's cursor (`eventPosition`), so a ``DeltaStep`` is never answered
  ## with its delta. A thread record's ``thread_id`` is the thread it names;
  ## any other record's is ``threadId``, the thread the server attributes it
  ## to. ``Raise``, ``Catch`` and ``SourceReload`` carry the record.
  let ev = ? r.readEvent(stepIndex)
  var s = StepResponse(stepIndex: stepIndex, eventKind: ev.kind,
    threadId: threadId)
  case ev.kind
  of sekAbsoluteStep, sekDeltaStep:
    s.globalPositionIndex = ? r.eventPosition(stepIndex)
  of sekThreadSwitch: s.threadId = ev.threadId
  of sekThreadStart: s.threadId = ev.startThreadId
  of sekThreadExit: s.threadId = ev.exitThreadId
  of sekRaise, sekCatch, sekSourceReload: s.fields = ev
  of sekDeltaColumn:
    return err("exec record " & $stepIndex &
      " is a DeltaColumn, which has no StepResult form")
  ok(s)

proc encodePong*(nonce: uint64): seq[byte] =
  ## Encode a pong response.
  var buf: seq[byte]
  buf.add(byte(rsPong))
  encodeVarint(nonce, buf)
  result = buf

proc decodePongResponse*(buf: openArray[byte], pos: var int): Result[PongResponse, string] =
  ## Decode a pong response body (after the type byte has been consumed).
  let nonceRes = decodeVarint(buf, pos)
  if nonceRes.isErr: return err("pong nonce: " & nonceRes.error)
  ok(PongResponse(nonce: nonceRes.get()))

proc encodeBlockData*(blockId: uint64, data: openArray[byte]): seq[byte] =
  ## Encode a block data response.
  var buf: seq[byte]
  buf.add(byte(rsBlockData))
  encodeVarint(blockId, buf)
  encodeBytes(data, buf)
  result = buf

proc decodeBlockDataResponse*(buf: openArray[byte], pos: var int): Result[(uint64, seq[byte]), string] =
  ## Decode a block data response body (after the type byte).
  ## Returns (blockId, data).
  let blockIdRes = decodeVarint(buf, pos)
  if blockIdRes.isErr: return err("blockData blockId: " & blockIdRes.error)
  let dataRes = decodeBytes(buf, pos)
  if dataRes.isErr: return err("blockData data: " & dataRes.error)
  ok((blockIdRes.get(), dataRes.get()))

proc responseTypeByte*(buf: openArray[byte]): Result[ResponseType, string] =
  ## Read the response type byte from a response payload.
  if buf.len < 1:
    return err("empty response")
  let b = buf[0]
  case b
  of 0x81: ok(rsBlockData)
  of 0x82: ok(rsRangeData)
  of 0x83: ok(rsMetadataResult)
  of 0x84: ok(rsStepResult)
  of 0x85: ok(rsValuesResult)
  of 0x86: ok(rsCallResult)
  of 0x87: ok(rsEventsResult)
  of 0x88: ok(rsAuthResult)
  of 0x89: ok(rsPong)
  of 0xFE: ok(rsError)
  else: err("unknown response type: 0x" & $int(b))
