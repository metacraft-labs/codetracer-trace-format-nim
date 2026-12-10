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
  let length = int(lenRes.get())
  if pos + length > buf.len:
    return err("bytes length exceeds buffer: need " & $length &
      " have " & $(buf.len - pos))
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

proc decodeCompression(buf: openArray[byte],
    pos: var int): Result[CompressionFlag, string] =
  ## An ``AuthResult`` compression: a varint, 0 or 1.
  let v = ? decodeVarint(buf, pos)
  case v
  of 0: ok(cfNone)
  of 1: ok(cfZstd)
  else: err("unknown compression: " & $v)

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

proc decodeAuthResponse*(buf: openArray[byte], pos: var int): Result[AuthResponse, string] =
  ## Decode an auth response body (after the type byte has been consumed).
  let statusRes = decodeVarint(buf, pos)
  if statusRes.isErr: return err("auth status: " & statusRes.error)
  let msgRes = decodeString(buf, pos)
  if msgRes.isErr: return err("auth message: " & msgRes.error)
  let versionRes = decodeVarint(buf, pos)
  if versionRes.isErr: return err("auth version: " & versionRes.error)
  let compRes = decodeCompression(buf, pos)
  if compRes.isErr: return err("auth compression: " & compRes.error)
  if statusRes.get() != AuthStatusOk and compRes.get() != cfNone:
    return err("auth compression: an AuthResult with status " &
      $statusRes.get() & " selects a compression")
  ok(AuthResponse(status: statusRes.get(), message: msgRes.get(),
    version: versionRes.get(), compression: compRes.get()))

proc checkAuthResult*(offered: uint64,
    a: AuthResponse): Result[void, string] =
  ## The client's check of an ``AuthResult`` against the compressions it
  ## offered: the server never selects one the client did not offer.
  if a.compression == cfZstd and (offered and CompressionZstdBit) == 0:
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

  MaxUnwrappedResponseBytes* = int(high(uint32))
    ## The largest response a frame can carry uncompressed (its length is a
    ## ``u32``), and so the default ceiling on an unwrapped Zstd response.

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
    maxBytes: int = MaxUnwrappedResponseBytes): Result[seq[byte], string] =
  ## Inverse of `wrapResponse`: the response (message type and fields).
  ##
  ## Under a Zstd session the first byte is the flag; any flag but ``0x00``
  ## and ``0x01`` is refused. A ``0x01`` body is Zstd data that must
  ## decompress, whole, to at most ``maxBytes``; a frame need not record its
  ## content size.
  case session
  of cfNone:
    return ok(@payload)
  of cfZstd:
    discard
  if payload.len == 0:
    return err("response has no compression flag")
  case payload[0]
  of 0x00:
    return ok(@(payload.toOpenArray(1, payload.len - 1)))
  of 0x01:
    discard
  else:
    return err("unknown compression flag: 0x" & $int(payload[0]))
  if payload.len == 1:
    return err("Zstd response has no data")
  let src = unsafeAddr payload[1]
  let srcLen = csize_t(payload.len - 1)
  let size = ZSTD_getFrameContentSize(src, srcLen)
  if size == ZSTD_CONTENTSIZE_ERROR:
    return err("response is not Zstd data")
  var capacity: int
  var exact = false
  if size != ZSTD_CONTENTSIZE_UNKNOWN:
    if size > culonglong(maxBytes):
      return err("Zstd response of " & $uint64(size) &
        " bytes exceeds the limit of " & $maxBytes)
    capacity = int(size)
    # Exact only when the data is a single frame; concatenated frames
    # grow below like an unknown size.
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
      return err("zstd decompress failed: " & $ZSTD_getErrorName(n))
    if capacity >= maxBytes:
      return err("Zstd response exceeds the limit of " & $maxBytes &
        " bytes")
    capacity = if capacity > maxBytes div 2: maxBytes else: capacity * 2

# ---------------------------------------------------------------------------
# MetadataResult / StepResult
# ---------------------------------------------------------------------------

proc encodeStringList(items: openArray[string], buf: var seq[byte]) =
  encodeVarint(uint64(items.len), buf)
  for it in items:
    encodeString(it, buf)

proc decodeStringList(buf: openArray[byte],
    pos: var int): Result[seq[string], string] =
  let n = ? decodeVarint(buf, pos)
  # Every string takes at least its one-byte length.
  if n > uint64(buf.len - pos):
    return err("list of " & $n & " strings exceeds buffer")
  var items = newSeqOfCap[string](int(n))
  for _ in 0'u64 ..< n:
    items.add(? decodeString(buf, pos))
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
    pos: var int): Result[MetadataResponse, string] =
  ## Decode a metadata result body (after the type byte has been consumed).
  var m: MetadataResponse
  template field(dest, call, what: untyped) =
    let r = call
    if r.isErr: return err("metadata " & what & ": " & r.error)
    dest = r.get()
  field(m.program, decodeString(buf, pos), "program")
  field(m.workdir, decodeString(buf, pos), "workdir")
  field(m.args, decodeStringList(buf, pos), "args")
  field(m.paths, decodeStringList(buf, pos), "paths")
  field(m.execRecords, decodeVarint(buf, pos), "exec_records")
  field(m.totalSteps, decodeVarint(buf, pos), "total_steps")
  field(m.recorderId, decodeString(buf, pos), "recorder_id")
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

proc decodeStepResponse*(buf: openArray[byte],
    pos: var int): Result[StepResponse, string] =
  ## Decode a step result body (after the type byte has been consumed).
  let idx = decodeVarint(buf, pos)
  if idx.isErr: return err("step step_index: " & idx.error)
  let tag = decodeVarint(buf, pos)
  if tag.isErr: return err("step event_kind: " & tag.error)
  var kind: StepEventKind
  var found = false
  for k in StepEventKind:
    if uint64(StepEventKindTags[k]) == tag.get():
      kind = k
      found = true
  if not found:
    return err("step event_kind: unknown exec record tag " & $tag.get())
  let tid = decodeVarint(buf, pos)
  if tid.isErr: return err("step thread_id: " & tid.error)
  var s = StepResponse(stepIndex: idx.get(), eventKind: kind,
    threadId: tid.get())
  if kind in PositionKinds:
    let gpi = decodeVarint(buf, pos)
    if gpi.isErr: return err("step global_position_index: " & gpi.error)
    s.globalPositionIndex = gpi.get()
  elif kind in ThreadKinds:
    discard
  elif kind in FieldKinds:
    # The fields are the record as steps.dat holds it, minus its tag.
    var rec = newSeqOfCap[byte](1 + buf.len - pos)
    rec.add(StepEventKindTags[kind])
    rec.add(buf.toOpenArray(pos, buf.len - 1))
    var recPos = 0
    let ev = decodeStepEvent(rec, recPos, allowSourceReload = true)
    if ev.isErr: return err("step " & $kind & " fields: " & ev.error)
    s.fields = ev.get()
    pos += recPos - 1
  else:
    return err("step event_kind: no StepResult form for a " & $kind &
      " record")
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
