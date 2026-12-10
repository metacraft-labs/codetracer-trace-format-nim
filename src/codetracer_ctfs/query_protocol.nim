{.push raises: [].}

## Storage Query Protocol definitions (M49).
##
## Defines message types, request/response enums, and serialization
## helpers for the CTFS remote query protocol.
##
## This module contains only the protocol definition and serialization.
## No networking code is included.
##
## Session negotiation: the client's ``Authenticate`` names the protocol
## version it speaks and the response compression it wants; the server's
## ``AuthResult`` answers with the version and compression it selected
## (`negotiateSession`). A client version of 0 is answered with status
## `AuthStatusUnsupportedVersion` (4). Once an ``AuthResult`` selects
## `cfZstd`, every later response payload travels as one Zstd frame
## (`wrapResponse` / `unwrapResponse`); the ``AuthResult`` itself never does.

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
    ## Response compression, one byte on the wire.
    cfNone = 0x00
    cfZstd = 0x01

const
  QueryProtocolVersion*: uint64 = 1
    ## The protocol version this implementation speaks. Version 0 is the
    ## unversioned protocol and is refused.

  AuthStatusUnsupportedVersion*: uint64 = 4
    ## ``AuthResult`` status for a client whose version the server does not
    ## speak (a client version of 0).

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
    ## Wire: ``version: varint``, ``compression: u8``, ``token: bytes``.
    version*: uint64
    compression*: CompressionFlag
    token*: seq[byte]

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
    totalSteps*: uint64
      ## Step records only (``AbsoluteStep`` and ``DeltaStep``).
    execRecords*: uint64
      ## Every exec record, steps or not: the index space of ``QueryStep``,
      ## ``QueryValues`` and the other per-record queries.
    recorderId*: string

  PongResponse* = object
    nonce*: uint64

  AuthResponse* = object
    status*: uint64
    message*: string
    version*: uint64
      ## The protocol version the server selected (its own on a refusal).
    compression*: CompressionFlag
      ## The compression every later response uses.

  StepResponse* = object
    stepIndex*: uint64
    eventKind*: StepEventKind
      ## On the wire, the exec record's tag (``trace-events.md``).
    threadId*: uint64
    globalPositionIndex*: uint64
      ## Always absolute: a ``DeltaStep`` is resolved against its chunk's
      ## cursor before it is sent.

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

proc byteToCompression*(b: byte): Result[CompressionFlag, string] =
  case b
  of 0x00: ok(cfNone)
  of 0x01: ok(cfZstd)
  else: err("unknown compression flag: 0x" & $int(b))

proc decodeCompression(buf: openArray[byte],
    pos: var int): Result[CompressionFlag, string] =
  if pos >= buf.len:
    return err("missing compression byte")
  let c = ? byteToCompression(buf[pos])
  pos += 1
  ok(c)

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
    buf.add(byte(ord(req.authenticate.compression)))
    encodeBytes(req.authenticate.token, buf)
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
    let compRes = decodeCompression(buf, pos)
    if compRes.isErr: return err("Authenticate compression: " & compRes.error)
    let tokenRes = decodeBytes(buf, pos)
    if tokenRes.isErr: return err("Authenticate token: " & tokenRes.error)
    var req = Request(kind: rkAuthenticate)
    req.authenticate = AuthenticateRequest(version: versionRes.get(),
      compression: compRes.get(), token: tokenRes.get())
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
  ## ``message: string``, ``version: varint``, ``compression: u8``.
  var buf: seq[byte]
  buf.add(byte(rsAuthResult))
  encodeVarint(status, buf)
  encodeString(message, buf)
  encodeVarint(version, buf)
  buf.add(byte(ord(compression)))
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
  ok(AuthResponse(status: statusRes.get(), message: msgRes.get(),
    version: versionRes.get(), compression: compRes.get()))

proc negotiateSession*(req: AuthenticateRequest,
    serverVersion: uint64 = QueryProtocolVersion,
    zstdAvailable = true): Result[SessionParams, AuthResponse] =
  ## The server's side of the handshake, before the token is checked.
  ##
  ## A client version of 0 is refused: the error is the ``AuthResult`` to
  ## send, status `AuthStatusUnsupportedVersion`, carrying the server's
  ## version and no compression. Otherwise the session speaks the lower of
  ## the two versions and uses Zstd only when the client asked for it and
  ## the server has it.
  if req.version == 0:
    return err(AuthResponse(status: AuthStatusUnsupportedVersion,
      message: "unsupported protocol version 0; server speaks " &
        $serverVersion,
      version: serverVersion, compression: cfNone))
  let compression =
    if req.compression == cfZstd and zstdAvailable: cfZstd else: cfNone
  ok(SessionParams(version: min(req.version, serverVersion),
    compression: compression))

# ---------------------------------------------------------------------------
# Response compression
# ---------------------------------------------------------------------------

const MaxUnwrappedResponseBytes* = int(high(uint32))
  ## The largest response a frame can carry uncompressed (its length is a
  ## ``u32``), and so the default ceiling on an unwrapped Zstd response.

proc wrapResponse*(payload: openArray[byte],
    compression: CompressionFlag): Result[seq[byte], string] =
  ## The frame payload for a response once the session's compression is
  ## known: the response itself under `cfNone`, one Zstd frame of it under
  ## `cfZstd`.
  case compression
  of cfNone:
    ok(@payload)
  of cfZstd:
    let bound = ZSTD_compressBound(csize_t(payload.len))
    var dst = newSeq[byte](int(bound))
    let src = if payload.len == 0: nil else: unsafeAddr payload[0]
    let written = ZSTD_compress(addr dst[0], csize_t(dst.len), src,
      csize_t(payload.len), 3)
    if ZSTD_isError(written) != 0:
      return err("zstd compress failed: " & $ZSTD_getErrorName(written))
    dst.setLen(int(written))
    ok(dst)

proc unwrapResponse*(payload: openArray[byte], compression: CompressionFlag,
    maxBytes: int = MaxUnwrappedResponseBytes): Result[seq[byte], string] =
  ## Inverse of `wrapResponse`. Under `cfZstd` the payload must be exactly
  ## one Zstd frame that records its content size, at most ``maxBytes``.
  case compression
  of cfNone:
    ok(@payload)
  of cfZstd:
    if payload.len == 0:
      return err("empty response where a Zstd frame was expected")
    let src = unsafeAddr payload[0]
    let frameLen = ZSTD_findFrameCompressedSize(src, csize_t(payload.len))
    if ZSTD_isError(frameLen) != 0:
      return err("response is not a Zstd frame: " &
        $ZSTD_getErrorName(frameLen))
    if int(frameLen) != payload.len:
      return err("response has " & $(payload.len - int(frameLen)) &
        " bytes after its Zstd frame")
    let size = ZSTD_getFrameContentSize(src, csize_t(payload.len))
    if size == ZSTD_CONTENTSIZE_UNKNOWN or size == ZSTD_CONTENTSIZE_ERROR:
      return err("Zstd response frame does not record its content size")
    if size > culonglong(maxBytes):
      return err("Zstd response of " & $uint64(size) &
        " bytes exceeds the limit of " & $maxBytes)
    var dst = newSeq[byte](int(size))
    let dstPtr = if dst.len == 0: nil else: addr dst[0]
    let n = zstdDecompressShared(dstPtr, csize_t(dst.len), src,
      csize_t(payload.len))
    if ZSTD_isError(n) != 0:
      return err("zstd decompress failed: " & $ZSTD_getErrorName(n))
    if int(n) != dst.len:
      return err("Zstd response decompressed to " & $uint64(n) &
        " bytes, frame header says " & $dst.len)
    ok(dst)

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
  ## Encode a metadata result: ``program``, ``workdir``, ``args``,
  ## ``paths``, ``total_steps``, ``exec_records``, ``recorder_id``.
  var buf: seq[byte]
  buf.add(byte(rsMetadataResult))
  encodeString(m.program, buf)
  encodeString(m.workdir, buf)
  encodeStringList(m.args, buf)
  encodeStringList(m.paths, buf)
  encodeVarint(m.totalSteps, buf)
  encodeVarint(m.execRecords, buf)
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
  field(m.totalSteps, decodeVarint(buf, pos), "total_steps")
  field(m.execRecords, decodeVarint(buf, pos), "exec_records")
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

proc encodeStepResult*(s: StepResponse): seq[byte] =
  ## Encode a step result: ``step_index``, ``event_kind`` (the exec record's
  ## tag), ``thread_id``, ``global_position_index`` (absolute), all varints.
  var buf: seq[byte]
  buf.add(byte(rsStepResult))
  encodeVarint(s.stepIndex, buf)
  encodeVarint(uint64(StepEventKindTags[s.eventKind]), buf)
  encodeVarint(s.threadId, buf)
  encodeVarint(s.globalPositionIndex, buf)
  result = buf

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
  let gpi = decodeVarint(buf, pos)
  if gpi.isErr: return err("step global_position_index: " & gpi.error)
  ok(StepResponse(stepIndex: idx.get(), eventKind: kind, threadId: tid.get(),
    globalPositionIndex: gpi.get()))

proc stepResultFor*(r: var ExecStreamReader, stepIndex: uint64,
    threadId: uint64): Result[StepResponse, string] =
  ## The ``StepResult`` for exec record ``stepIndex``: its kind and its
  ## absolute ``global_position_index``, resolved through its chunk's cursor
  ## (`eventPosition`), so a ``DeltaStep`` is never answered with its delta.
  ## ``threadId`` is the thread the server attributes the record to.
  let ev = ? r.readEvent(stepIndex)
  let position = ? r.eventPosition(stepIndex)
  ok(StepResponse(stepIndex: stepIndex, eventKind: ev.kind,
    threadId: threadId, globalPositionIndex: position))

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
