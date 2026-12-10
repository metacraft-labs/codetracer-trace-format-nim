{.push raises: [].}

## M23c: Integration test for the smart query protocol (M49).
##
## Tests round-trip serialization/deserialization for all request/response
## types, error responses, and frame encoding/decoding.
## No networking — pure protocol serialization tests, plus one StepResult
## built from a real exec stream.

import results
import codetracer_ctfs/query_protocol
import codetracer_ctfs/container
import codetracer_trace_writer/step_encoding
import codetracer_trace_writer/exec_stream

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

proc assertEq[T](a, b: T, msg: string) =
  doAssert a == b, msg & ": expected " & $b & ", got " & $a

# ---------------------------------------------------------------------------
# test_fetch_block_roundtrip
# ---------------------------------------------------------------------------

proc test_fetch_block_roundtrip() {.raises: [].} =
  var req = Request(kind: rkFetchBlock)
  req.fetchBlock = FetchBlockRequest(blockId: 42)

  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkFetchBlock, "kind")
  assertEq(r.fetchBlock.blockId, 42'u64, "blockId")

  echo "PASS: test_fetch_block_roundtrip"

# ---------------------------------------------------------------------------
# test_fetch_range_roundtrip
# ---------------------------------------------------------------------------

proc test_fetch_range_roundtrip() {.raises: [].} =
  var req = Request(kind: rkFetchRange)
  req.fetchRange = FetchRangeRequest(blockId: 100, count: 10)

  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkFetchRange, "kind")
  assertEq(r.fetchRange.blockId, 100'u64, "blockId")
  assertEq(r.fetchRange.count, 10'u64, "count")

  echo "PASS: test_fetch_range_roundtrip"

# ---------------------------------------------------------------------------
# test_query_metadata_roundtrip
# ---------------------------------------------------------------------------

proc test_query_metadata_roundtrip() {.raises: [].} =
  let req = Request(kind: rkQueryMetadata)
  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  assertEq(decoded.get().kind, rkQueryMetadata, "kind")

  echo "PASS: test_query_metadata_roundtrip"

# ---------------------------------------------------------------------------
# test_query_step_roundtrip
# ---------------------------------------------------------------------------

proc test_query_step_roundtrip() {.raises: [].} =
  var req = Request(kind: rkQueryStep)
  req.queryStep = QueryStepRequest(stepIndex: 999999)

  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkQueryStep, "kind")
  assertEq(r.queryStep.stepIndex, 999999'u64, "stepIndex")

  echo "PASS: test_query_step_roundtrip"

# ---------------------------------------------------------------------------
# test_query_values_roundtrip
# ---------------------------------------------------------------------------

proc test_query_values_roundtrip() {.raises: [].} =
  var req = Request(kind: rkQueryValues)
  req.queryValues = QueryValuesRequest(stepIndex: 12345)

  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkQueryValues, "kind")
  assertEq(r.queryValues.stepIndex, 12345'u64, "stepIndex")

  echo "PASS: test_query_values_roundtrip"

# ---------------------------------------------------------------------------
# test_query_call_roundtrip
# ---------------------------------------------------------------------------

proc test_query_call_roundtrip() {.raises: [].} =
  var req = Request(kind: rkQueryCall)
  req.queryCall = QueryCallRequest(callKey: 0xDEADBEEF'u64)

  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkQueryCall, "kind")
  assertEq(r.queryCall.callKey, 0xDEADBEEF'u64, "callKey")

  echo "PASS: test_query_call_roundtrip"

# ---------------------------------------------------------------------------
# test_query_events_roundtrip
# ---------------------------------------------------------------------------

proc test_query_events_roundtrip() {.raises: [].} =
  var req = Request(kind: rkQueryEvents)
  req.queryEvents = QueryEventsRequest(start: 500, count: 100)

  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkQueryEvents, "kind")
  assertEq(r.queryEvents.start, 500'u64, "start")
  assertEq(r.queryEvents.count, 100'u64, "count")

  echo "PASS: test_query_events_roundtrip"

# ---------------------------------------------------------------------------
# test_authenticate_roundtrip
# ---------------------------------------------------------------------------

proc test_authenticate_roundtrip() {.raises: [].} =
  ## Authenticate carries version, compression and token, in that order.
  var req = Request(kind: rkAuthenticate)
  req.authenticate = AuthenticateRequest(version: 300, compression: cfZstd,
    token: @[0x01'u8, 0x02, 0x03, 0xFF])

  let encoded = encodeRequest(req)
  # type, varint(300) = AC 02, compression, token length, token
  doAssert encoded == @[0x08'u8, 0xAC, 0x02, 0x01, 0x04, 0x01, 0x02, 0x03,
    0xFF], "Authenticate wire layout: " & $encoded
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkAuthenticate, "kind")
  assertEq(r.authenticate.version, 300'u64, "version")
  assertEq(r.authenticate.compression, cfZstd, "compression")
  doAssert r.authenticate.token == @[0x01'u8, 0x02, 0x03, 0xFF],
    "token mismatch"

  # An unknown compression value is refused, not read as some other flag.
  var bad = encoded
  bad[3] = 0x02
  doAssert decodeRequest(bad).isErr, "compression 0x02 must be refused"

  echo "PASS: test_authenticate_roundtrip"

# ---------------------------------------------------------------------------
# test_ping_roundtrip
# ---------------------------------------------------------------------------

proc test_ping_roundtrip() {.raises: [].} =
  var req = Request(kind: rkPing)
  req.ping = PingRequest(nonce: 0xCAFEBABE'u64)

  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkPing, "kind")
  assertEq(r.ping.nonce, 0xCAFEBABE'u64, "nonce")

  echo "PASS: test_ping_roundtrip"

# ---------------------------------------------------------------------------
# test_error_response
# ---------------------------------------------------------------------------

proc test_error_response() {.raises: [].} =
  let encoded = encodeError(
    reqType = uint64(requestKindToByte(rkFetchBlock)),
    code = ecOutOfRange,
    message = "block 999 out of range"
  )

  # First byte should be the error response type
  assertEq(encoded[0], byte(rsError), "response type byte")

  # Decode it
  let rtRes = responseTypeByte(encoded)
  doAssert rtRes.isOk, "responseTypeByte failed"
  assertEq(rtRes.get(), rsError, "response type")

  var pos = 1  # skip type byte
  let errRes = decodeErrorResponse(encoded, pos)
  doAssert errRes.isOk, "decodeErrorResponse failed: " & errRes.error
  let e = errRes.get()
  assertEq(e.requestType, uint64(requestKindToByte(rkFetchBlock)), "reqType")
  assertEq(e.errorCode, uint64(ecOutOfRange), "errorCode")
  doAssert e.message == "block 999 out of range", "message mismatch: " & e.message

  echo "PASS: test_error_response"

# ---------------------------------------------------------------------------
# test_auth_response
# ---------------------------------------------------------------------------

proc test_auth_response() {.raises: [].} =
  ## AuthResult carries status, message, version and compression.
  let encoded = encodeAuthResult(status = 1, message = "authenticated",
    version = 2, compression = cfZstd)

  let rtRes = responseTypeByte(encoded)
  doAssert rtRes.isOk
  assertEq(rtRes.get(), rsAuthResult, "response type")

  var pos = 1
  let authRes = decodeAuthResponse(encoded, pos)
  doAssert authRes.isOk, "decodeAuthResponse failed: " & authRes.error
  let a = authRes.get()
  assertEq(a.status, 1'u64, "status")
  doAssert a.message == "authenticated", "message mismatch: " & a.message
  assertEq(a.version, 2'u64, "version")
  assertEq(a.compression, cfZstd, "compression")
  assertEq(pos, encoded.len, "whole AuthResult consumed")

  let plain = encodeAuthResult(status = 0, message = "", version = 1,
    compression = cfNone)
  pos = 1
  let p = decodeAuthResponse(plain, pos)
  doAssert p.isOk, "decodeAuthResponse failed: " & p.error
  assertEq(p.get().version, 1'u64, "version")
  assertEq(p.get().compression, cfNone, "compression")

  # A truncated AuthResult (no compression byte) is refused.
  pos = 1
  doAssert decodeAuthResponse(encoded[0 ..< encoded.len - 1], pos).isErr,
    "AuthResult without compression must be refused"

  echo "PASS: test_auth_response"

# ---------------------------------------------------------------------------
# test_pong_response
# ---------------------------------------------------------------------------

proc test_pong_response() {.raises: [].} =
  let encoded = encodePong(nonce = 0xCAFEBABE'u64)

  let rtRes = responseTypeByte(encoded)
  doAssert rtRes.isOk
  assertEq(rtRes.get(), rsPong, "response type")

  var pos = 1
  let pongRes = decodePongResponse(encoded, pos)
  doAssert pongRes.isOk, "decodePongResponse failed: " & pongRes.error
  assertEq(pongRes.get().nonce, 0xCAFEBABE'u64, "nonce")

  echo "PASS: test_pong_response"

# ---------------------------------------------------------------------------
# test_block_data_response
# ---------------------------------------------------------------------------

proc test_block_data_response() {.raises: [].} =
  let blockData = @[0xAA'u8, 0xBB, 0xCC, 0xDD]
  let encoded = encodeBlockData(blockId = 7, data = blockData)

  let rtRes = responseTypeByte(encoded)
  doAssert rtRes.isOk
  assertEq(rtRes.get(), rsBlockData, "response type")

  var pos = 1
  let bdRes = decodeBlockDataResponse(encoded, pos)
  doAssert bdRes.isOk, "decodeBlockDataResponse failed: " & bdRes.error
  let (bid, bdata) = bdRes.get()
  assertEq(bid, 7'u64, "blockId")
  doAssert bdata == blockData, "block data mismatch"

  echo "PASS: test_block_data_response"

# ---------------------------------------------------------------------------
# test_frame_encoding
# ---------------------------------------------------------------------------

proc test_frame_encoding() {.raises: [].} =
  let payload = @[0x01'u8, 0x02, 0x03, 0x04, 0x05]
  let frame = encodeFrame(payload)

  # Frame should be 4 (header) + 5 (payload) = 9 bytes
  assertEq(frame.len, 9, "frame length")

  # Decode the length from the header
  let lenRes = decodeFrameLength(frame)
  doAssert lenRes.isOk, "decodeFrameLength failed"
  assertEq(lenRes.get(), 5'u32, "payload length")

  # Verify payload bytes are intact
  for i in 0 ..< payload.len:
    assertEq(frame[4 + i], payload[i], "payload byte " & $i)

  echo "PASS: test_frame_encoding"

# ---------------------------------------------------------------------------
# test_frame_short_header
# ---------------------------------------------------------------------------

proc test_frame_short_header() {.raises: [].} =
  let short = @[0x01'u8, 0x02]
  let lenRes = decodeFrameLength(short)
  doAssert lenRes.isErr, "should fail on short header"

  echo "PASS: test_frame_short_header"

# ---------------------------------------------------------------------------
# test_empty_request_decode
# ---------------------------------------------------------------------------

proc test_empty_request_decode() {.raises: [].} =
  let empty: seq[byte] = @[]
  let res = decodeRequest(empty)
  doAssert res.isErr, "should fail on empty buffer"

  echo "PASS: test_empty_request_decode"

# ---------------------------------------------------------------------------
# test_unknown_request_type
# ---------------------------------------------------------------------------

proc test_unknown_request_type() {.raises: [].} =
  let bad = @[0xFF'u8, 0x00]
  let res = decodeRequest(bad)
  doAssert res.isErr, "should fail on unknown type byte"

  echo "PASS: test_unknown_request_type"

# ---------------------------------------------------------------------------
# test_large_varint_roundtrip
# ---------------------------------------------------------------------------

proc test_large_varint_roundtrip() {.raises: [].} =
  ## Test with max uint64 value to ensure varint handles large values.
  var req = Request(kind: rkFetchBlock)
  req.fetchBlock = FetchBlockRequest(blockId: high(uint64))

  let encoded = encodeRequest(req)
  let decoded = decodeRequest(encoded)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  assertEq(decoded.get().fetchBlock.blockId, high(uint64), "max uint64 blockId")

  echo "PASS: test_large_varint_roundtrip"

# ---------------------------------------------------------------------------
# test_framed_request_roundtrip
# ---------------------------------------------------------------------------

proc test_framed_request_roundtrip() {.raises: [].} =
  ## Encode a request, wrap in frame, decode frame length, extract payload,
  ## decode request — full protocol path.
  var req = Request(kind: rkQueryEvents)
  req.queryEvents = QueryEventsRequest(start: 1000, count: 50)

  let payload = encodeRequest(req)
  let frame = encodeFrame(payload)

  # Decode frame
  let lenRes = decodeFrameLength(frame)
  doAssert lenRes.isOk
  let payloadLen = int(lenRes.get())

  # Extract payload from frame
  var extractedPayload = newSeq[byte](payloadLen)
  for i in 0 ..< payloadLen:
    extractedPayload[i] = frame[4 + i]

  # Decode request from payload
  let decoded = decodeRequest(extractedPayload)
  doAssert decoded.isOk, "decode failed: " & decoded.error
  let r = decoded.get()
  assertEq(r.kind, rkQueryEvents, "kind")
  assertEq(r.queryEvents.start, 1000'u64, "start")
  assertEq(r.queryEvents.count, 50'u64, "count")

  echo "PASS: test_framed_request_roundtrip"

# ---------------------------------------------------------------------------
# test_version_zero_gets_status_4
# ---------------------------------------------------------------------------

proc test_version_zero_gets_status_4() {.raises: [].} =
  ## A client that sends version 0 is answered with status 4 and the
  ## server's version; the session is not opened.
  let res = negotiateSession(AuthenticateRequest(version: 0,
    compression: cfZstd, token: @[0x01'u8]))
  doAssert res.isErr, "version 0 must not negotiate a session"
  let reply = res.error
  assertEq(reply.status, AuthStatusUnsupportedVersion, "status")
  assertEq(AuthStatusUnsupportedVersion, 4'u64, "status 4")
  assertEq(reply.version, QueryProtocolVersion, "server version")
  assertEq(reply.compression, cfNone, "no compression selected")

  let encoded = encodeAuthResponse(reply)
  var pos = 1
  let decoded = decodeAuthResponse(encoded, pos)
  doAssert decoded.isOk, "decodeAuthResponse failed: " & decoded.error
  assertEq(decoded.get().status, 4'u64, "status on the wire")
  assertEq(decoded.get().version, QueryProtocolVersion, "version on the wire")

  echo "PASS: test_version_zero_gets_status_4"

# ---------------------------------------------------------------------------
# test_negotiation_selects_version_and_compression
# ---------------------------------------------------------------------------

proc test_negotiation_selects_version_and_compression() {.raises: [].} =
  let z = negotiateSession(AuthenticateRequest(version: QueryProtocolVersion,
    compression: cfZstd))
  doAssert z.isOk, "current client must negotiate"
  assertEq(z.get().version, QueryProtocolVersion, "version")
  assertEq(z.get().compression, cfZstd, "zstd selected")

  let n = negotiateSession(AuthenticateRequest(version: QueryProtocolVersion,
    compression: cfNone))
  doAssert n.isOk
  assertEq(n.get().compression, cfNone, "none requested, none selected")

  let noZstd = negotiateSession(AuthenticateRequest(
    version: QueryProtocolVersion, compression: cfZstd), zstdAvailable = false)
  doAssert noZstd.isOk
  assertEq(noZstd.get().compression, cfNone,
    "a server without zstd selects none")

  let newer = negotiateSession(AuthenticateRequest(
    version: QueryProtocolVersion + 5, compression: cfNone))
  doAssert newer.isOk
  assertEq(newer.get().version, QueryProtocolVersion,
    "a newer client gets the server's version")

  echo "PASS: test_negotiation_selects_version_and_compression"

# ---------------------------------------------------------------------------
# test_zstd_wraps_responses_after_auth
# ---------------------------------------------------------------------------

proc test_zstd_wraps_responses_after_auth() {.raises: [].} =
  let meta = MetadataResponse(program: "prog", workdir: "/w",
    args: @["a", "b"], paths: @["/w/x.py"], totalSteps: 10,
    execRecords: 12, recorderId: "r")
  let payload = encodeMetadataResult(meta)

  let plain = wrapResponse(payload, cfNone)
  doAssert plain.isOk, plain.error
  doAssert plain.get() == payload, "cfNone leaves the response as is"

  let wrapped = wrapResponse(payload, cfZstd)
  doAssert wrapped.isOk, wrapped.error
  let w = wrapped.get()
  # A Zstd frame starts with the magic 28 B5 2F FD.
  doAssert w.len >= 4 and w[0] == 0x28 and w[1] == 0xB5 and w[2] == 0x2F and
    w[3] == 0xFD, "a cfZstd response is a Zstd frame"
  doAssert w != payload

  let unwrapped = unwrapResponse(w, cfZstd)
  doAssert unwrapped.isOk, unwrapped.error
  doAssert unwrapped.get() == payload, "unwrap restores the response"
  let rt = responseTypeByte(unwrapped.get())
  doAssert rt.isOk
  assertEq(rt.get(), rsMetadataResult, "response type after unwrap")

  doAssert unwrapResponse(w[0 ..< w.len - 1], cfZstd).isErr,
    "a truncated Zstd frame is refused"
  doAssert unwrapResponse(w & @[0x00'u8], cfZstd).isErr,
    "bytes after the Zstd frame are refused"
  doAssert unwrapResponse(payload, cfZstd).isErr,
    "an unwrapped response is refused once Zstd is selected"
  doAssert unwrapResponse(w, cfZstd, maxBytes = payload.len - 1).isErr,
    "a frame larger than the limit is refused"

  echo "PASS: test_zstd_wraps_responses_after_auth"

# ---------------------------------------------------------------------------
# test_metadata_result_roundtrip
# ---------------------------------------------------------------------------

proc test_metadata_result_roundtrip() {.raises: [].} =
  ## MetadataResult carries exec_records beside total_steps.
  let meta = MetadataResponse(program: "/usr/bin/python3",
    workdir: "/home/u", args: @["main.py", "--x"],
    paths: @["/home/u/main.py", "/home/u/lib.py"],
    totalSteps: 1000, execRecords: 1234, recorderId: "python")
  let encoded = encodeMetadataResult(meta)
  let rt = responseTypeByte(encoded)
  doAssert rt.isOk
  assertEq(rt.get(), rsMetadataResult, "response type")

  var pos = 1
  let d = decodeMetadataResponse(encoded, pos)
  doAssert d.isOk, "decodeMetadataResponse failed: " & d.error
  let m = d.get()
  doAssert m.program == meta.program and m.workdir == meta.workdir
  doAssert m.args == meta.args and m.paths == meta.paths
  assertEq(m.totalSteps, 1000'u64, "totalSteps")
  assertEq(m.execRecords, 1234'u64, "execRecords")
  doAssert m.recorderId == meta.recorderId
  assertEq(pos, encoded.len, "whole MetadataResult consumed")

  pos = 1
  doAssert decodeMetadataResponse(encoded[0 ..< encoded.len - 2], pos).isErr,
    "a truncated MetadataResult is refused"

  echo "PASS: test_metadata_result_roundtrip"

# ---------------------------------------------------------------------------
# test_step_result_roundtrip
# ---------------------------------------------------------------------------

proc test_step_result_roundtrip() {.raises: [].} =
  let step = StepResponse(stepIndex: 77, eventKind: sekDeltaStep,
    threadId: 3, globalPositionIndex: 0x1_0000_0000'u64)
  let encoded = encodeStepResult(step)
  assertEq(encoded[0], byte(rsStepResult), "response type byte")
  var pos = 1
  let d = decodeStepResponse(encoded, pos)
  doAssert d.isOk, "decodeStepResponse failed: " & d.error
  let s = d.get()
  assertEq(s.stepIndex, 77'u64, "stepIndex")
  assertEq(s.eventKind, sekDeltaStep, "eventKind")
  assertEq(s.threadId, 3'u64, "threadId")
  assertEq(s.globalPositionIndex, 0x1_0000_0000'u64, "globalPositionIndex")
  assertEq(pos, encoded.len, "whole StepResult consumed")

  # event_kind is the exec record's tag; an unknown tag is refused.
  let bad = @[byte(rsStepResult), 0x01, 0x7F, 0x00, 0x00]
  pos = 1
  doAssert decodeStepResponse(bad, pos).isErr, "unknown event kind refused"

  echo "PASS: test_step_result_roundtrip"

# ---------------------------------------------------------------------------
# test_step_result_for_delta_step_is_absolute
# ---------------------------------------------------------------------------

proc test_step_result_for_delta_step_is_absolute() {.raises: [].} =
  ## A StepResult answers with the decoded absolute position, never the
  ## DeltaStep's stored delta.
  var ctfs = createCtfs()
  let wRes = initExecStreamWriter(ctfs, chunkSize = 64)
  doAssert wRes.isOk, wRes.error
  var w = wRes.get()
  for ev in [
      StepEvent(kind: sekAbsoluteStep, globalLineIndex: 100_000),
      StepEvent(kind: sekDeltaStep, lineDelta: 5),
      StepEvent(kind: sekRaise, exceptionTypeId: 1,
        message: @[0x62'u8, 0x6F, 0x6F, 0x6D]),
      StepEvent(kind: sekDeltaStep, lineDelta: -3)]:
    let r = ctfs.writeEvent(w, ev)
    doAssert r.isOk, r.error
  let f = ctfs.flush(w)
  doAssert f.isOk, f.error
  let bytes = ctfs.toBytes()

  let rRes = initExecStreamReader(bytes)
  doAssert rRes.isOk, rRes.error
  var reader = rRes.get()

  # The writer stores step 1 as a delta: that is what this test is about.
  let raw = reader.readEvent(1)
  doAssert raw.isOk, raw.error
  assertEq(raw.get().kind, sekDeltaStep, "step 1 is stored as a DeltaStep")

  for (idx, kind, expected) in [(1'u64, sekDeltaStep, 100_005'u64),
                                (3'u64, sekDeltaStep, 100_002'u64),
                                (0'u64, sekAbsoluteStep, 100_000'u64)]:
    let sr = stepResultFor(reader, idx, threadId = 9)
    doAssert sr.isOk, sr.error
    let encoded = encodeStepResult(sr.get())
    var pos = 1
    let d = decodeStepResponse(encoded, pos)
    doAssert d.isOk, d.error
    let s = d.get()
    assertEq(s.stepIndex, idx, "stepIndex")
    assertEq(s.eventKind, kind, "eventKind")
    assertEq(s.threadId, 9'u64, "threadId")
    assertEq(s.globalPositionIndex, expected,
      "absolute global_position_index of step " & $idx)

  doAssert stepResultFor(reader, 4, threadId = 0).isErr,
    "a step past the end is refused"

  echo "PASS: test_step_result_for_delta_step_is_absolute"

# ---------------------------------------------------------------------------
# Run all
# ---------------------------------------------------------------------------

test_fetch_block_roundtrip()
test_fetch_range_roundtrip()
test_query_metadata_roundtrip()
test_query_step_roundtrip()
test_query_values_roundtrip()
test_query_call_roundtrip()
test_query_events_roundtrip()
test_authenticate_roundtrip()
test_ping_roundtrip()
test_error_response()
test_auth_response()
test_pong_response()
test_block_data_response()
test_frame_encoding()
test_frame_short_header()
test_empty_request_decode()
test_unknown_request_type()
test_large_varint_roundtrip()
test_framed_request_roundtrip()
test_version_zero_gets_status_4()
test_negotiation_selects_version_and_compression()
test_zstd_wraps_responses_after_auth()
test_metadata_result_roundtrip()
test_step_result_roundtrip()
test_step_result_for_delta_step_is_absolute()
