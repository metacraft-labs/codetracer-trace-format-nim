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
import codetracer_trace_writer/varint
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
# test_authenticate_layout
# ---------------------------------------------------------------------------

proc test_authenticate_layout() {.raises: [].} =
  ## Authenticate: version varint, compression varint (bit set), token bytes;
  ## from version 2, recording bytes.
  let v1 = @[0x08'u8, 0x01, 0x01, 0x02, 0x74, 0x6B]
  var req = Request(kind: rkAuthenticate)
  req.authenticate = AuthenticateRequest(version: 1,
    compression: CompressionZstdBit, token: @[0x74'u8, 0x6B])
  doAssert encodeRequest(req) == v1, "v1 encode: " & $encodeRequest(req)
  let d1 = decodeRequest(v1)
  doAssert d1.isOk, d1.error
  let a1 = d1.get().authenticate
  assertEq(d1.get().kind, rkAuthenticate, "kind")
  assertEq(a1.version, 1'u64, "version")
  assertEq(a1.compression, CompressionZstdBit, "compression")
  doAssert a1.token == @[0x74'u8, 0x6B], "token"
  assertEq(a1.recording.len, 0, "no recording before version 2")

  # Version 300 is a two-byte varint; no compression offered.
  let v300 = @[0x08'u8, 0xAC, 0x02, 0x00, 0x00, 0x02, 0x72, 0x31]
  req.authenticate = AuthenticateRequest(version: 300, compression: 0,
    token: @[], recording: @[0x72'u8, 0x31])
  doAssert encodeRequest(req) == v300, "v300 encode: " & $encodeRequest(req)
  let d300 = decodeRequest(v300)
  doAssert d300.isOk, d300.error
  assertEq(d300.get().authenticate.version, 300'u64, "version 300")
  assertEq(d300.get().authenticate.compression, 0'u64, "no compression")
  doAssert d300.get().authenticate.recording == @[0x72'u8, 0x31],
    "recording from version 2"

  # Version 2 without its recording field is truncated.
  doAssert decodeRequest(@[0x08'u8, 0x02, 0x01, 0x00]).isErr,
    "version 2 Authenticate without recording must be refused"

  echo "PASS: test_authenticate_layout"

# ---------------------------------------------------------------------------
# test_authenticate_unknown_compression_bits
# ---------------------------------------------------------------------------

proc test_authenticate_unknown_compression_bits() {.raises: [].} =
  ## Bits the server does not know are offers it cannot take: they decode,
  ## and negotiation ignores them.
  let unknownOnly = @[0x08'u8, 0x01, 0x06, 0x00]
  let d = decodeRequest(unknownOnly)
  doAssert d.isOk, d.error
  assertEq(d.get().authenticate.compression, 6'u64, "bits kept as sent")
  let n = negotiateSession(d.get().authenticate)
  doAssert n.isOk
  assertEq(n.get().compression, cfNone, "unknown bits alone select none")

  let withZstd = @[0x08'u8, 0x01, 0x81, 0x01, 0x00]  # bits 0 and 7
  let dz = decodeRequest(withZstd)
  doAssert dz.isOk, dz.error
  assertEq(dz.get().authenticate.compression, 0x81'u64, "varint bit set")
  let nz = negotiateSession(dz.get().authenticate)
  doAssert nz.isOk
  assertEq(nz.get().compression, cfZstd, "zstd bit beside unknown bits")

  echo "PASS: test_authenticate_unknown_compression_bits"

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
# test_auth_result_layout
# ---------------------------------------------------------------------------

proc test_auth_result_layout() {.raises: [].} =
  ## AuthResult: status varint, message bytes, version varint,
  ## compression varint (0 none, 1 Zstd).
  let okBytes = @[0x88'u8, 0x00, 0x02, 0x6F, 0x6B, 0x01, 0x01]
  let enc = encodeAuthResult(status = AuthStatusOk, message = "ok",
    version = 1, compression = cfZstd)
  doAssert enc == okBytes, "encode: " & $enc
  let rt = responseTypeByte(okBytes)
  doAssert rt.isOk
  assertEq(rt.get(), rsAuthResult, "response type")
  var pos = 1
  let d = decodeAuthResponse(okBytes, pos)
  doAssert d.isOk, $d.error
  assertEq(d.get().status, 0'u64, "status 0 is success")
  doAssert d.get().message == "ok"
  assertEq(d.get().version, 1'u64, "version")
  assertEq(d.get().compression, cfZstd, "compression")
  assertEq(pos, okBytes.len, "whole AuthResult consumed")

  # An unknown compression value is refused.
  pos = 1
  doAssert decodeAuthResponse(@[0x88'u8, 0x00, 0x00, 0x01, 0x02], pos).isErr,
    "AuthResult compression 2 must be refused"
  # On a nonzero status, compression is 0.
  pos = 1
  doAssert decodeAuthResponse(@[0x88'u8, 0x04, 0x00, 0x01, 0x01], pos).isErr,
    "an error AuthResult that selects Zstd must be refused"
  # Truncated: no compression.
  pos = 1
  doAssert decodeAuthResponse(okBytes[0 ..< okBytes.len - 1], pos).isErr,
    "AuthResult without compression must be refused"

  # The client refuses a compression it did not offer, and a version above
  # the highest it offered.
  doAssert checkAuthResult(offeredVersion = 1, offeredCompression = 0,
    d.get()).isErr, "Zstd selected but not offered"
  doAssert checkAuthResult(offeredVersion = 1,
    offeredCompression = CompressionZstdBit, d.get()).isOk
  doAssert checkAuthResult(offeredVersion = 3,
    offeredCompression = CompressionZstdBit, d.get()).isOk,
    "a version below the client's highest is accepted"
  var above = d.get()
  above.version = 2
  doAssert checkAuthResult(offeredVersion = 1,
    offeredCompression = CompressionZstdBit, above).isErr,
    "a version above the client's highest is refused"
  # A refusal carries the server's own highest version; it is not checked.
  let refusal = AuthResponse(status: AuthStatusUnsupportedVersion,
    version: 5, compression: cfNone)
  doAssert checkAuthResult(offeredVersion = 0, offeredCompression = 0,
    refusal).isOk

  echo "PASS: test_auth_result_layout"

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
  ## A client version of 0 is answered with status 4, the server's highest
  ## version and compression 0.
  let res = negotiateSession(AuthenticateRequest(version: 0,
    compression: CompressionZstdBit, token: @[0x01'u8]))
  doAssert res.isErr, "version 0 must not negotiate a session"
  let reply = res.error
  assertEq(AuthStatusUnsupportedVersion, 4'u64, "status 4")
  assertEq(reply.status, 4'u64, "status")
  assertEq(reply.version, QueryProtocolVersion, "server version")
  assertEq(reply.compression, cfNone, "compression 0")

  let encoded = encodeAuthResponse(reply)
  var expected = @[0x88'u8, 0x04, byte(reply.message.len)]
  for c in reply.message: expected.add(byte(c))
  expected.add([byte(QueryProtocolVersion), 0x00])
  doAssert encoded == expected, "status 4 AuthResult: " & $encoded
  var pos = 1
  let decoded = decodeAuthResponse(encoded, pos)
  doAssert decoded.isOk, $decoded.error
  assertEq(decoded.get().status, 4'u64, "status on the wire")

  echo "PASS: test_version_zero_gets_status_4"

# ---------------------------------------------------------------------------
# test_negotiation_selects_version_and_compression
# ---------------------------------------------------------------------------

proc test_negotiation_selects_version_and_compression() {.raises: [].} =
  let z = negotiateSession(AuthenticateRequest(version: QueryProtocolVersion,
    compression: CompressionZstdBit))
  doAssert z.isOk, "current client must negotiate"
  assertEq(z.get().version, QueryProtocolVersion, "version")
  assertEq(z.get().compression, cfZstd, "zstd selected")

  let n = negotiateSession(AuthenticateRequest(version: QueryProtocolVersion,
    compression: 0))
  doAssert n.isOk
  assertEq(n.get().compression, cfNone, "nothing offered, none selected")

  let noZstd = negotiateSession(AuthenticateRequest(
    version: QueryProtocolVersion, compression: CompressionZstdBit),
    zstdAvailable = false)
  doAssert noZstd.isOk
  assertEq(noZstd.get().compression, cfNone,
    "a server without zstd selects none")

  let newer = negotiateSession(AuthenticateRequest(
    version: QueryProtocolVersion + 5, compression: 0))
  doAssert newer.isOk
  assertEq(newer.get().version, QueryProtocolVersion,
    "a newer client gets the server's version")

  echo "PASS: test_negotiation_selects_version_and_compression"

# ---------------------------------------------------------------------------
# test_compression_wrapping_layout
# ---------------------------------------------------------------------------

proc test_compression_wrapping_layout() {.raises: [].} =
  ## Under a Zstd session every response is [flag: 1 byte][payload];
  ## 0x00 raw, 0x01 Zstd. Under no compression there is no flag byte.
  let pong = @[0x89'u8, 0x2A]
  doAssert encodePong(42) == pong

  # Session without compression: no flag byte.
  let none = wrapResponse(pong, cfNone)
  doAssert none.isOk, none.error
  doAssert none.get() == pong, "no flag byte without compression"
  let noneBack = unwrapResponse(pong, cfNone)
  doAssert noneBack.isOk and noneBack.get() == pong

  # Flag 0x00: uncompressed, chosen per response.
  let raw = @[0x00'u8, 0x89, 0x2A]
  let w0 = wrapResponse(pong, cfZstd, compress = false)
  doAssert w0.isOk, w0.error
  doAssert w0.get() == raw, "flag 0x00 encode: " & $w0.get()
  let u0 = unwrapResponse(raw, cfZstd)
  doAssert u0.isOk, $u0.error
  doAssert u0.get() == pong, "flag 0x00 decode"

  # Flag 0x01: a Zstd frame. Built by hand: magic, frame header descriptor
  # 0x20 (single segment, 1-byte content size), content size 2, one last raw
  # block of 2 bytes (header 1 | 0 shl 1 | 2 shl 3 = 0x11), the bytes.
  let zst = @[0x01'u8, 0x28, 0xB5, 0x2F, 0xFD, 0x20, 0x02, 0x11, 0x00, 0x00,
    0x89, 0x2A]
  let w1 = wrapResponse(pong, cfZstd)
  doAssert w1.isOk, w1.error
  # libzstd chooses the frame's bytes; the layout fixes the flag, and the
  # frame must decode back to the response.
  assertEq(w1.get()[0], 0x01'u8, "flag 0x01")
  let back = unwrapResponse(w1.get(), cfZstd)
  doAssert back.isOk and back.get() == pong, "flag 0x01 round trip"
  let u1 = unwrapResponse(zst, cfZstd)
  doAssert u1.isOk, $u1.error
  doAssert u1.get() == pong, "flag 0x01 decode"

  # A frame that does not record its content size (as a streaming
  # compressor writes it): descriptor 0x00, window descriptor 0x00.
  let streamed = @[0x01'u8, 0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x00, 0x11, 0x00,
    0x00, 0x89, 0x2A]
  let us = unwrapResponse(streamed, cfZstd)
  doAssert us.isOk, $us.error
  doAssert us.get() == pong, "frame without content size"

  # A larger response round-trips through Zstd.
  let meta = MetadataResponse(program: "prog", workdir: "/w",
    args: @["a", "a", "a", "a", "a", "a"], paths: @["/w/x.py"],
    totalSteps: 10, execRecords: 12, recorderId: "r")
  let payload = encodeMetadataResult(meta)
  let wm = wrapResponse(payload, cfZstd)
  doAssert wm.isOk, wm.error
  assertEq(wm.get()[0], 0x01'u8, "flag")
  let um = unwrapResponse(wm.get(), cfZstd)
  doAssert um.isOk and um.get() == payload, "metadata through Zstd"

  echo "PASS: test_compression_wrapping_layout"

# ---------------------------------------------------------------------------
# test_compression_wrapping_refusals
# ---------------------------------------------------------------------------

proc test_compression_wrapping_refusals() {.raises: [].} =
  let zst = @[0x01'u8, 0x28, 0xB5, 0x2F, 0xFD, 0x20, 0x02, 0x11, 0x00, 0x00,
    0x89, 0x2A]
  doAssert unwrapResponse(@[0x02'u8, 0x89, 0x2A], cfZstd).isErr,
    "unknown flag 0x02 is refused"
  doAssert unwrapResponse(@[0xFF'u8, 0x89, 0x2A], cfZstd).isErr,
    "unknown flag 0xFF is refused"
  doAssert unwrapResponse(newSeq[byte](), cfZstd).isErr,
    "a response with no flag byte is refused"
  doAssert unwrapResponse(zst[0 ..< zst.len - 1], cfZstd).isErr,
    "a truncated Zstd frame is refused"
  doAssert unwrapResponse(@[0x01'u8, 0x89, 0x2A], cfZstd).isErr,
    "flag 0x01 over bytes that are not Zstd is refused"
  doAssert unwrapResponse(zst, cfZstd, maxBytes = 1).isErr,
    "a response larger than the limit is refused"

  echo "PASS: test_compression_wrapping_refusals"

# ---------------------------------------------------------------------------
# test_metadata_result_layout
# ---------------------------------------------------------------------------

proc test_metadata_result_layout() {.raises: [].} =
  ## MetadataResult: program, workdir, num_args, args, num_paths, paths,
  ## exec_records, total_steps, recorder_id.
  let expected = @[0x83'u8,
    0x01, 0x70,          # program "p"
    0x01, 0x77,          # workdir "w"
    0x01, 0x01, 0x61,    # args ["a"]
    0x00,                # paths []
    0x05,                # exec_records
    0x03,                # total_steps
    0x01, 0x72]          # recorder_id "r"
  let meta = MetadataResponse(program: "p", workdir: "w", args: @["a"],
    paths: @[], execRecords: 5, totalSteps: 3, recorderId: "r")
  let enc = encodeMetadataResult(meta)
  doAssert enc == expected, "encode: " & $enc
  var pos = 1
  let d = decodeMetadataResponse(expected, pos)
  doAssert d.isOk, $d.error
  let m = d.get()
  doAssert m.program == "p" and m.workdir == "w"
  doAssert m.args == @["a"] and m.paths.len == 0
  assertEq(m.execRecords, 5'u64, "exec_records")
  assertEq(m.totalSteps, 3'u64, "total_steps")
  doAssert m.recorderId == "r"
  assertEq(pos, expected.len, "whole MetadataResult consumed")

  pos = 1
  doAssert decodeMetadataResponse(expected[0 ..< expected.len - 1], pos).isErr,
    "a truncated MetadataResult is refused"

  echo "PASS: test_metadata_result_layout"

# ---------------------------------------------------------------------------
# StepResult layouts
# ---------------------------------------------------------------------------

proc checkStep(bytes: seq[byte], s: StepResponse, what: string):
    StepResponse {.raises: [].} =
  let enc = encodeStepResult(s)
  doAssert enc.isOk, what & ": " & enc.error
  doAssert enc.get() == bytes, what & " encode: " & $enc.get()
  var pos = 1
  let d = decodeStepResponse(bytes, pos)
  doAssert d.isOk, what & " decode: " & $d.error
  assertEq(pos, bytes.len, what & ": whole StepResult consumed")
  pos = 1
  doAssert decodeStepResponse(bytes[0 ..< bytes.len - 1], pos).isErr,
    what & ": truncated StepResult refused"
  d.get()

proc test_step_result_position_layout() {.raises: [].} =
  ## step_index, event_kind (the tag), thread_id, absolute
  ## global_position_index. 100005 = varint A5 8D 06.
  let bytes = @[0x84'u8, 0x01, 0x01, 0x02, 0xA5, 0x8D, 0x06]
  let s = checkStep(bytes, StepResponse(stepIndex: 1,
    eventKind: sekDeltaStep, threadId: 2, globalPositionIndex: 100_005),
    "DeltaStep")
  assertEq(s.stepIndex, 1'u64, "stepIndex")
  assertEq(s.eventKind, sekDeltaStep, "eventKind")
  assertEq(s.threadId, 2'u64, "threadId")
  assertEq(s.globalPositionIndex, 100_005'u64, "globalPositionIndex")

  let a = checkStep(@[0x84'u8, 0x00, 0x00, 0x00, 0x07],
    StepResponse(stepIndex: 0, eventKind: sekAbsoluteStep, threadId: 0,
      globalPositionIndex: 7), "AbsoluteStep")
  assertEq(a.eventKind, sekAbsoluteStep, "eventKind")
  assertEq(a.globalPositionIndex, 7'u64, "globalPositionIndex")

  echo "PASS: test_step_result_position_layout"

proc test_step_result_raise_layout() {.raises: [].} =
  ## A Raise is followed by its fields as steps.dat encodes them:
  ## exception type id, then the message, length-prefixed.
  let bytes = @[0x84'u8, 0x02, 0x02, 0x00, 0x07, 0x04, 0x62, 0x6F, 0x6F, 0x6D]
  let s = checkStep(bytes, StepResponse(stepIndex: 2, eventKind: sekRaise,
    threadId: 0, fields: StepEvent(kind: sekRaise, exceptionTypeId: 7,
      message: @[0x62'u8, 0x6F, 0x6F, 0x6D])), "Raise")
  assertEq(s.eventKind, sekRaise, "eventKind")
  assertEq(s.fields.kind, sekRaise, "fields kind")
  assertEq(s.fields.exceptionTypeId, 7'u64, "exceptionTypeId")
  doAssert s.fields.message == @[0x62'u8, 0x6F, 0x6F, 0x6D], "message"

  let c = checkStep(@[0x84'u8, 0x05, 0x03, 0x01, 0x09],
    StepResponse(stepIndex: 5, eventKind: sekCatch, threadId: 1,
      fields: StepEvent(kind: sekCatch, catchExceptionTypeId: 9)), "Catch")
  assertEq(c.fields.catchExceptionTypeId, 9'u64, "catch type id")

  # Fields of another kind than event_kind are a caller error.
  doAssert encodeStepResult(StepResponse(stepIndex: 2, eventKind: sekRaise,
    fields: StepEvent(kind: sekCatch))).isErr, "mismatched fields refused"

  echo "PASS: test_step_result_raise_layout"

proc test_step_result_thread_layout() {.raises: [].} =
  ## A thread record adds nothing: its thread_id is the thread it names.
  for (tag, kind) in [(0x04'u8, sekThreadSwitch), (0x05'u8, sekThreadStart),
                      (0x06'u8, sekThreadExit)]:
    let bytes = @[0x84'u8, 0x03, tag, 0x05]
    let s = checkStep(bytes, StepResponse(stepIndex: 3, eventKind: kind,
      threadId: 5), $kind)
    assertEq(s.eventKind, kind, "eventKind")
    assertEq(s.threadId, 5'u64, "named thread")

  # An unknown tag is refused.
  var pos = 1
  doAssert decodeStepResponse(@[0x84'u8, 0x01, 0x7F, 0x00], pos).isErr,
    "unknown event kind refused"

  echo "PASS: test_step_result_thread_layout"

# ---------------------------------------------------------------------------
# Hostile input: (a) frames that declare content size 0
# ---------------------------------------------------------------------------

proc test_unwrap_size_zero_frame_followed_by_more_data() {.raises: [].} =
  ## A frame declaring content size 0, or a skippable frame (whose content
  ## size reads as 0), followed by a frame: the output buffer must grow from
  ## 0 and the response decompress, not loop.
  let pongFrame = @[0x28'u8, 0xB5, 0x2F, 0xFD, 0x20, 0x02, 0x11, 0x00, 0x00,
    0x89, 0x2A]
  # Descriptor 0x20, content size 0, one last raw block of 0 bytes.
  let emptyFrame = @[0x28'u8, 0xB5, 0x2F, 0xFD, 0x20, 0x00, 0x01, 0x00, 0x00]
  # Skippable frame: magic 0x184D2A50, 4-byte size 1, one byte.
  let skippable = @[0x50'u8, 0x2A, 0x4D, 0x18, 0x01, 0x00, 0x00, 0x00, 0xFF]
  for (name, frames) in [("size-0 frame + frame", emptyFrame & pongFrame),
                         ("skippable frame + frame", skippable & pongFrame)]:
    let u = unwrapResponse(@[0x01'u8] & frames, cfZstd)
    doAssert u.isOk, name & ": " & $u.error
    doAssert u.get() == @[0x89'u8, 0x2A], name & ": " & $u.get()
    # And with a limit below what it decompresses to: refused, not looped.
    let small = unwrapResponse(@[0x01'u8] & frames, cfZstd, maxBytes = 1)
    doAssert small.isErr, name & ": over the limit"
    assertEq(small.error.kind, qdeTooLarge, name & ": error kind")

  echo "PASS: test_unwrap_size_zero_frame_followed_by_more_data"

# ---------------------------------------------------------------------------
# Hostile input: (b) a frame that declares a huge content size
# ---------------------------------------------------------------------------

proc test_unwrap_refuses_huge_declared_size() {.raises: [].} =
  ## A ~15-byte frame that declares gigabytes of content is refused with
  ## `qdeTooLarge` under the default limit, without allocating them.
  const MiB = 1024 * 1024
  # Descriptor 0xA0: single segment, 4-byte content size 0xFFFFFFFF.
  let fourGiB = @[0x01'u8, 0x28, 0xB5, 0x2F, 0xFD, 0xA0, 0xFF, 0xFF, 0xFF,
    0xFF, 0x11, 0x00, 0x00, 0x89, 0x2A]
  # Descriptor 0xE0: single segment, 8-byte content size 2^32 and 2^63.
  var sizes: seq[seq[byte]] = @[fourGiB]
  for size in [1'u64 shl 32, 1'u64 shl 63]:
    var f = @[0x01'u8, 0x28, 0xB5, 0x2F, 0xFD, 0xE0]
    for i in 0 ..< 8:
      f.add(byte((size shr (8 * i)) and 0xFF))
    f.add([0x11'u8, 0x00, 0x00, 0x89, 0x2A])
    sizes.add(f)
  let before = getMaxMem()
  for f in sizes:
    let u = unwrapResponse(f, cfZstd)
    doAssert u.isErr, "a declared size above the limit must be refused"
    assertEq(u.error.kind, qdeTooLarge, "error kind")
  # Nothing near the declared size was ever allocated.
  doAssert getMaxMem() - before < 64 * MiB,
    "allocated " & $(getMaxMem() - before) & " bytes for a refused frame"

  echo "PASS: test_unwrap_refuses_huge_declared_size"

# ---------------------------------------------------------------------------
# Hostile input: (c) lengths and counts beyond the payload
# ---------------------------------------------------------------------------

proc varintBytes(v: uint64): seq[byte] {.raises: [].} =
  encodeVarint(v, result)

proc test_hostile_lengths_are_refused() {.raises: [].} =
  ## Every length and count a response carries is bounded against the
  ## bytes that remain before it is converted, allocated or sliced: a
  ## hostile one is a `qdeLengthOutOfBounds` error, never a Defect.
  for hostile in [1'u64 shl 63, high(uint64), 0'u64]:
    # 0 stands for "remaining + 1", computed per message below.
    # Raise: step 0, tag 2, thread 0, type id 7, message length, 2 bytes.
    var raiseMsg = @[0x84'u8, 0x00, 0x02, 0x00, 0x07]
    let tailBytes = @[0x62'u8, 0x6F]
    let raiseLen = if hostile == 0: uint64(tailBytes.len + 1) else: hostile
    raiseMsg.add(varintBytes(raiseLen))
    raiseMsg.add(tailBytes)
    var pos = 1
    let r = decodeStepResponse(raiseMsg, pos)
    doAssert r.isErr, "Raise length " & $raiseLen & " must be refused"
    assertEq(r.error.kind, qdeLengthOutOfBounds,
      "Raise length " & $raiseLen & " error kind")

    # SourceReload: step 0, tag 8, thread 0, ordinal 2, change count, then
    # one change (3 bytes) and the in-flight count (1 byte).
    var reload = @[0x84'u8, 0x00, 0x08, 0x00, 0x02]
    let reloadTail = @[0x03'u8, 0x04, 0x02, 0x00]
    let reloadCount =
      if hostile == 0: uint64(reloadTail.len + 1) else: hostile
    reload.add(varintBytes(reloadCount))
    reload.add(reloadTail)
    pos = 1
    let s = decodeStepResponse(reload, pos)
    doAssert s.isErr, "SourceReload count " & $reloadCount & " refused"
    assertEq(s.error.kind, qdeLengthOutOfBounds,
      "SourceReload count " & $reloadCount & " error kind")

    # MetadataResult: program length, then num_args.
    let metaHostile = if hostile == 0: 2'u64 else: hostile
    var meta = @[0x83'u8]
    meta.add(varintBytes(metaHostile))
    meta.add(0x70)
    pos = 1
    let m = decodeMetadataResponse(meta, pos)
    doAssert m.isErr, "MetadataResult program length refused"
    assertEq(m.error.kind, qdeLengthOutOfBounds, "program length kind")
    var args = @[0x83'u8, 0x00, 0x00]
    args.add(varintBytes(metaHostile))
    args.add(0x00)
    pos = 1
    let a = decodeMetadataResponse(args, pos)
    doAssert a.isErr, "MetadataResult num_args refused"
    assertEq(a.error.kind, qdeLengthOutOfBounds, "num_args kind")

    # AuthResult message length (3 bytes remain after it).
    var auth = @[0x88'u8, 0x00]
    auth.add(varintBytes(if hostile == 0: 4'u64 else: hostile))
    auth.add([0x6F'u8, 0x01, 0x00])
    pos = 1
    let ar = decodeAuthResponse(auth, pos)
    doAssert ar.isErr, "AuthResult message length refused"
    assertEq(ar.error.kind, qdeLengthOutOfBounds, "auth message kind")

    # Authenticate token length (a request; string errors).
    var authReq = @[0x08'u8, 0x01, 0x01]
    authReq.add(varintBytes(metaHostile))
    authReq.add(0x74)
    doAssert decodeRequest(authReq).isErr, "Authenticate token length refused"

  echo "PASS: test_hostile_lengths_are_refused"

proc test_step_result_source_reload_layout() {.raises: [].} =
  ## A SourceReload is followed by its fields as steps.dat encodes them:
  ## ordinal, change count, (old id, new id, generation) per change, the
  ## in-flight frame count.
  let bytes = @[0x84'u8, 0x06, 0x08, 0x01, 0x02, 0x01, 0x03, 0x04, 0x02, 0x00]
  let s = checkStep(bytes, StepResponse(stepIndex: 6,
    eventKind: sekSourceReload, threadId: 1,
    fields: StepEvent(kind: sekSourceReload, reloadOrdinal: 2,
      changed: @[SourceReloadChange(oldPathId: 3, newPathId: 4,
        generation: 2)], inFlightFrames: 0)), "SourceReload")
  assertEq(s.fields.reloadOrdinal, 2'u64, "ordinal")
  assertEq(s.fields.changed.len, 1, "changes")
  assertEq(s.fields.changed[0].oldPathId, 3'u64, "old id")
  assertEq(s.fields.changed[0].newPathId, 4'u64, "new id")
  assertEq(s.fields.changed[0].generation, 2'u64, "generation")
  assertEq(s.fields.inFlightFrames, 0'u64, "in-flight frames")

  echo "PASS: test_step_result_source_reload_layout"

# ---------------------------------------------------------------------------
# test_step_result_for_delta_step_is_absolute
# ---------------------------------------------------------------------------

proc test_step_result_for_delta_step_is_absolute() {.raises: [].} =
  ## A StepResult answers with the decoded absolute position, never the
  ## DeltaStep's stored delta; a thread record with the thread it names; a
  ## Raise with its fields.
  var ctfs = createCtfs()
  let wRes = initExecStreamWriter(ctfs, chunkSize = 64)
  doAssert wRes.isOk, wRes.error
  var w = wRes.get()
  for ev in [
      StepEvent(kind: sekAbsoluteStep, globalLineIndex: 100_000),
      StepEvent(kind: sekDeltaStep, lineDelta: 5),
      StepEvent(kind: sekRaise, exceptionTypeId: 1,
        message: @[0x62'u8, 0x6F, 0x6F, 0x6D]),
      StepEvent(kind: sekDeltaStep, lineDelta: -3),
      StepEvent(kind: sekThreadSwitch, threadId: 4)]:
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
    doAssert encoded.isOk, encoded.error
    var pos = 1
    let d = decodeStepResponse(encoded.get(), pos)
    doAssert d.isOk, $d.error
    let s = d.get()
    assertEq(s.stepIndex, idx, "stepIndex")
    assertEq(s.eventKind, kind, "eventKind")
    assertEq(s.threadId, 9'u64, "threadId")
    assertEq(s.globalPositionIndex, expected,
      "absolute global_position_index of step " & $idx)

  let raiseRes = stepResultFor(reader, 2, threadId = 9)
  doAssert raiseRes.isOk, raiseRes.error
  doAssert encodeStepResult(raiseRes.get()).get() ==
    @[0x84'u8, 0x02, 0x02, 0x09, 0x01, 0x04, 0x62, 0x6F, 0x6F, 0x6D],
    "Raise StepResult from the stream"

  let switch = stepResultFor(reader, 4, threadId = 9)
  doAssert switch.isOk, switch.error
  assertEq(switch.get().threadId, 4'u64, "a thread record names its thread")
  doAssert encodeStepResult(switch.get()).get() == @[0x84'u8, 0x04, 0x04, 0x04],
    "ThreadSwitch StepResult from the stream"

  doAssert stepResultFor(reader, 5, threadId = 0).isErr,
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
test_authenticate_layout()
test_authenticate_unknown_compression_bits()
test_ping_roundtrip()
test_error_response()
test_auth_result_layout()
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
test_compression_wrapping_layout()
test_compression_wrapping_refusals()
test_metadata_result_layout()
test_step_result_position_layout()
test_step_result_raise_layout()
test_step_result_thread_layout()
test_step_result_source_reload_layout()
test_unwrap_size_zero_frame_followed_by_more_data()
test_unwrap_refuses_huge_declared_size()
test_hostile_lengths_are_refused()
test_step_result_for_delta_step_is_absolute()
