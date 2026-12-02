## The codetracer-ci sender writes each object by the route its upload
## session names (`sliceUploadMethod`, codetracer-ci
## rewrite-docs/04-apis-events/http-api.md §4.4.1), and a finalized upload's
## objects are the recording's bytes.
##
## - presigned-url (an S3 or MinIO store): one `slice-upload-url` per object,
##   the bytes PUT to the presigned URL with no Authorization header; no
##   object goes through the local-storage route, which codetracer-ci
##   refuses to a tenant without a recorder storage credential (no API
##   issues one; http-api.md §4.4.1).
## - local-storage (the local file system store), and a session that names no
##   method (a codetracer-ci from before the field): the local-storage `PUT`.
## - an unknown method, and an issued key that is not the one the sender
##   derived: refused, not retried.
## - a finalize that does not answer within its timeout, `409
##   upload_finalizing` and `503 upload_session_busy` (with `Retry-After`)
##   are retried by the sender's retry policy, within its budget, and the
##   retry finalizes; `409 slice_content_mismatch` is not retried; the
##   finalize's own timeout outlasts the former fixed 10 s; a transient
##   refusal of a slice's upload URL is retried (managed_sender.nim,
##   `tryFinalizeManagedUpload`, `tryUploadWithBackend`).
## - a handled signal that arrives while a request waits for its answer
##   interrupts that wait (EINTR), and the request is repeated rather than
##   reported as failed, even with no retry policy: a slice write and a
##   finalize each complete on one policy attempt (managed_sender_ci.nim,
##   `sendRequest`). The signal is a handler installed with `signal()`,
##   which glibc installs with `SA_RESTART`, as codetracer-native-recorder
##   installs its graceful-stop handler for SIGTERM; it is SIGUSR1 here so
##   the test process is not stopped by it.
## - a session request that the stand-in refuses with 503 is retried by the
##   retry policy, while a refused connection at session creation is not:
##   one connection attempt under a retry policy too, reported as not
##   retryable (managed_sender_ci.nim, `ensureSession`).
## - no redirect is followed (RFC 9110 §15.4,
##   https://www.rfc-editor.org/rfc/rfc9110#section-15.4): a presigned write
##   the store answers 302 or 307, a slice-upload-url request answered 307, a
##   local-storage write answered 308, a session request answered 301 and a
##   finalize answered 303 each fail on one request, not retryable, naming
##   the status, and the redirect's target receives nothing — no bytes, no
##   CI token, no body-less GET a 2xx could make look like success. Nim's
##   `std/httpclient` follows all five by default, turning a 301/302/303
##   into a GET and keeping `Authorization` on a redirect to another port or
##   a subdomain of the same host (managed_sender_ci.nim, `sendRequest`).
## - a request whose connection is refused (ECONNREFUSED: a socket error
##   that is not EINTR) is not repeated: one connection attempt, then the
##   failure (`sendRequest` repeats only an interrupted wait). The attempts
##   are counted by `connect` below, which this test defines: it counts the
##   calls that name the refused port and passes every call to the C
##   library's `connect` unchanged. Justification: a refused connection
##   reaches no listener that could count it, and the other socket errors a
##   peer can cause (a reset) reach the sender as a closed connection, not
##   as an OSError (std/net `isDisconnectionError`).
##
## What runs, and what is a double:
## - The object store is a real MinIO (`MINIO_BIN`, else `minio` on PATH;
##   the dev shell provides it), on a private bucket: an unsigned PUT to it is
##   refused (checked), so an accepted upload came through a valid signature.
## - codetracer-ci's three upload routes are a stand-in
##   (tests/support/ci_upload_standin.py, run with `PYTHON3_BIN`, else
##   `python3` on PATH; the dev shell provides it). Justification:
##   codetracer-ci is a .NET service this repository cannot build or run, and
##   what is under test here is the sender's side of the routes as
##   http-api.md defines them. The stand-in presigns with AWS Signature
##   Version 4 against the MinIO, answers the local-storage route 403 on that
##   store as codetracer-ci does, and finalizes only when every slice it
##   reads back from the store has the length and SHA-256 the manifest
##   declares. For the retry tests it can also answer the first finalize
##   calls slowly or with the refusals http-api.md defines for them
##   (`--finalize-script`). The timeout-retry case scripts the retry's 204
##   without reading storage: a real MinIO read is not the retry semantics
##   under test and must not consume its request timeout. It then checks
##   the actual accepted manifest against the real stored bytes separately,
##   with deliberately slow object reads and no request timeout on that check.
##   The ordinary route cases still validate storage before finalizing.
##   It can also refuse the first slice-upload-url calls
##   (`--fail-upload-urls`): the real Monolith produces those answers only
##   under load or contention a test cannot schedule. For the redirect tests
##   it answers one route with a 3xx (`--redirect`), and stands in for the
##   object store's side of a presigned write too, because MinIO cannot be
##   made to redirect a write on its own endpoint; the redirect's target is
##   the same script as a sink (`--sink`), a second listener on another
##   port of 127.0.0.1 that answers 200 to anything and records what
##   arrived. Another port of the same host is the case Nim keeps the
##   Authorization header for, and a 200 is what a followed redirect would
##   take for success; no real server offers either on demand.
## - For the stand-in's own start-up, the same script runs as a front to the
##   real MinIO (`--unready-front`) that answers its first requests 503
##   `XMinioServerNotInitialized` and forwards the rest. Justification: a
##   MinIO that has reported ready can still answer that for a moment on a
##   loaded host, which is what once made the stand-in exit, but no MinIO
##   setting produces it on demand. Everything after the refusals is the
##   real MinIO.
##
## The real codetracer-ci on a real MinIO, with a real recording through this
## sender, is codetracer-observability-e2e's
## `e2e_homeostate_recording_uploads_and_dive_in_resolves`; codetracer-ci's
## own `ManagedUploadCiTokenTests` check the method each store names.
##
## A missing MinIO or python3 fails the test; it never passes without them.
## Under `repro test` the two variables are set from the `CT_MINIO_BIN` and
## `CT_PYTHON3_BIN` fields of the dev shell's tool-path manifest
## (`repro.nim`), because a test action's PATH holds only the provisioned
## tools; a variable that names no file is an error, never a fallback to PATH.

import std/[json, net, os, osproc, httpclient, options, random, streams, strtabs, strutils, times, unittest]
from std/posix import nil
import codetracer_ctfs/[managed_sender, managed_sender_ci, trace_storage_config]

const
  Token = "ct_ci_sender_routes_test_token"
  standinScript = currentSourcePath().parentDir / "support" / "ci_upload_standin.py"

type
  Running = object
    process: Process
    port: int

proc requireExe(name, envVar: string): string =
  result = getEnv(envVar)
  if result.len == 0:
    result = findExe(name)
  if result.len == 0 or not fileExists(result):
    raise newException(IOError, "this test needs " & name & " (set " & envVar &
      " or enter the dev shell, which provides it)")

proc freePort(): int =
  ## A port the kernel picks for a listener, then closes: MinIO cannot bind
  ## port 0 and report it.
  let p = startProcess(requireExe("python3", "PYTHON3_BIN"), args = ["-c",
    "import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1])"],
    options = {poUsePath})
  let output = p.outputStream.readAll()
  discard p.waitForExit()
  p.close()
  parseInt(output.strip())

proc waitFor(predicate: proc(): bool, what: string, seconds = 30.0) =
  let deadline = epochTime() + seconds
  while not predicate():
    if epochTime() > deadline:
      raise newException(IOError, "timed out waiting for " & what)
    sleep(100)

proc answers(url: string): bool =
  let client = newHttpClient(timeout = 1000)
  try:
    discard client.request(url, httpMethod = HttpGet)
    true
  except CatchableError:
    false
  finally:
    client.close()

proc randomSecret(): string =
  for _ in 0 ..< 24:
    result.add char(ord('a') + rand(25))

proc sha256Hex(path: string): string =
  ## The same hash the recorder sends (its `contentHash`), computed here with
  ## Python's hashlib so the test does not use the code under test.
  let p = startProcess(requireExe("python3", "PYTHON3_BIN"), args = ["-c",
    "import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())", path],
    options = {poUsePath})
  result = p.outputStream.readAll().strip()
  discard p.waitForExit()
  p.close()

let work = getTempDir() / ("managed-sender-routes-" & $getCurrentProcessId())
createDir(work)
randomize()

let minioBin = requireExe("minio", "MINIO_BIN")
let python = requireExe("python3", "PYTHON3_BIN")
let accessKey = "sender" & randomSecret()
let secretKey = randomSecret()
let minioPort = freePort()
let minioUrl = "http://127.0.0.1:" & $minioPort
let minio = startProcess(minioBin, args = ["server", "--quiet", "--address", "127.0.0.1:" & $minioPort,
  "--console-address", "127.0.0.1:" & $freePort(), work / "minio"],
  env = block:
    var e = newStringTable()
    for k, v in envPairs(): e[k] = v
    e["MINIO_ROOT_USER"] = accessKey
    e["MINIO_ROOT_PASSWORD"] = secretKey
    e["MINIO_BROWSER"] = "off"
    e,
  options = {poParentStreams})
waitFor(proc(): bool = answers(minioUrl & "/minio/health/ready"), "MinIO to be ready")

var standins: seq[Process]

proc startStandin(name, methodName: string, wrongKey = false, badSignature = false,
    finalizeScript = "", failUploadUrls = 0, slowLocalWrites = 0.0,
    failSessions = 0, redirects: openArray[string] = [], redirectTo = "",
    slowObjectReads = 0.0, storeUrl = ""): Running =
  ## `storeUrl` is where the stand-in reaches MinIO; the MinIO itself unless
  ## a test puts something in front of it.
  let portFile = work / (name & ".port")
  var args = @[standinScript, "--port-file", portFile,
    "--token", Token, "--method", methodName,
    "--minio-url", (if storeUrl.len > 0: storeUrl else: minioUrl),
    "--access-key", accessKey, "--secret-key", secretKey, "--bucket", "sender-" & name,
    "--local-root", work / ("local-" & name)]
  if wrongKey:
    args.add "--wrong-key"
  if badSignature:
    args.add "--bad-signature"
  if finalizeScript.len > 0:
    args.add ["--finalize-script", finalizeScript]
  if failUploadUrls > 0:
    args.add ["--fail-upload-urls", $failUploadUrls]
  if slowLocalWrites > 0:
    args.add ["--slow-local-writes", $slowLocalWrites]
  if slowObjectReads > 0:
    args.add ["--slow-object-reads", $slowObjectReads]
  if failSessions > 0:
    args.add ["--fail-sessions", $failSessions]
  for r in redirects:
    args.add ["--redirect", r]
  if redirectTo.len > 0:
    args.add ["--redirect-to", redirectTo]
  let p = startProcess(python, args = args, options = {poStdErrToStdOut, poParentStreams})
  standins.add p
  waitFor(proc(): bool = fileExists(portFile), "the codetracer-ci stand-in " & name)
  Running(process: p, port: parseInt(readFile(portFile).strip()))

proc startSink(name: string): Running =
  ## A redirect target: the stand-in in `--sink` mode.
  let portFile = work / (name & ".port")
  let p = startProcess(python, args = [standinScript, "--sink", "--port-file", portFile,
    "--token", Token], options = {poStdErrToStdOut, poParentStreams})
  standins.add p
  waitFor(proc(): bool = fileExists(portFile), "the redirect sink " & name)
  Running(process: p, port: parseInt(readFile(portFile).strip()))

proc startUnreadyFront(name: string, refuseFirst: int): Running =
  ## The MinIO, behind a front that answers its first `refuseFirst` requests
  ## as a MinIO still initialising does (the stand-in in `--unready-front`
  ## mode).
  let portFile = work / (name & ".port")
  let p = startProcess(python, args = [standinScript, "--unready-front", minioUrl,
    "--refuse-first", $refuseFirst, "--port-file", portFile, "--token", Token],
    options = {poStdErrToStdOut, poParentStreams})
  standins.add p
  waitFor(proc(): bool = fileExists(portFile), "the unready MinIO front " & name)
  Running(process: p, port: parseInt(readFile(portFile).strip()))

proc url(r: Running): string =
  "http://127.0.0.1:" & $r.port

proc stopAll() =
  for p in standins:
    p.terminate()
    discard p.waitForExit()
    p.close()
  minio.terminate()
  discard minio.waitForExit()
  minio.close()
  removeDir(work)

proc sliceFile(name: string, size: int): string =
  result = work / name
  var data = newString(size)
  for i in 0 ..< size:
    data[i] = char(rand(255))
  writeFile(result, data)

proc sliceObject(path: string, index: int): ManagedUploadObject =
  ManagedUploadObject(objectKey: extractFilename(path), localPath: path,
    contentLength: uint64(getFileSize(path)), sha256: sha256Hex(path),
    kind: mukMcrSlice, sliceIndex: index)

proc backendFor(standin: Running, finalizeTimeoutMs = 0): CodetracerCiSenderBackend =
  newCodetracerCiSenderBackend(CodetracerCiSenderConfig(
    baseUrl: "http://127.0.0.1:" & $standin.port, tenantId: "tenant-routes",
    bearerToken: Token, platform: "native", serviceName: "inventory", instanceId: "ct-mcr",
    finalizeTimeoutMs: finalizeTimeoutMs))

proc getJson(standin: Running, path: string, timeoutMs = 10_000): JsonNode =
  let client = newHttpClient(timeout = timeoutMs)
  try:
    parseJson(client.getContent("http://127.0.0.1:" & $standin.port & path))
  finally:
    client.close()

proc requestsTo(standin: Running, suffix: string): seq[JsonNode] =
  for r in standin.getJson("/_test/requests"):
    if r["path"].getStr().contains(suffix):
      result.add r

proc finalizeRequest(receipts: seq[(ManagedUploadObject, ManagedUploadReceipt)]): ManagedFinalizeRequest =
  ## The manifest the recorder builds from the receipts (codetracer-native-recorder
  ## ct_cli record_cmd.nim, managedUploadFile).
  var manifest = TraceStorageManifest(
    schema: traceStorageSchema, recordingId: "0192f0c4-a1b2-7c3d-8e9f-0a1b2c3d4e5f",
    service: ServiceIdentity(serviceName: "inventory", environment: "test", instanceId: "ct-mcr", tenantId: "tenant-routes"),
    lifecycle: lsUploaded,
    retry: RetryState(attempt: 0, nextRetryAt: none(string), lastError: none(string)),
    finalize: FinalizeState(finalized: false, finalizedAt: none(string), idempotencyKey: "routes"),
    retention: dsRetained, replication: ReplicationState(targetReplicas: 1, completedReplicas: 1))
  manifest.source.kind = tskSplitCtfs
  for i, (item, receipt) in receipts:
    manifest.source.segments.add CtfsSegment(index: i, geidStart: uint64(i * 10), geidEnd: uint64(i * 10 + 10),
      file: PlacedObject(objectId: receipt.objectKey, uri: receipt.storageEndpointUri & "/" & receipt.objectKey,
        sizeBytes: item.contentLength, sha256: item.sha256,
        placement: Placement(pool: receipt.storagePoolId, serverId: receipt.storageServerId),
        upload: usUploaded, dataState: dsRetained))
  ManagedFinalizeRequest(totalSlices: receipts.len, totalEvents: 20, manifest: manifest, idempotencyKey: "routes")

proc uploadTwoSlices(standin: Running, tag: string, finalizeTimeoutMs = 0):
    tuple[state: ManagedSenderState, backend: CodetracerCiSenderBackend,
          items: seq[ManagedUploadObject], results: seq[tuple[ok: bool, receipt: ManagedUploadReceipt, err: ManagedSenderError]]] =
  result.backend = backendFor(standin, finalizeTimeoutMs)
  result.state = initManagedSenderState("routes-" & tag)
  # Sizes on both sides of MinIO's inline-data threshold (128 KiB).
  for i, size in [4093, 300_001]:
    let item = sliceObject(sliceFile(tag & "-slice_000" & $i & ".ct", size), i)
    result.items.add item
    result.results.add result.state.uploadWithBackend(result.backend, item)

proc receiptsOf(up: tuple[state: ManagedSenderState, backend: CodetracerCiSenderBackend,
    items: seq[ManagedUploadObject], results: seq[tuple[ok: bool, receipt: ManagedUploadReceipt, err: ManagedSenderError]]]):
    seq[(ManagedUploadObject, ManagedUploadReceipt)] =
  for i, r in up.results:
    doAssert r.ok, "upload " & $i & " failed: " & r.err.message
    result.add (up.items[i], r.receipt)

proc finalizeTimes(standin: Running): seq[float] =
  for r in standin.requestsTo("/finalize"):
    result.add r["time"].getFloat()

proc quickRetries(budgetMs = 30_000): ManagedRetryPolicy =
  ManagedRetryPolicy(maxAttempts: 5, initialDelayMs: 100, maxDelayMs: 400, budgetMs: budgetMs)

# The connection counter for "a refused connection is not repeated": this
# program's `connect`, which its own calls (std/net's among them) bind to
# ahead of the C library's. It counts the calls whose IPv4 destination port is
# `countedPort` and returns what the C library's `connect` returns.
{.emit: """
#include <dlfcn.h>
#include <netinet/in.h>
#include <sys/socket.h>
int ctTestCountedPort = 0;
int ctTestCountedConnects = 0;
int connect(int fd, const struct sockaddr *address, socklen_t length) {
  static int (*real)(int, const struct sockaddr *, socklen_t) = 0;
  if (real == 0) real = (int (*)(int, const struct sockaddr *, socklen_t))dlsym(RTLD_NEXT, "connect");
  if (address != 0 && address->sa_family == AF_INET && ctTestCountedPort != 0 &&
      ntohs(((const struct sockaddr_in *)address)->sin_port) == ctTestCountedPort)
    ctTestCountedConnects++;
  return real(fd, address, length);
}
""".}
var countedPort {.importc: "ctTestCountedPort", nodecl.}: cint
var countedConnects {.importc: "ctTestCountedConnects", nodecl.}: cint

var handledSignals: int
  ## SIGUSR1s this process handled; the handler only counts them.

proc countSignal(sig: cint) {.noconv.} =
  inc handledSignals

type SignalHandler = proc (sig: cint) {.noconv.}
  ## C's `sighandler_t`.

proc installSignalHandler(sig: cint, handler: SignalHandler): SignalHandler
    {.importc: "signal", header: "<signal.h>".}
  ## C's `signal()` itself (https://man7.org/linux/man-pages/man2/signal.2.html),
  ## the call std/posix's `signal` makes. It is bound here rather than called
  ## through std/posix because that binding's return type differs between the
  ## Nim releases this repository builds with: Nim 2.2.4 (the compiler
  ## `repro test --tool-provisioning=nix` provisions) declares it with no
  ## result, so `discard posix.signal(...)` does not compile there, while 2.2.8
  ## (the dev shell's) returns the previous handler.

proc signalThisProcessAfter(ms: int): Process =
  ## A separate process sends this one SIGUSR1 `ms` milliseconds from now: a
  ## process-directed signal, as `kill` from a stop script is, delivered
  ## while the test's only thread waits in the request under test.
  startProcess("/bin/sh", args = ["-c", "sleep " & formatFloat(ms / 1000, ffDecimal, 3) &
    "; kill -USR1 " & $getCurrentProcessId()])

proc storedSha256(standin: Running, name, key: string): string =
  ## The SHA-256 of the object the local-storage route wrote.
  let path = work / ("local-" & name) / key
  if fileExists(path): sha256Hex(path) else: ""

proc redirectedStandin(name, methodName, redirect: string): tuple[standin, sink: Running] =
  result.sink = startSink(name & "-sink")
  result.standin = startStandin(name, methodName, redirects = [redirect], redirectTo = result.sink.url)

proc uploadOne(standin: Running, tag: string): tuple[ok: bool, receipt: ManagedUploadReceipt, err: ManagedSenderError] =
  ## One slice under a retry policy, so that a 3xx reported as retryable
  ## would show as a second request.
  var state = initManagedSenderState("routes-" & tag)
  let item = sliceObject(sliceFile(tag & "-slice_0000.ct", 5000), 0)
  state.tryUploadWithBackend(backendFor(standin), item, quickRetries())

proc sinkRequests(sink: Running): seq[JsonNode] =
  for r in sink.getJson("/_test/requests"):
    result.add r

proc tokensAt(sink: Running): int =
  for r in sink.sinkRequests():
    if r["token"].getBool():
      inc result

template checkRedirectRefused(err: ManagedSenderError, status: int) =
  ## Inside a `test` only: `check` reports to the running test.
  check not err.retryable
  check ("HTTP " & $status) in err.message
  check "redirect" in err.message
  check "attempts" notin err.message

try:
  suite "codetracer-ci sender routes":
    test "the bucket is private: an unsigned PUT to MinIO is refused":
      # Vacuity guard for the presigned arm: an object it stores got there
      # through the URL's signature, not through an open bucket.
      discard startStandin("guard", SliceUploadPresignedUrl)
      let client = newHttpClient(timeout = 10_000)
      let response = client.request(minioUrl & "/sender-guard/traces/x/unsigned.ct", httpMethod = HttpPut, body = "x")
      client.close()
      check response.code == Http403

    test "presigned-url: every object through slice-upload-url to MinIO, none through the local route":
      let standin = startStandin("presigned", SliceUploadPresignedUrl)
      let up = uploadTwoSlices(standin, "presigned")
      for r in up.results:
        check r.ok
        check r.err.message == ""
      var receipts: seq[(ManagedUploadObject, ManagedUploadReceipt)]
      for i, r in up.results:
        receipts.add (up.items[i], r.receipt)
        let parts = r.receipt.objectKey.split('/')
        check parts.len == 5 and parts[0] == "traces" and parts[1] == "tenant-routes" and parts[3] == "slices"
        check parts[4] == extractFilename(up.items[i].localPath)
      let issued = standin.requestsTo("/slice-upload-url")
      check issued.len == 2
      for r in issued:
        check r["authorization"].getBool()
      check standin.requestsTo("/local-storage/").len == 0
      var state = up.state
      let finalized = state.finalizeManagedUpload(up.backend, finalizeRequest(receipts))
      check finalized.ok
      # What the finalize read back from MinIO is each slice's bytes.
      let objects = standin.getJson("/_test/objects")
      for i, r in up.results:
        check objects[r.receipt.objectKey]["sha256"].getStr() == up.items[i].sha256
        check objects[r.receipt.objectKey]["length"].getInt() == int(up.items[i].contentLength)

    for (methodName, route) in [(SliceUploadPresignedUrl, "/file-object-upload-url"),
                                (SliceUploadLocalStorage, "0123456789abcdef0123456789abcdef")]:
      test "file objects (" & methodName & "): stored once under cas/files/, named in the finalize, read back":
        # A recording's file objects (the files its replay maps, named by
        # their xxh3-128 digest) go once each to `<prefix>cas/files/<2>/<32>`
        # beside the slices, by the session's method, and the finalize names
        # them in `fileObjects` with the path a reader writes them to. The
        # stand-in finalizes only when each stored object has the declared
        # length and SHA-256, as the trace-storage service does.
        let tag = "fileobj-" & methodName
        let standin = startStandin(tag, methodName)
        let up = uploadTwoSlices(standin, tag)
        var state = up.state
        const digest = "0123456789abcdef0123456789abcdef"
        let path = sliceFile(tag & "-program.bin", 70_001)
        let item = ManagedUploadObject(objectKey: fileObjectRelativePath(digest), localPath: path,
          contentLength: uint64(getFileSize(path)), sha256: sha256Hex(path), kind: mukFileObject)
        let first = state.uploadWithBackend(up.backend, item)
        check first.ok
        check first.receipt.objectKey.endsWith("/slices/cas/files/01/" & digest)
        # A second upload of the same object is not sent again.
        let second = state.uploadWithBackend(up.backend, item)
        check second.ok
        # Exactly one write of it reached the trace-storage service's side: one presign,
        # or one local-storage PUT (whose path names the digest).
        check standin.requestsTo(route).len == 1
        var request = finalizeRequest(receiptsOf(up))
        request.manifest.source.fileObjects.add PlacedObject(objectId: first.receipt.objectKey,
          sizeBytes: item.contentLength, sha256: item.sha256, upload: usUploaded, dataState: dsRetained)
        let body = up.backend.finalizePayloadJson(request)
        let named = body["recordingManifest"]["fileObjects"]
        check named.len == 1
        check named[0]["objectKey"].getStr() == first.receipt.objectKey
        check named[0]["relativePath"].getStr() == "cas/files/01/" & digest
        check named[0]["contentHash"].getStr() == "sha256:" & item.sha256
        check state.finalizeManagedUpload(up.backend, request).ok
        let objects = standin.getJson("/_test/objects")
        check objects[first.receipt.objectKey]["sha256"].getStr() == item.sha256
        check objects[first.receipt.objectKey]["length"].getInt() == int(item.contentLength)

    test "a file object whose stored bytes are not the declared ones is not finalized":
      # Vacuity guard for the read-back above: the finalize does check the
      # file object, so a manifest declaring another SHA-256 is refused.
      let standin = startStandin("fileobj-mismatch", SliceUploadLocalStorage)
      let up = uploadTwoSlices(standin, "fileobj-mismatch")
      var state = up.state
      const digest = "fedcba9876543210fedcba9876543210"
      let path = sliceFile("fileobj-mismatch-program.bin", 5000)
      let item = ManagedUploadObject(objectKey: fileObjectRelativePath(digest), localPath: path,
        contentLength: uint64(getFileSize(path)), sha256: sha256Hex(path), kind: mukFileObject)
      let sent = state.uploadWithBackend(up.backend, item)
      check sent.ok
      var request = finalizeRequest(receiptsOf(up))
      request.manifest.source.fileObjects.add PlacedObject(objectId: sent.receipt.objectKey,
        sizeBytes: item.contentLength, sha256: repeat('0', 64), upload: usUploaded, dataState: dsRetained)
      let finalized = state.finalizeManagedUpload(up.backend, request)
      check not finalized.ok
      check "slice_content_mismatch" in finalized.err.message

    test "a file object key that names no digest is refused before any request":
      let standin = startStandin("fileobj-badkey", SliceUploadPresignedUrl)
      let backend = backendFor(standin)
      var state = initManagedSenderState("routes-fileobj-badkey")
      let path = sliceFile("fileobj-badkey.bin", 100)
      let item = ManagedUploadObject(objectKey: "cas/files/01/NOTHEX", localPath: path,
        contentLength: 100, sha256: sha256Hex(path), kind: mukFileObject)
      let sent = state.uploadWithBackend(backend, item)
      check not sent.ok
      check not sent.err.retryable
      check standin.requestsTo("/api/v1/").len == 0

    test "the stand-in waits out a MinIO 503 after readiness, and its bucket takes an upload":
      # MinIO can answer `/minio/health/ready` and still refuse requests 503
      # `XMinioServerNotInitialized` for a moment, most often on a loaded
      # host. The stand-in's bucket creation is its first request to MinIO:
      # a 503 there is "not ready yet", not a reason to exit. Here a front
      # answers the first three requests that way, then forwards to the real
      # MinIO, so the bucket that the uploads and the finalize's read-back
      # use is the one created after the refusals.
      let front = startUnreadyFront("unready-front", refuseFirst = 3)
      let standin = startStandin("unready", SliceUploadPresignedUrl, storeUrl = front.url)
      var seen: seq[(string, string, int)]
      for r in front.getJson("/_test/requests"):
        seen.add (r["method"].getStr(), r["path"].getStr(), r["status"].getInt())
      check seen.len == 4
      if seen.len == 4:
        for i in 0 ..< 3:
          check seen[i] == ("PUT", "/sender-unready", 503)
        check seen[3] == ("PUT", "/sender-unready", 200)
      let up = uploadTwoSlices(standin, "unready")
      var state = up.state
      check state.finalizeManagedUpload(up.backend, finalizeRequest(receiptsOf(up))).ok
      let objects = standin.getJson("/_test/objects")
      for i, r in up.results:
        check objects[r.receipt.objectKey]["sha256"].getStr() == up.items[i].sha256

    test "presigned-url: the object store's refusal is reported, not taken for an upload":
      # The stand-in issues URLs whose signature MinIO does not accept: the
      # upload fails naming the store's answer, and nothing is finalized.
      let standin = startStandin("badsig", SliceUploadPresignedUrl, badSignature = true)
      let up = uploadTwoSlices(standin, "badsig")
      for r in up.results:
        check not r.ok
        check "object store refused the presigned upload" in r.err.message
        check "HTTP 403" in r.err.message
      check standin.requestsTo("/local-storage/").len == 0

    test "local-storage: every object through the local-storage route, no slice-upload-url":
      let standin = startStandin("local", SliceUploadLocalStorage)
      let up = uploadTwoSlices(standin, "local")
      var receipts: seq[(ManagedUploadObject, ManagedUploadReceipt)]
      for i, r in up.results:
        check r.ok
        receipts.add (up.items[i], r.receipt)
      check standin.requestsTo("/local-storage/objects/").len == 2
      check standin.requestsTo("/slice-upload-url").len == 0
      var state = up.state
      check state.finalizeManagedUpload(up.backend, finalizeRequest(receipts)).ok

    test "a session that names no method takes the local-storage route":
      let standin = startStandin("absent", "absent")
      let up = uploadTwoSlices(standin, "absent")
      for r in up.results:
        check r.ok
      check standin.requestsTo("/local-storage/objects/").len == 2
      check standin.requestsTo("/slice-upload-url").len == 0

    test "an unknown method is refused, not retried, and nothing is written":
      let standin = startStandin("unknown", "carrier-pigeon")
      let up = uploadTwoSlices(standin, "unknown")
      for r in up.results:
        check not r.ok
        check not r.err.retryable
        check "carrier-pigeon" in r.err.message
      check standin.requestsTo("/local-storage/").len == 0
      check standin.requestsTo("/slice-upload-url").len == 0

    test "an issued key other than the sender's is refused, not retried":
      let standin = startStandin("wrongkey", SliceUploadPresignedUrl, wrongKey = true)
      let up = uploadTwoSlices(standin, "wrongkey")
      for r in up.results:
        check not r.ok
        check not r.err.retryable
        check "other-" in r.err.message
      check standin.requestsTo("/slice-upload-url").len == 2

  suite "codetracer-ci sender retries":
    test "a finalize slower than its timeout fails on one attempt (negative control)":
      # The `slow:3` step really outlasts a 1 s finalize timeout: without
      # retrying, the finalize fails, retryably, naming the timeout.
      let standin = startStandin("slow-once", SliceUploadPresignedUrl, finalizeScript = "slow:3")
      let up = uploadTwoSlices(standin, "slow-once", finalizeTimeoutMs = 1000)
      var state = up.state
      let finalized = state.tryFinalizeManagedUpload(up.backend, finalizeRequest(receiptsOf(up)), noManagedRetry())
      check not finalized.ok
      check finalized.err.retryable
      check "did not answer within 1000 ms" in finalized.err.message
      check standin.finalizeTimes().len == 1

    test "a finalize slower than its timeout is retried, and the retry finalizes":
      # The first finalize is answered only after the sender gives up on it
      # (`stall`), so it outlasts the timeout whatever that is. The timeout
      # is the one every other request of the sender has, not the negative
      # control's 1 s: the retry must answer within it. The retry's 204 is
      # scripted (`accept`) without reading storage, so object-store latency
      # cannot cost it that timeout either (a loaded host once made its two
      # MinIO reads take over 1 s: a third attempt, then a retry of the
      # retry). Real byte verification follows outside any finalize timeout,
      # over the manifest the sender actually sent, with storage reads made
      # deliberately slow.
      let standin = startStandin("slow-retry", SliceUploadPresignedUrl,
        finalizeScript = "stall,accept", slowObjectReads = 1.5)
      let up = uploadTwoSlices(standin, "slow-retry", finalizeTimeoutMs = RequestTimeoutMs)
      var state = up.state
      let finalized = state.tryFinalizeManagedUpload(up.backend, finalizeRequest(receiptsOf(up)), quickRetries())
      check finalized.ok
      check finalized.err.message == ""
      check standin.finalizeTimes().len == 2
      check state.finalized
      let verified = standin.getJson("/_test/verify-accepted-finalize", timeoutMs = -1)
      check verified["ok"].getBool()
      let objects = verified["objects"]
      check objects.len == up.items.len
      for i, r in up.results:
        check objects[r.receipt.objectKey]["length"].getInt() == int(up.items[i].contentLength)
        check objects[r.receipt.objectKey]["sha256"].getStr() == up.items[i].sha256

    test "503 upload_session_busy and 409 upload_finalizing are retried, Retry-After honored":
      let standin = startStandin("busy", SliceUploadPresignedUrl, finalizeScript = "busy:2,finalizing")
      let up = uploadTwoSlices(standin, "busy")
      var state = up.state
      let finalized = state.tryFinalizeManagedUpload(up.backend, finalizeRequest(receiptsOf(up)), quickRetries())
      check finalized.ok
      let times = standin.finalizeTimes()
      check times.len == 3
      if times.len == 3:
        # The server's Retry-After (2 s) outweighs the policy's 100 ms; the
        # next pause is the policy's own (200 ms).
        check times[1] - times[0] >= 1.9
        check times[2] - times[1] < 1.5

    test "409 slice_content_mismatch is not retried":
      let standin = startStandin("mismatch", SliceUploadPresignedUrl, finalizeScript = "mismatch")
      let up = uploadTwoSlices(standin, "mismatch")
      var state = up.state
      let finalized = state.tryFinalizeManagedUpload(up.backend, finalizeRequest(receiptsOf(up)), quickRetries())
      check not finalized.ok
      check not finalized.err.retryable
      check "409 slice_content_mismatch" in finalized.err.message
      check standin.finalizeTimes().len == 1
      check not state.finalized

    test "the retries end within the budget":
      # Every finalize outlasts the 1 s timeout; with a 2.5 s budget no
      # attempt starts after 2.5 s, so the call returns within the budget
      # plus one attempt's timeout (and scheduling slack).
      let standin = startStandin("budget", SliceUploadPresignedUrl,
        finalizeScript = "slow:3,slow:3,slow:3,slow:3,slow:3,slow:3")
      let up = uploadTwoSlices(standin, "budget", finalizeTimeoutMs = 1000)
      var state = up.state
      let started = epochTime()
      let finalized = state.tryFinalizeManagedUpload(up.backend, finalizeRequest(receiptsOf(up)),
        ManagedRetryPolicy(maxAttempts: 10, initialDelayMs: 200, maxDelayMs: 200, budgetMs: 2500))
      let elapsed = epochTime() - started
      check not finalized.ok
      check finalized.err.retryable
      let attempts = standin.finalizeTimes().len
      check attempts >= 2 and attempts < 10
      check ("after " & $attempts & " attempts: ") in finalized.err.message
      check elapsed < 2.5 + 1.0 + 1.0
      check standin.finalizeTimes()[^1] - standin.finalizeTimes()[0] <= 2.5

    test "the finalize's derived timeout outlasts the former fixed 10 s":
      # No configured timeout and no retry: a finalize that answers after
      # 11 s still finalizes on its one attempt.
      let standin = startStandin("derived", SliceUploadPresignedUrl, finalizeScript = "slow:11")
      let up = uploadTwoSlices(standin, "derived")
      var state = up.state
      let request = finalizeRequest(receiptsOf(up))
      check up.backend.config.finalizeTimeoutMs(request) >= FinalizeBaseTimeoutMs
      let finalized = state.tryFinalizeManagedUpload(up.backend, request, noManagedRetry())
      check finalized.ok
      check standin.finalizeTimes().len == 1

    test "a transient refusal of a slice's upload URL is retried":
      let standin = startStandin("urlbusy", SliceUploadPresignedUrl, failUploadUrls = 2)
      var state = initManagedSenderState("routes-urlbusy")
      let backend = backendFor(standin)
      let item = sliceObject(sliceFile("urlbusy-slice_0000.ct", 5000), 0)
      let uploaded = state.tryUploadWithBackend(backend, item, quickRetries())
      check uploaded.ok
      check standin.requestsTo("/slice-upload-url").len == 3
      # Without retrying, the refusal is what the caller sees.
      let standin2 = startStandin("urlbusy-once", SliceUploadPresignedUrl, failUploadUrls = 1)
      var state2 = initManagedSenderState("routes-urlbusy-once")
      let once = state2.tryUploadWithBackend(backendFor(standin2), item, noManagedRetry())
      check not once.ok
      check once.err.retryable
      check "HTTP 503" in once.err.message
  suite "codetracer-ci sender under a handled signal":
    let previous = installSignalHandler(posix.SIGUSR1, countSignal)
    doAssert previous != posix.SIG_ERR, "SIGUSR1 handler not installed"

    test "a slice write whose wait a signal interrupts is repeated, and the object is stored":
      # The stand-in answers the first write 2 s after it arrives; SIGUSR1
      # arrives 0.7 s into the upload, while the sender waits for that answer.
      let standin = startStandin("eintr-write", SliceUploadLocalStorage, slowLocalWrites = 2.0)
      var state = initManagedSenderState("routes-eintr-write")
      let item = sliceObject(sliceFile("eintr-write-slice_0000.ct", 5000), 0)
      handledSignals = 0
      let killer = signalThisProcessAfter(700)
      let uploaded = state.tryUploadWithBackend(backendFor(standin), item, noManagedRetry())
      discard killer.waitForExit()
      killer.close()
      # Vacuity guards: the signal was delivered and handled, and the write
      # it interrupted was the one sent first (a second write follows only
      # an interrupted one: there is no retry policy here).
      check handledSignals == 1
      check standin.requestsTo("/local-storage/objects/").len == 2
      check uploaded.ok
      check uploaded.err.message == ""
      check standin.storedSha256("eintr-write", uploaded.receipt.objectKey) == item.sha256

    test "a finalize whose wait a signal interrupts is repeated, and the repeat finalizes":
      let standin = startStandin("eintr-finalize", SliceUploadPresignedUrl, finalizeScript = "slow:2")
      let up = uploadTwoSlices(standin, "eintr-finalize")
      var state = up.state
      let request = finalizeRequest(receiptsOf(up))
      handledSignals = 0
      let killer = signalThisProcessAfter(700)
      let finalized = state.tryFinalizeManagedUpload(up.backend, request, noManagedRetry())
      discard killer.waitForExit()
      killer.close()
      check handledSignals == 1
      check standin.finalizeTimes().len == 2
      check finalized.ok
      check finalized.err.message == ""
      check state.finalized

  suite "codetracer-ci sender under a socket error":
    test "a refused connection is not repeated":
      # A port nothing listens on: bound, then closed.
      let probe = newSocket()
      probe.bindAddr(Port(0), "127.0.0.1")
      let refusedPort = probe.getLocalAddr()[1].int
      probe.close()
      var state = initManagedSenderState("routes-refused")
      let item = sliceObject(sliceFile("refused-slice_0000.ct", 5000), 0)
      let backend = newCodetracerCiSenderBackend(CodetracerCiSenderConfig(
        baseUrl: "http://127.0.0.1:" & $refusedPort, tenantId: "tenant-routes",
        bearerToken: Token, platform: "native", serviceName: "inventory", instanceId: "ct-mcr"))
      countedPort = cint(refusedPort)
      countedConnects = 0
      let uploaded = state.tryUploadWithBackend(backend, item, noManagedRetry())
      countedPort = 0
      check not uploaded.ok
      check "failed to create codetracer-ci upload session" in uploaded.err.message
      # One attempt; the counter is not vacuous: it saw that attempt.
      check countedConnects == 1

    test "a refused connection at session creation is not retried by the retry policy":
      # The same refused port under a retry policy: the session failure is
      # reported as not retryable, so the policy makes no second attempt (it
      # used to make five, pausing between them, for every object).
      let probe = newSocket()
      probe.bindAddr(Port(0), "127.0.0.1")
      let refusedPort = probe.getLocalAddr()[1].int
      probe.close()
      var state = initManagedSenderState("routes-refused-policy")
      let item = sliceObject(sliceFile("refused-policy-slice_0000.ct", 5000), 0)
      let backend = newCodetracerCiSenderBackend(CodetracerCiSenderConfig(
        baseUrl: "http://127.0.0.1:" & $refusedPort, tenantId: "tenant-routes",
        bearerToken: Token, platform: "native", serviceName: "inventory", instanceId: "ct-mcr"))
      countedPort = cint(refusedPort)
      countedConnects = 0
      let uploaded = state.tryUploadWithBackend(backend, item, quickRetries())
      countedPort = 0
      check not uploaded.ok
      check not uploaded.err.retryable
      check "failed to create codetracer-ci upload session" in uploaded.err.message
      check "attempts" notin uploaded.err.message
      check countedConnects == 1

  suite "codetracer-ci sender session retries":
    test "a 503 at session creation is retried, and the retry uploads":
      let standin = startStandin("sessbusy", SliceUploadPresignedUrl, failSessions = 2)
      var state = initManagedSenderState("routes-sessbusy")
      let item = sliceObject(sliceFile("sessbusy-slice_0000.ct", 5000), 0)
      let uploaded = state.tryUploadWithBackend(backendFor(standin), item, quickRetries())
      check uploaded.ok
      check standin.requestsTo("/upload-session").len == 3
      # Without retrying, the refusal is what the caller sees, as retryable.
      let standin2 = startStandin("sessbusy-once", SliceUploadPresignedUrl, failSessions = 1)
      var state2 = initManagedSenderState("routes-sessbusy-once")
      let once = state2.tryUploadWithBackend(backendFor(standin2), item, noManagedRetry())
      check not once.ok
      check once.err.retryable
      check "HTTP 503" in once.err.message

  suite "codetracer-ci sender redirects":
    test "a presigned write answered 302 is a failed write, not a GET taken for one":
      # Followed, the 302 becomes a body-less GET that the sink answers 200,
      # and the sender would hold a receipt for an object it never wrote.
      let (standin, sink) = redirectedStandin("store302", SliceUploadPresignedUrl, "store=302")
      let uploaded = standin.uploadOne("store302")
      check not uploaded.ok
      check uploaded.receipt.objectKey == ""
      checkRedirectRefused(uploaded.err, 302)
      let writes = standin.requestsTo("/_store/")
      check writes.len == 1
      for w in writes:
        check w["method"].getStr() == "PUT"
        check not w["authorization"].getBool()
      check sink.sinkRequests().len == 0

    test "a presigned write answered 307 does not resend the bytes elsewhere":
      let (standin, sink) = redirectedStandin("store307", SliceUploadPresignedUrl, "store=307")
      let uploaded = standin.uploadOne("store307")
      check not uploaded.ok
      checkRedirectRefused(uploaded.err, 307)
      check standin.requestsTo("/_store/").len == 1
      check sink.sinkRequests().len == 0

    test "a slice-upload-url request answered 307 does not take the CI token to another port":
      let (standin, sink) = redirectedStandin("url307", SliceUploadPresignedUrl, "upload-url=307")
      let uploaded = standin.uploadOne("url307")
      check not uploaded.ok
      checkRedirectRefused(uploaded.err, 307)
      check "slice upload URL" in uploaded.err.message
      check standin.requestsTo("/slice-upload-url").len == 1
      check sink.tokensAt() == 0
      check sink.sinkRequests().len == 0

    test "a local-storage write answered 308 sends neither the token nor the bytes on":
      let (standin, sink) = redirectedStandin("local308", SliceUploadLocalStorage, "local=308")
      let uploaded = standin.uploadOne("local308")
      check not uploaded.ok
      checkRedirectRefused(uploaded.err, 308)
      check standin.requestsTo("/local-storage/objects/").len == 1
      check sink.tokensAt() == 0
      check sink.sinkRequests().len == 0

    test "an upload session request answered 301 is not replayed as a GET":
      let (standin, sink) = redirectedStandin("session301", SliceUploadPresignedUrl, "session=301")
      let uploaded = standin.uploadOne("session301")
      check not uploaded.ok
      checkRedirectRefused(uploaded.err, 301)
      check "failed to create codetracer-ci upload session" in uploaded.err.message
      check standin.requestsTo("/upload-session").len == 1
      check sink.sinkRequests().len == 0

    test "a finalize answered 303 is not replayed as a GET and taken for a finalize":
      # The slices go to MinIO as usual; only the finalize is redirected.
      # Followed, the 303 becomes a GET that the sink answers 200, which the
      # sender would report as a committed upload.
      let (standin, sink) = redirectedStandin("finalize303", SliceUploadPresignedUrl, "finalize=303")
      let up = uploadTwoSlices(standin, "finalize303")
      var state = up.state
      let finalized = state.tryFinalizeManagedUpload(up.backend, finalizeRequest(receiptsOf(up)), quickRetries())
      check not finalized.ok
      checkRedirectRefused(finalized.err, 303)
      check "finalize" in finalized.err.message
      check standin.finalizeTimes().len == 1
      check not state.finalized
      check sink.sinkRequests().len == 0
finally:
  stopAll()
