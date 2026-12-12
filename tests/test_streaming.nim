import
  std/[atomics, nativesockets, net, os, strutils, times],
  mummy

const
  TestPort = 18089

var disconnectChunksSent: Atomic[int]
var disconnectAbortedMs: Atomic[int]

proc handler(request: Request) =
  ## Serve streaming and ping test endpoints.
  case request.uri
  of "/sse":
    var headers: mummy.HttpHeaders
    headers["Content-Type"] = "text/event-stream"
    headers["Cache-Control"] = "no-cache"
    headers["Content-Length"] = "999" # Must be stripped by startStream.
    request.startStream(200, headers)
    doAssert request.responded
    doAssert request.streaming
    doAssert request.isConnected()
    doAssert request.sendChunk("data: first\n\n")
    sleep(220)
    doAssert request.sendChunk("data: second\n\n")
    sleep(220)
    doAssert request.sendChunk("data: third\n\n")
    request.finishStream()
    doAssert not request.streaming
  of "/disconnect":
    var headers: mummy.HttpHeaders
    headers["Content-Type"] = "text/event-stream"
    request.startStream(200, headers)
    let t0 = epochTime()
    var sent = 0
    for i in 0 ..< 200:
      if not request.sendChunk("data: tick " & $i & "\n\n"):
        break
      inc sent
      sleep(15)
    disconnectChunksSent.store(sent, moRelease)
    disconnectAbortedMs.store(int((epochTime() - t0) * 1000.0), moRelease)
    request.finishStream()
  of "/autofinish":
    var headers: mummy.HttpHeaders
    headers["Content-Type"] = "text/plain"
    request.startStream(200, headers)
    request.sendChunk("hello ")
    request.sendChunk("world")
    # Intentionally omit finishStream() to verify workerProc auto-finalizes.
  of "/ping":
    var headers: mummy.HttpHeaders
    headers["Content-Type"] = "text/plain"
    request.respond(200, headers, "pong")
  else:
    request.respond(404)

let server = newServer(handler, workerThreads = 4)

proc recvSome(sock: Socket, buf: var string): int =
  ## Perform a single non-accumulating recv() syscall so chunks are observed as they arrive.
  int(nativesockets.recv(sock.getFd(), addr buf[0], buf.len.cint, 0))

proc readUntil(sock: Socket, marker: string): string =
  ## Read from a TCP socket until marker appears in the accumulated buffer.
  var buf = newString(1024)
  while marker notin result:
    let n = recvSome(sock, buf)
    doAssert n > 0, "unexpected EOF waiting for marker"
    result.add(buf[0 ..< n])

var requesterThread: Thread[void]

proc requesterProc() =
  ## Verify incremental chunked delivery, keep-alive reuse, auto-finish, and HTTP/1.0 streaming.
  server.waitUntilReady()

  # 1. Incremental HTTP/1.1 SSE delivery + keep-alive reuse on the same TCP socket.
  block:
    let sock = newSocket()
    defer: sock.close()
    sock.connect("127.0.0.1", Port(TestPort))
    sock.send("GET /sse HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n")

    var acc = ""
    var tFirst = -1.0
    var tThird = -1.0
    var buf = newString(512)
    while "0\r\n\r\n" notin acc:
      let n = recvSome(sock, buf)
      doAssert n > 0, "unexpected EOF during chunked stream"
      acc.add(buf[0 ..< n])
      let now = epochTime()
      if tFirst < 0.0 and "data: first\n\n" in acc:
        tFirst = now
      if tThird < 0.0 and "data: third\n\n" in acc:
        tThird = now

    let headerEnd = acc.find("\r\n\r\n")
    doAssert headerEnd > 0
    let headersPart = acc[0 ..< headerEnd].toLowerAscii()
    doAssert "transfer-encoding: chunked" in headersPart
    doAssert "content-length:" notin headersPart
    doAssert "content-type: text/event-stream" in headersPart
    doAssert "data: first\n\n" in acc
    doAssert "data: second\n\n" in acc
    doAssert "data: third\n\n" in acc
    doAssert tFirst > 0.0 and tThird > 0.0
    doAssert (tThird - tFirst) >= 0.30,
      "chunks arrived buffered instead of incrementally: delta=" & $(tThird - tFirst)

    # Reuse the exact same keep-alive socket for a normal request.
    sock.send("GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    let pingResp = readUntil(sock, "pong")
    doAssert "HTTP/1.1 200" in pingResp
    doAssert pingResp.endsWith("pong")

  # 2. Auto-finish when handler omits finishStream().
  block:
    let sock = newSocket()
    defer: sock.close()
    sock.connect("127.0.0.1", Port(TestPort))
    sock.send("GET /autofinish HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    let raw = readUntil(sock, "0\r\n\r\n")
    doAssert "6\r\nhello \r\n" in raw
    doAssert "5\r\nworld\r\n" in raw

  # 3. HTTP/1.0 streaming (close-delimited, no chunked framing).
  block:
    let sock = newSocket()
    defer: sock.close()
    sock.connect("127.0.0.1", Port(TestPort))
    sock.send("GET /autofinish HTTP/1.0\r\nHost: localhost\r\n\r\n")
    var raw = ""
    var buf = newString(512)
    while true:
      let n = recvSome(sock, buf)
      if n <= 0:
        break
      raw.add(buf[0 ..< n])
    let headerEnd = raw.find("\r\n\r\n")
    doAssert headerEnd > 0
    let headersPart = raw[0 ..< headerEnd].toLowerAscii()
    let bodyPart = raw[headerEnd + 4 .. ^1]
    doAssert "transfer-encoding" notin headersPart
    doAssert "content-length" notin headersPart
    doAssert bodyPart == "hello world"

  # 4. Mid-stream client disconnect flips isConnected()/sendChunk() to false immediately.
  block:
    disconnectChunksSent.store(-1, moRelease)
    disconnectAbortedMs.store(-1, moRelease)
    let sock = newSocket()
    sock.connect("127.0.0.1", Port(TestPort))
    sock.send("GET /disconnect HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    discard readUntil(sock, "data: tick 0\n\n")
    sock.close()
    let waitStart = epochTime()
    while disconnectAbortedMs.load(moAcquire) < 0 and (epochTime() - waitStart) < 2.0:
      sleep(10)
    let sent = disconnectChunksSent.load(moAcquire)
    let elapsedMs = disconnectAbortedMs.load(moAcquire)
    doAssert sent >= 1 and sent < 20, "handler failed to abort quickly on disconnect: sent=" & $sent
    doAssert elapsedMs >= 0 and elapsedMs < 500, "handler abort took too long: " & $elapsedMs & "ms"

  server.close()

createThread(requesterThread, requesterProc)
server.serve(Port(TestPort), "127.0.0.1")
joinThread(requesterThread)
