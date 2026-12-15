# cserve: a multithreaded epoll HTTP server in C

A from-scratch HTTP/1.1 server for Linux, written in C11 with POSIX sockets,
a pthread worker pool and edge-triggered `epoll`. There are no dependencies
beyond libc.

- **Non-blocking request pipeline**: read, parse, handle and write on non-blocking sockets, with keep-alive and HTTP pipelining.
- **Incremental HTTP parser**: a resumable byte-level state machine. It never re-scans bytes and never copies.
- **Connection timeouts**: an O(1) LRU list per worker. A half-sent request gets a `408`; an idle keep-alive connection is closed.
- **Graceful shutdown**: on `SIGINT`/`SIGTERM` the server stops accepting, finishes in-flight requests, closes idle connections and then exits.
- **Benchmarked at ~200,000 requests/sec across 1,000 concurrent clients** with zero errors (see [Benchmarks](#benchmarks)).

## Quick start

It needs Linux (for `epoll`, `eventfd`, `signalfd` and `sendfile`). On Windows, use WSL.

```sh
make                       # builds bin/cserve and bin/loadgen
./bin/cserve -p 8080 -d www

curl localhost:8080/                  # Hello, World!
curl localhost:8080/static/           # www/index.html via sendfile(2)
curl localhost:8080/stats             # live counters (JSON)
curl -d 'ping' localhost:8080/echo    # echoes the request body

make test                  # 35 functional tests (python3, stdlib only)
make bench                 # 1,000-client benchmark
```

### Options

| flag | default | meaning |
|---|---|---|
| `-p, --port` | 8080 | listen port |
| `-b, --bind` | 0.0.0.0 | IPv4 bind address |
| `-t, --threads` | #CPUs | worker threads, each with its own epoll loop |
| `-d, --docroot` | none | directory served under `/static/` |
| `-T, --timeout` | 10 s | idle / slow-client timeout |
| `-g, --grace` | 5 s | how long shutdown waits for in-flight requests |
| `-m, --max-body` | 1 MiB | largest accepted request body (`413` above it) |
| `-B, --backlog` | 4096 | `listen(2)` backlog |

## Architecture

```
                 +--------------------+
  clients -----> |  acceptor thread   |   epoll: listening socket + signalfd
                 +--------------------+
                    |  accept4() batch -> round-robin -> worker queue + eventfd poke
       +------------+------------+------------+
       v            v            v            v
   worker 0     worker 1     worker 2  ...  worker N-1        pthread pool
   epoll (ET)   epoll (ET)   epoll (ET)     epoll (ET)
   conns, LRU   conns, LRU   conns, LRU     conns, LRU
```

- **One owner per connection.** The acceptor hands each new socket to one
  worker, and that worker owns it until it closes. The hot path (read, parse,
  handle, write) never takes a lock. The only shared state is each worker's
  hand-off queue, which the acceptor fills under a mutex. The worker swaps the
  whole queue out in O(1) and is woken by an `eventfd`, once per accept batch
  rather than once per connection.
- **Edge-triggered epoll.** Each connection is registered once for
  `EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET`. Because the trigger is
  edge-based, `EPOLLOUT` only fires after a full socket buffer drains, so
  there is never an `epoll_ctl(MOD)` when switching between reading and
  writing. A short `recv()` means the socket is empty, which saves the extra
  syscall that would only have returned `EAGAIN`.
- **Stats without contention.** Each worker has its own counters, written
  only by that worker with relaxed atomics (a plain load and store, no `lock`
  prefix). Workers are allocated on separate cache lines. `/stats` sums them.

### The non-blocking request pipeline ([src/server.c](src/server.c))

`conn_drive()` takes a connection as far as it can go without blocking:

1. **read**: `recv()` until `EAGAIN`, EOF or the per-connection input cap.
2. **parse and handle**: every complete request in the buffer is handled in
   order (pipelining) and its response is appended to the output buffer.
   Handling stops when the output passes a 256 KiB high-water mark or a file
   is being streamed, so one client can't run up memory.
3. **write**: `send()` the output buffer, then `sendfile()` any static file.
   On `EAGAIN` it returns, and the next `EPOLLOUT` edge resumes from the same
   spot.
4. If it stopped for backpressure and the output has now drained, it loops to
   process the requests still queued.

### Incremental parser ([src/http_parser.c](src/http_parser.c))

- A 14-state machine that keeps its position (`pos`) between calls. A request
  that arrives one byte per packet costs O(n) in total, not O(n²).
- **Zero-copy.** The method, URI, headers and body are stored as offsets from
  the start of the request. The offsets stay valid when the connection buffer
  is compacted or `realloc`'d.
- **Hardened.** Each limit is enforced while bytes are scanned:
  - line, header and body size: `414`, `431` and `413`
  - header count: `431`
  - unsupported HTTP version: `505`
  - chunked uploads, which are not implemented: `501`
  - request-smuggling vectors (conflicting `Content-Length`, `Content-Length` together with `Transfer-Encoding`, obsolete line folding): `400`
  - missing `Host` on HTTP/1.1: `400`
- Keep-alive follows HTTP/1.0 and HTTP/1.1 defaults plus the `Connection` header.

### Timeouts

Every connection uses the same timeout, so each worker keeps its connections
in a doubly linked list ordered by last activity:

- Touching a connection moves it to the tail in O(1).
- The head is always the next connection to expire.
- The `epoll_wait` timeout is `head.last_active + timeout - now`.

Expiring costs O(number of expired connections). This needs no timer heap and
no timerfd per connection. Any read or write progress counts as activity, so
the same timeout covers slow readers, slow writers and idle keep-alive.

### Graceful shutdown

`SIGINT`/`SIGTERM` are blocked in every thread and read synchronously from a
`signalfd` in the acceptor's epoll loop, so no async-signal-safety problems
can arise. On the first signal:

1. The acceptor closes the listening socket, so new connections are refused.
2. Each worker is told to drain:
   - Idle keep-alive connections are closed at once.
   - In-flight requests (even half-received ones) are finished and answered with `Connection: close`.
   - Responses still being written are completed.
3. Each worker exits when it has no connections left or when the grace period
   (`-g`) ends. A **second signal** forces an immediate exit.
4. The acceptor joins the workers, logs totals and frees everything.

### Robustness

- File-descriptor exhaustion (`EMFILE`): a spare fd is reserved and used to
  accept-and-close, so the level-triggered listener doesn't spin.
- `RLIMIT_NOFILE` is raised to the hard limit at startup.
- `SIGPIPE` is ignored and `MSG_NOSIGNAL` is used on sends.
- Static paths are percent-decoded, and any `..` segment is rejected, so
  requests can't escape the docroot.

## Routes

| route | |
|---|---|
| `GET /` | `Hello, World!` (the benchmark target) |
| `GET /health` | `{"status":"ok"}` |
| `GET /stats` | uptime, active/total connections, requests, timeouts, parse errors, bytes sent |
| `POST /echo` | echoes the body back with the request's `Content-Type` |
| `GET /static/<path>` | file from `--docroot` via zero-copy `sendfile(2)` (`/static/` serves `index.html`) |

`HEAD` works on every GET route. Wrong methods get `405` with an `Allow`
header, and unknown methods get `501`.

## Benchmarks

`make bench` starts the server and drives it with **[bench/loadgen.c](bench/loadgen.c)**,
the load generator included in this repo. It is a multithreaded epoll client
that works like `wrk`: it keeps C keep-alive connections open, sends the next
request as soon as each response arrives, and records latency in an HDR-style
log-linear histogram. If `wrk` is installed, the script also runs it.

Test setup: 8 vCPUs on WSL2 (Ubuntu 24.04, gcc 13, `-O2`). The server and
the client ran on the same machine and split the cores. `GET /`, 1,000
concurrent connections, 10 seconds after a 2-second warm-up:

| server threads | requests/sec | p50 | p99 | p99.9 | errors |
|---:|---:|---:|---:|---:|---:|
| 1 | 32,964 | 29.2 ms | 41.5 ms | 45.3 ms | 0 |
| 2 | 76,052 | 12.6 ms | 18.8 ms | 22.8 ms | 0 |
| **4** | **202,803** | **4.7 ms** | **9.0 ms** | **13.7 ms** | **0** |

The server's own shutdown log matched the client's count (2.43M requests
including the warm-up). Your numbers will depend on hardware. Running the
client on a separate machine removes the competition for cores.

```sh
SERVER_THREADS=4 CLIENT_THREADS=4 CONNS=1000 DURATION=10 ./bench/run_bench.sh
./bin/loadgen -c 1000 -t 4 -d 10 -P 8 http://127.0.0.1:8080/   # with 8-deep pipelining
```

## Testing

[tests/test_server.py](tests/test_server.py) has 35 black-box tests over raw
sockets:

- keep-alive, and a 2,000-request pipeline
- a request sent one byte at a time, and a request split across packets with a pipelined tail
- a 3 MB `sendfile` with a request pipelined behind it
- every `4xx`/`5xx` rejection path, and path traversal
- the idle timeout, the `408` on a slow request, and activity resetting the timer
- 300 concurrent clients
- graceful drain, grace-period expiry, and forced shutdown on a second signal

The suite passes on the normal build and under the sanitizers:

```sh
make test                                  # normal build
make asan && make test                     # AddressSanitizer + UBSan: no reports
make tsan && setarch $(uname -m) -R make test   # ThreadSanitizer: no reports
```

On newer kernels TSan needs ASLR turned off (`setarch ... -R`), or it aborts
with "unexpected memory mapping".

## Layout

```
src/main.c           CLI parsing
src/server.c         acceptor, worker event loops, connection pipeline, timeouts, shutdown
src/handler.c        routing, responses, static files
src/http_parser.c    incremental HTTP/1.1 request parser
src/buffer.c         growable byte buffer with read cursor
bench/loadgen.c      epoll load generator
bench/run_bench.sh   benchmark driver
tests/test_server.py functional tests
```

## Limitations

- Supports HTTP/1.0 and HTTP/1.1 only: no TLS, no HTTP/2, and no chunked
  *request* bodies (they get `501`). Responses always carry a
  `Content-Length`.
- Supports IPv4 only.
- Static files are served without caching headers or range requests.
