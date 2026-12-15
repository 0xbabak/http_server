# cserve

A multithreaded HTTP/1.1 server in C, built on POSIX sockets, a pthread worker pool and edge-triggered `epoll`. It has no dependencies beyond libc.

- **Non-blocking request pipeline** with keep-alive, HTTP pipelining and zero-copy `sendfile`
- **Incremental HTTP parser**: a resumable state machine that never re-scans or copies bytes
- **Connection timeouts** using an O(1) LRU list per worker
- **Graceful shutdown**: stops accepting, finishes in-flight requests, then exits
- **~200,000 requests/sec across 1,000 concurrent clients**, with zero errors

## Quick start

Requires Linux (on Windows, use WSL).

```sh
make                        # builds bin/cserve and bin/loadgen
./bin/cserve -p 8080 -d www
make test                   # functional tests
make bench                  # 1,000-client benchmark
```

Options: `-p` port, `-b` bind address, `-t` worker threads, `-d` docroot, `-T` timeout (s), `-g` shutdown grace period (s), `-m` max body size, `-B` backlog.

Routes: `GET /`, `GET /health`, `GET /stats`, `POST /echo`, `GET /static/<path>`.

## Architecture

```
  clients --> acceptor thread (epoll: listen socket + signalfd)
                 | round-robin hand-off via queue + eventfd
     +-----------+-----------+-----------+
     v           v           v           v
  worker 0    worker 1    worker 2 ... worker N-1   (pthreads, one epoll loop each)
```

- Each connection belongs to one worker for its whole life, so the request path takes no locks.
- Workers read, parse, handle and write without blocking. When a socket is full, they resume on the next `EPOLLOUT` edge.
- Each worker keeps its connections in a list ordered by last activity. The front of the list is always the next connection to time out, and it sets the `epoll_wait` timeout.
- On `SIGINT`/`SIGTERM`, the listener closes and idle connections are dropped. In-flight requests finish with `Connection: close`. A second signal forces an immediate exit.

## Benchmarks

`GET /` with 1,000 concurrent keep-alive connections. Tested on 8 vCPUs under WSL2, with the server and client on the same machine:

| server threads | requests/sec | p50 | p99 |
|---:|---:|---:|---:|
| 1 | 32,964 | 29.2 ms | 41.5 ms |
| 2 | 76,052 | 12.6 ms | 18.8 ms |
| **4** | **202,803** | **4.7 ms** | **9.0 ms** |
