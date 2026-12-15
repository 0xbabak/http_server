/*
 * server_internal.h - data structures shared by the event loop (server.c)
 * and the request handlers (handler.c).
 */
#ifndef SERVER_INTERNAL_H
#define SERVER_INTERNAL_H

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <sys/types.h>
#include <time.h>

#include "buffer.h"
#include "http_parser.h"
#include "server.h"

typedef struct server server_t;
typedef struct worker worker_t;

typedef struct conn {
    int            fd;
    worker_t      *w;
    buffer_t       in;           /* bytes received, not yet consumed by the parser */
    buffer_t       out;          /* serialized responses waiting to be sent */
    http_request_t req;          /* parser state for the request at in.off */

    int            file_fd;      /* static file being streamed with sendfile(2), or -1 */
    off_t          file_off;
    off_t          file_end;

    uint64_t       last_active;  /* ms, monotonic; drives the idle timeout */
    struct conn   *prev, *next;  /* worker's LRU list, least recently active first */

    unsigned       peer_closed       : 1;
    unsigned       close_after_write : 1;
    unsigned       in_full           : 1;
} conn_t;

typedef struct {
    int   *fds;
    size_t n, cap;
} fdvec_t;

/* Written by one thread (the owner), read by anyone: relaxed atomics, no lock prefix. */
typedef struct {
    _Atomic uint64_t accepted;
    _Atomic uint64_t requests;
    _Atomic uint64_t timeouts;
    _Atomic uint64_t errors;
    _Atomic uint64_t bytes_out;
    _Atomic int64_t  active;
} worker_stats_t;

#define STAT_ADD(w, field, v)                                                        \
    atomic_store_explicit(&(w)->stats.field,                                         \
        atomic_load_explicit(&(w)->stats.field, memory_order_relaxed) + (v),         \
        memory_order_relaxed)
#define STAT_INC(w, field) STAT_ADD(w, field, 1)
#define STAT_GET(w, field) atomic_load_explicit(&(w)->stats.field, memory_order_relaxed)

struct worker {
    int             id;
    pthread_t       thread;
    int             epfd;
    int             evfd;          /* eventfd: "new connections queued" / "shut down" */
    server_t       *srv;

    pthread_mutex_t qlock;         /* protects `pending` */
    fdvec_t         pending;       /* fds handed over by the acceptor */
    fdvec_t         spare;         /* swapped with `pending` to drain it outside the lock */

    conn_t         *lru_head, *lru_tail;
    size_t          nconns;

    int             draining;
    uint64_t        drain_deadline;
    uint64_t        now;           /* ms, refreshed once per loop iteration */

    time_t          date_sec;
    char            date[40];      /* cached IMF-fixdate for the Date header */

    worker_stats_t  stats;
};

struct server {
    server_config_t cfg;
    int             listen_fd;
    int             docroot_fd;
    size_t          max_in;        /* largest input buffer a connection may hold */
    worker_t      **workers;
    int             nworkers;
    uint64_t        start_ms;
    _Atomic int     stopping;
    _Atomic int     force;
    _Atomic int     running_workers;
};

uint64_t now_ms(void);

#endif
