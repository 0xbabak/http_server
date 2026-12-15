/*
 * server.c - acceptor thread + pool of epoll worker threads.
 *
 *                 +-------------------+
 *   clients ----> |  acceptor (main)  |  epoll: listen fd + signalfd
 *                 +-------------------+
 *                    | round-robin: push fd onto worker queue, poke eventfd
 *        +-----------+-----------+-----------+
 *        v           v           v           v
 *    worker 0    worker 1    worker 2  ...  worker N-1     (pthreads)
 *    epoll ET    epoll ET    epoll ET       epoll ET
 *    conns+LRU   conns+LRU   conns+LRU      conns+LRU
 *
 * Every connection is owned by exactly one worker for its whole life, so the
 * request path (read -> parse -> handle -> write) takes no locks at all. The
 * only shared structure is each worker's small hand-off queue.
 *
 * Timeouts: each worker keeps its connections in a doubly-linked list ordered
 * by last activity. Since all connections share one timeout value, the head
 * is always the next to expire: touching is O(1), expiring is O(expired), and
 * the epoll_wait timeout is just head->last_active + timeout - now.
 *
 * Graceful shutdown: SIGINT/SIGTERM arrive on a signalfd. The acceptor closes
 * the listening socket and tells every worker to drain: idle keep-alive
 * connections are closed immediately, in-flight requests are finished and
 * answered with "Connection: close", and anything still open when the grace
 * period ends (or on a second signal) is closed by force.
 */
#include "server.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/sendfile.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include "handler.h"
#include "log.h"
#include "server_internal.h"

#define MAX_EVENTS      512
#define READ_CHUNK      16384
#define OUT_HIGH_WATER  (256 * 1024)   /* stop handling pipelined requests above this */
#define OUT_SHRINK      (256 * 1024)   /* free output buffers that grew beyond this */
#define SENDFILE_CHUNK  (1 << 20)

uint64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

static void update_date(worker_t *w)
{
    time_t t = time(NULL);
    if (t == w->date_sec)
        return;
    struct tm tm;
    gmtime_r(&t, &tm);
    strftime(w->date, sizeof w->date, "%a, %d %b %Y %H:%M:%S GMT", &tm);
    w->date_sec = t;
}

/* ------------------------------------------------------------------------ */
/* LRU list for timeouts                                                     */
/* ------------------------------------------------------------------------ */

static void lru_remove(worker_t *w, conn_t *c)
{
    if (c->prev) c->prev->next = c->next; else w->lru_head = c->next;
    if (c->next) c->next->prev = c->prev; else w->lru_tail = c->prev;
    c->prev = c->next = NULL;
}

static void lru_append(worker_t *w, conn_t *c)
{
    c->prev = w->lru_tail;
    c->next = NULL;
    if (w->lru_tail) w->lru_tail->next = c; else w->lru_head = c;
    w->lru_tail = c;
}

static void conn_touch(conn_t *c)
{
    worker_t *w = c->w;
    c->last_active = w->now;
    if (w->lru_tail != c) {
        lru_remove(w, c);
        lru_append(w, c);
    }
}

/* ------------------------------------------------------------------------ */
/* Connection lifecycle                                                      */
/* ------------------------------------------------------------------------ */

static void conn_create(worker_t *w, int fd)
{
    conn_t *c = calloc(1, sizeof *c);
    if (!c) {
        close(fd);
        return;
    }
    c->fd = fd;
    c->w = w;
    c->file_fd = -1;
    buf_init(&c->in);
    buf_init(&c->out);
    http_request_reset(&c->req);

    /* Edge-triggered, and subscribed to EPOLLOUT up front: with ET that only
     * fires when a full socket buffer drains, and saves an epoll_ctl(MOD)
     * every time a write would block. Adding a socket that already has data
     * queued reports it immediately, so nothing that arrived before this
     * point is missed. */
    struct epoll_event ev = {
        .events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET,
        .data.ptr = c,
    };
    if (epoll_ctl(w->epfd, EPOLL_CTL_ADD, fd, &ev) < 0) {
        LOG_WARN("worker %d: epoll_ctl ADD: %s", w->id, strerror(errno));
        close(fd);
        free(c);
        return;
    }
    c->last_active = w->now;
    lru_append(w, c);
    w->nconns++;
    STAT_INC(w, accepted);
    STAT_INC(w, active);
}

static void conn_close(conn_t *c)
{
    worker_t *w = c->w;
    lru_remove(w, c);
    close(c->fd);   /* also removes it from the epoll set */
    if (c->file_fd >= 0)
        close(c->file_fd);
    buf_free(&c->in);
    buf_free(&c->out);
    free(c);
    w->nconns--;
    STAT_ADD(w, active, -1);
}

/* Close after a response that said "Connection: close": send FIN first. */
static void conn_close_graceful(conn_t *c)
{
    shutdown(c->fd, SHUT_WR);
    conn_close(c);
}

static int conn_is_idle(const conn_t *c)
{
    return buf_readable(&c->in) == 0 && buf_readable(&c->out) == 0 && c->file_fd < 0;
}

/* ------------------------------------------------------------------------ */
/* The non-blocking request pipeline: read -> parse -> handle -> write       */
/* ------------------------------------------------------------------------ */

/* Read until EAGAIN (edge-triggered), EOF, or the input cap. -1 = fatal. */
static int conn_read(conn_t *c)
{
    size_t max_in = c->w->srv->max_in;
    c->in_full = 0;
    if (c->peer_closed || c->close_after_write)
        return 0;

    for (;;) {
        size_t used = buf_readable(&c->in);
        if (used >= max_in) {
            c->in_full = 1;     /* resume once the parser frees space */
            return 0;
        }
        size_t want = max_in - used < READ_CHUNK ? max_in - used : READ_CHUNK;
        if (buf_reserve(&c->in, want) < 0)
            return -1;
        size_t space = c->in.cap - c->in.len;
        if (space > max_in - used)
            space = max_in - used;

        ssize_t n = recv(c->fd, c->in.data + c->in.len, space, 0);
        if (n > 0) {
            c->in.len += (size_t)n;
            conn_touch(c);
            /* A short read means the socket was drained; any later data
             * raises a new edge, so skip the extra recv() that would only
             * return EAGAIN. */
            if ((size_t)n < space)
                return 0;
            continue;
        }
        if (n == 0) {
            c->peer_closed = 1;
            return 0;
        }
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return 0;
        return -1;
    }
}

/*
 * Parse and answer every complete request in the input buffer (HTTP
 * pipelining). Returns 1 if it stopped because of output backpressure while
 * more input is waiting, so the caller should come back after flushing.
 */
static int process_requests(conn_t *c)
{
    worker_t *w = c->w;

    while (!c->close_after_write) {
        if (c->file_fd >= 0 || buf_readable(&c->out) >= OUT_HIGH_WATER)
            return buf_readable(&c->in) > 0;

        size_t avail = buf_readable(&c->in);
        if (avail == 0)
            return 0;

        const char *base = buf_rptr(&c->in);
        http_parse_result_t rc = http_parse(&c->req, base, avail, w->srv->cfg.max_body);
        if (rc == HTTP_PARSE_INCOMPLETE)
            return 0;
        if (rc == HTTP_PARSE_ERROR) {
            STAT_INC(w, errors);
            send_error_response(c, c->req.error_status);
            c->close_after_write = 1;
            return 0;
        }

        int keep = c->req.keep_alive && !w->draining;
        handle_request(c, base, keep);
        STAT_INC(w, requests);
        if (!keep)
            c->close_after_write = 1;

        buf_consume(&c->in, c->req.total_len);
        http_request_reset(&c->req);
    }
    return 0;
}

/* 1 = everything sent, 0 = socket full (wait for EPOLLOUT), -1 = error. */
static int conn_flush(conn_t *c)
{
    worker_t *w = c->w;

    while (buf_readable(&c->out) > 0) {
        ssize_t n = send(c->fd, buf_rptr(&c->out), buf_readable(&c->out), MSG_NOSIGNAL);
        if (n > 0) {
            buf_consume(&c->out, (size_t)n);
            STAT_ADD(w, bytes_out, (uint64_t)n);
            conn_touch(c);
            continue;
        }
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            return 0;
        return -1;
    }
    if (c->out.cap > OUT_SHRINK)
        buf_free(&c->out);

    while (c->file_fd >= 0) {
        off_t left = c->file_end - c->file_off;
        if (left <= 0) {
            close(c->file_fd);
            c->file_fd = -1;
            break;
        }
        ssize_t n = sendfile(c->fd, c->file_fd, &c->file_off,
                             left > SENDFILE_CHUNK ? SENDFILE_CHUNK : (size_t)left);
        if (n > 0) {
            STAT_ADD(w, bytes_out, (uint64_t)n);
            conn_touch(c);
            continue;
        }
        if (n == 0)
            return -1;  /* file shrank under us; the promised length can't be met */
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return 0;
        return -1;
    }
    return 1;
}

/* Drive a connection as far as it can go without blocking. */
static void conn_drive(conn_t *c)
{
    for (;;) {
        if (conn_read(c) < 0) {
            conn_close(c);
            return;
        }
        int backlog = process_requests(c);

        int fr = conn_flush(c);
        if (fr < 0) {
            conn_close(c);
            return;
        }
        if (fr == 0)
            return;                 /* EPOLLOUT will bring us back */

        if (c->close_after_write) {
            conn_close_graceful(c);
            return;
        }
        if (backlog || c->in_full)
            continue;               /* output drained; handle what's still queued */
        if (c->peer_closed || (c->w->draining && conn_is_idle(c))) {
            conn_close(c);
            return;
        }
        return;                     /* idle: wait for the next request */
    }
}

static void expire_conns(worker_t *w)
{
    uint64_t to = (uint64_t)w->srv->cfg.timeout_ms;
    while (w->lru_head && w->lru_head->last_active + to <= w->now) {
        conn_t *c = w->lru_head;
        /* A half-received request gets a best-effort 408; idle keep-alive
         * connections are just closed. */
        if (buf_readable(&c->in) > 0 && buf_readable(&c->out) == 0 && c->file_fd < 0) {
            send_error_response(c, 408);
            (void)send(c->fd, buf_rptr(&c->out), buf_readable(&c->out), MSG_NOSIGNAL);
        }
        STAT_INC(w, timeouts);
        conn_close(c);
    }
}

static void close_all(worker_t *w)
{
    while (w->lru_head)
        conn_close(w->lru_head);
}

static void begin_drain(worker_t *w)
{
    w->draining = 1;
    w->drain_deadline = w->now + (uint64_t)w->srv->cfg.grace_ms;
    for (conn_t *c = w->lru_head, *next; c; c = next) {
        next = c->next;
        if (conn_is_idle(c))
            conn_close(c);
    }
}

static void handle_notify(worker_t *w)
{
    uint64_t v;
    while (read(w->evfd, &v, sizeof v) < 0 && errno == EINTR)
        ;

    pthread_mutex_lock(&w->qlock);
    fdvec_t batch = w->pending;
    w->pending = w->spare;
    pthread_mutex_unlock(&w->qlock);

    int stopping = atomic_load(&w->srv->stopping);
    for (size_t i = 0; i < batch.n; i++) {
        if (stopping)
            close(batch.fds[i]);
        else
            conn_create(w, batch.fds[i]);
    }
    batch.n = 0;
    w->spare = batch;

    if (stopping && !w->draining)
        begin_drain(w);
}

static void *worker_main(void *arg)
{
    worker_t *w = arg;
    server_t *srv = w->srv;
    struct epoll_event evs[MAX_EVENTS];
    uint64_t to = (uint64_t)srv->cfg.timeout_ms;

    w->now = now_ms();
    update_date(w);

    for (;;) {
        int timeout = -1;
        if (w->lru_head) {
            uint64_t exp = w->lru_head->last_active + to;
            timeout = exp > w->now ? (int)(exp - w->now) : 0;
        }
        if (w->draining) {
            int d = w->drain_deadline > w->now ? (int)(w->drain_deadline - w->now) : 0;
            if (timeout < 0 || d < timeout)
                timeout = d;
        }

        int n = epoll_wait(w->epfd, evs, MAX_EVENTS, timeout);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            LOG_ERROR("worker %d: epoll_wait: %s", w->id, strerror(errno));
            break;
        }

        w->now = now_ms();
        update_date(w);

        for (int i = 0; i < n; i++) {
            if (evs[i].data.ptr == NULL) {
                handle_notify(w);
                continue;
            }
            conn_t *c = evs[i].data.ptr;
            if (evs[i].events & EPOLLERR) {
                conn_close(c);
                continue;
            }
            conn_drive(c);
        }

        expire_conns(w);

        if (atomic_load(&srv->force))
            break;
        if (w->draining && (w->nconns == 0 || w->now >= w->drain_deadline))
            break;
    }

    if (w->nconns)
        LOG_WARN("worker %d: closing %zu connection(s) still open", w->id, w->nconns);
    close_all(w);

    pthread_mutex_lock(&w->qlock);
    for (size_t i = 0; i < w->pending.n; i++)
        close(w->pending.fds[i]);
    w->pending.n = 0;
    pthread_mutex_unlock(&w->qlock);

    atomic_fetch_sub(&srv->running_workers, 1);
    return NULL;
}

/* ------------------------------------------------------------------------ */
/* Acceptor / setup                                                          */
/* ------------------------------------------------------------------------ */

static void raise_nofile_limit(void)
{
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max;
        setrlimit(RLIMIT_NOFILE, &rl);
    }
}

static int create_listener(const server_config_t *cfg)
{
    struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons((uint16_t)cfg->port) };
    if (inet_pton(AF_INET, cfg->bind_addr, &addr.sin_addr) != 1) {
        LOG_ERROR("invalid bind address '%s'", cfg->bind_addr);
        return -1;
    }

    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        LOG_ERROR("socket: %s", strerror(errno));
        return -1;
    }
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);

    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        LOG_ERROR("bind %s:%d: %s", cfg->bind_addr, cfg->port, strerror(errno));
        close(fd);
        return -1;
    }
    if (listen(fd, cfg->backlog) < 0) {
        LOG_ERROR("listen: %s", strerror(errno));
        close(fd);
        return -1;
    }
    return fd;
}

static int fdvec_push(fdvec_t *v, int fd)
{
    if (v->n == v->cap) {
        size_t ncap = v->cap ? v->cap * 2 : 64;
        int *p = realloc(v->fds, ncap * sizeof *p);
        if (!p)
            return -1;
        v->fds = p;
        v->cap = ncap;
    }
    v->fds[v->n++] = fd;
    return 0;
}

static void wake_worker(worker_t *w)
{
    uint64_t one = 1;
    while (write(w->evfd, &one, sizeof one) < 0 && errno == EINTR)
        ;
}

/* Accept everything pending and hand it out round-robin. */
static void accept_batch(server_t *srv, unsigned *rr, int *spare_fd, char *woken)
{
    memset(woken, 0, (size_t)srv->nworkers);

    for (;;) {
        int fd = accept4(srv->listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED || errno == EPROTO)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            if ((errno == EMFILE || errno == ENFILE) && *spare_fd >= 0) {
                /* Out of fds: use the reserved one to accept and immediately
                 * close, so the client gets a clean FIN rather than hanging
                 * in the backlog while the level-triggered listener spins. */
                close(*spare_fd);
                int tmp = accept(srv->listen_fd, NULL, NULL);
                if (tmp >= 0)
                    close(tmp);
                *spare_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
                LOG_WARN("accept: out of file descriptors, shedding a connection");
                continue;
            }
            LOG_WARN("accept: %s", strerror(errno));
            break;
        }

        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);

        int idx = (int)((*rr)++ % (unsigned)srv->nworkers);
        worker_t *w = srv->workers[idx];
        pthread_mutex_lock(&w->qlock);
        int rc = fdvec_push(&w->pending, fd);
        pthread_mutex_unlock(&w->qlock);
        if (rc < 0) {
            close(fd);
            continue;
        }
        woken[idx] = 1;
    }

    /* one eventfd write per worker per batch, not per connection */
    for (int i = 0; i < srv->nworkers; i++)
        if (woken[i])
            wake_worker(srv->workers[i]);
}

static void print_stats(server_t *srv)
{
    uint64_t accepted = 0, requests = 0, timeouts = 0, errors = 0, bytes = 0;
    for (int i = 0; i < srv->nworkers; i++) {
        worker_t *w = srv->workers[i];
        accepted += STAT_GET(w, accepted);
        requests += STAT_GET(w, requests);
        timeouts += STAT_GET(w, timeouts);
        errors   += STAT_GET(w, errors);
        bytes    += STAT_GET(w, bytes_out);
    }
    double up = (double)(now_ms() - srv->start_ms) / 1000.0;
    LOG_INFO("served %llu requests on %llu connections in %.1fs "
             "(%llu timeouts, %llu bad requests, %.1f MB sent)",
             (unsigned long long)requests, (unsigned long long)accepted, up,
             (unsigned long long)timeouts, (unsigned long long)errors, (double)bytes / 1e6);
}

int server_run(const server_config_t *cfg)
{
    server_t srv;
    memset(&srv, 0, sizeof srv);
    srv.cfg = *cfg;
    srv.listen_fd = -1;
    srv.docroot_fd = -1;
    srv.max_in = HTTP_MAX_HEADER_BYTES + cfg->max_body + 4096;
    srv.start_ms = now_ms();

    raise_nofile_limit();
    signal(SIGPIPE, SIG_IGN);

    /* Block SIGINT/SIGTERM in every thread (workers inherit the mask) and
     * receive them synchronously through a signalfd in the acceptor loop. */
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGINT);
    sigaddset(&mask, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &mask, NULL);
    int sfd = signalfd(-1, &mask, SFD_NONBLOCK | SFD_CLOEXEC);
    if (sfd < 0) {
        LOG_ERROR("signalfd: %s", strerror(errno));
        return 1;
    }

    if (cfg->docroot) {
        srv.docroot_fd = open(cfg->docroot, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (srv.docroot_fd < 0) {
            LOG_ERROR("docroot '%s': %s", cfg->docroot, strerror(errno));
            close(sfd);
            return 1;
        }
    }

    srv.listen_fd = create_listener(cfg);
    if (srv.listen_fd < 0) {
        close(sfd);
        if (srv.docroot_fd >= 0) close(srv.docroot_fd);
        return 1;
    }

    srv.nworkers = cfg->threads;
    srv.workers = calloc((size_t)srv.nworkers, sizeof *srv.workers);
    char *woken = calloc((size_t)srv.nworkers, 1);
    if (!srv.workers || !woken) {
        LOG_ERROR("out of memory");
        return 1;
    }

    for (int i = 0; i < srv.nworkers; i++) {
        /* separate allocations keep each worker's hot counters on their own cache lines */
        worker_t *w = aligned_alloc(64, (sizeof(worker_t) + 63) & ~(size_t)63);
        if (!w) {
            LOG_ERROR("out of memory");
            return 1;
        }
        memset(w, 0, sizeof *w);
        w->id = i;
        w->srv = &srv;
        pthread_mutex_init(&w->qlock, NULL);
        w->epfd = epoll_create1(EPOLL_CLOEXEC);
        w->evfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (w->epfd < 0 || w->evfd < 0) {
            LOG_ERROR("epoll/eventfd: %s", strerror(errno));
            return 1;
        }
        struct epoll_event ev = { .events = EPOLLIN, .data.ptr = NULL };
        epoll_ctl(w->epfd, EPOLL_CTL_ADD, w->evfd, &ev);
        srv.workers[i] = w;
    }

    atomic_store(&srv.running_workers, srv.nworkers);
    for (int i = 0; i < srv.nworkers; i++) {
        if (pthread_create(&srv.workers[i]->thread, NULL, worker_main, srv.workers[i]) != 0) {
            LOG_ERROR("pthread_create failed");
            return 1;
        }
    }

    int aep = epoll_create1(EPOLL_CLOEXEC);
    struct epoll_event ev = { .events = EPOLLIN, .data.u32 = 1 };
    epoll_ctl(aep, EPOLL_CTL_ADD, srv.listen_fd, &ev);
    ev.data.u32 = 2;
    epoll_ctl(aep, EPOLL_CTL_ADD, sfd, &ev);

    int spare_fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
    unsigned rr = 0;

    LOG_INFO("listening on http://%s:%d  (%d worker threads, timeout %dms%s%s)",
             cfg->bind_addr, cfg->port, srv.nworkers, cfg->timeout_ms,
             cfg->docroot ? ", docroot " : "", cfg->docroot ? cfg->docroot : "");

    /* ---- accept loop ---- */
    int signo = 0;
    while (!signo) {
        struct epoll_event evs[4];
        int n = epoll_wait(aep, evs, 4, -1);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            LOG_ERROR("epoll_wait: %s", strerror(errno));
            break;
        }
        for (int i = 0; i < n; i++) {
            if (evs[i].data.u32 == 1) {
                accept_batch(&srv, &rr, &spare_fd, woken);
            } else {
                struct signalfd_siginfo si;
                if (read(sfd, &si, sizeof si) == (ssize_t)sizeof si)
                    signo = (int)si.ssi_signo;
            }
        }
    }

    /* ---- graceful shutdown ---- */
    LOG_INFO("received %s, shutting down (grace period %dms; signal again to force)",
             signo == SIGINT ? "SIGINT" : signo == SIGTERM ? "SIGTERM" : "error", cfg->grace_ms);
    epoll_ctl(aep, EPOLL_CTL_DEL, srv.listen_fd, NULL);
    close(srv.listen_fd);              /* new connections are now refused */
    srv.listen_fd = -1;

    atomic_store(&srv.stopping, 1);
    for (int i = 0; i < srv.nworkers; i++)
        wake_worker(srv.workers[i]);

    while (atomic_load(&srv.running_workers) > 0) {
        struct epoll_event e;
        int n = epoll_wait(aep, &e, 1, 50);
        if (n > 0) {
            struct signalfd_siginfo si;
            if (read(sfd, &si, sizeof si) == (ssize_t)sizeof si && !atomic_load(&srv.force)) {
                LOG_WARN("second signal: forcing shutdown");
                atomic_store(&srv.force, 1);
                for (int i = 0; i < srv.nworkers; i++)
                    wake_worker(srv.workers[i]);
            }
        }
    }

    for (int i = 0; i < srv.nworkers; i++)
        pthread_join(srv.workers[i]->thread, NULL);

    print_stats(&srv);

    for (int i = 0; i < srv.nworkers; i++) {
        worker_t *w = srv.workers[i];
        close(w->epfd);
        close(w->evfd);
        pthread_mutex_destroy(&w->qlock);
        free(w->pending.fds);
        free(w->spare.fds);
        free(w);
    }
    free(srv.workers);
    free(woken);
    close(aep);
    close(sfd);
    if (spare_fd >= 0) close(spare_fd);
    if (srv.docroot_fd >= 0) close(srv.docroot_fd);
    LOG_INFO("shutdown complete");
    return 0;
}
