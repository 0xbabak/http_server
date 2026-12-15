/*
 * loadgen.c - multithreaded epoll HTTP/1.1 load generator.
 *
 * Opens C keep-alive connections spread across T threads. Each connection
 * sends a request (or a batch of P pipelined requests), waits for every
 * response, records the latency and immediately sends the next one
 * (closed loop, like wrk). Reports throughput and latency percentiles.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <arpa/inet.h>
#include <errno.h>
#include <getopt.h>
#include <math.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

/* ---- log-linear latency histogram (microseconds, ~0.1% precision) ---- */
#define H_SUB     1024
#define H_LINEAR  (2 * H_SUB)
#define H_BUCKETS (H_LINEAR + 30 * H_SUB)

static inline int hist_index(uint64_t us)
{
    if (us < H_LINEAR)
        return (int)us;
    int msb = 63 - __builtin_clzll(us);
    int shift = msb - 10;
    int idx = H_LINEAR + (shift - 1) * H_SUB + (int)((us >> shift) - H_SUB);
    return idx < H_BUCKETS ? idx : H_BUCKETS - 1;
}

static inline uint64_t hist_value(int idx)
{
    if (idx < H_LINEAR)
        return (uint64_t)idx;
    int shift = (idx - H_LINEAR) / H_SUB + 1;
    uint64_t sub = (uint64_t)((idx - H_LINEAR) % H_SUB + H_SUB);
    return sub << shift;
}

/* ---- configuration ---- */
static struct sockaddr_in g_addr;
static char  *g_batch;          /* P copies of the request */
static size_t g_batch_len;
static int    g_pipeline = 1;
static atomic_int g_stop;

enum { C_CLOSED, C_CONNECTING, C_READY };

typedef struct {
    int      fd;
    int      state;
    size_t   woff;
    int      inflight;
    int      server_close;
    uint64_t sent_at;
    char    *rbuf;
    size_t   rlen, rcap;
} lconn_t;

typedef struct {
    pthread_t th;
    int       epfd;
    int       nconns;
    lconn_t  *conns;
    _Atomic uint64_t completed;  /* read by the progress printer */
    uint64_t  bytes_in;
    uint64_t  err_connect, err_read, err_write, err_status, reconnects;
    uint64_t  sum_us, max_us;
    uint32_t *hist;
} lthread_t;

static uint64_t now_us(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000 + (uint64_t)ts.tv_nsec / 1000;
}

static void conn_open(lthread_t *t, lconn_t *c);

static void conn_reset(lthread_t *t, lconn_t *c)
{
    if (c->fd >= 0)
        close(c->fd);
    c->fd = -1;
    c->state = C_CLOSED;
    c->rlen = 0;
    c->inflight = 0;
    c->server_close = 0;
    if (!atomic_load_explicit(&g_stop, memory_order_relaxed)) {
        t->reconnects++;
        conn_open(t, c);
    }
}

static void conn_open(lthread_t *t, lconn_t *c)
{
    c->fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (c->fd < 0) {
        t->err_connect++;
        return;
    }
    int one = 1;
    setsockopt(c->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    if (connect(c->fd, (struct sockaddr *)&g_addr, sizeof g_addr) < 0 && errno != EINPROGRESS) {
        t->err_connect++;
        close(c->fd);
        c->fd = -1;
        return;
    }
    c->state = C_CONNECTING;
    c->woff = 0;
    c->inflight = 0;
    c->rlen = 0;
    struct epoll_event ev = { .events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET, .data.ptr = c };
    epoll_ctl(t->epfd, EPOLL_CTL_ADD, c->fd, &ev);
}

static int conn_write(lthread_t *t, lconn_t *c)
{
    while (c->woff < g_batch_len) {
        ssize_t n = send(c->fd, g_batch + c->woff, g_batch_len - c->woff, MSG_NOSIGNAL);
        if (n > 0) {
            c->woff += (size_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            return 0;
        t->err_write++;
        conn_reset(t, c);
        return -1;
    }
    return 0;
}

static void start_batch(lthread_t *t, lconn_t *c)
{
    c->woff = 0;
    c->inflight = g_pipeline;
    c->sent_at = now_us();
    conn_write(t, c);
}

static int header_value(const char *hdr, size_t hlen, const char *name, const char **val, size_t *vlen)
{
    size_t nl = strlen(name);
    const char *p = hdr, *end = hdr + hlen;
    while (p < end) {
        const char *eol = memchr(p, '\n', (size_t)(end - p));
        if (!eol)
            eol = end;
        if ((size_t)(eol - p) > nl && p[nl] == ':' && strncasecmp(p, name, nl) == 0) {
            const char *v = p + nl + 1;
            while (v < eol && (*v == ' ' || *v == '\t'))
                v++;
            const char *ve = eol;
            while (ve > v && (ve[-1] == '\r' || ve[-1] == ' '))
                ve--;
            *val = v;
            *vlen = (size_t)(ve - v);
            return 1;
        }
        p = eol + 1;
    }
    return 0;
}

/* Consume complete responses from rbuf. Returns -1 if the conn was reset. */
static int parse_responses(lthread_t *t, lconn_t *c)
{
    while (c->inflight > 0) {
        char *end = memmem(c->rbuf, c->rlen, "\r\n\r\n", 4);
        if (!end)
            return 0;
        size_t hl = (size_t)(end - c->rbuf) + 4;
        if (hl < 12 || memcmp(c->rbuf, "HTTP/1.", 7) != 0) {
            t->err_read++;
            conn_reset(t, c);
            return -1;
        }
        int status = atoi(c->rbuf + 9);

        size_t cl = 0;
        const char *v;
        size_t vl;
        if (header_value(c->rbuf, hl, "content-length", &v, &vl))
            cl = strtoull(v, NULL, 10);
        if (header_value(c->rbuf, hl, "connection", &v, &vl) && vl == 5 && !strncasecmp(v, "close", 5))
            c->server_close = 1;

        if (c->rlen < hl + cl)
            return 0;
        size_t total = hl + cl;
        memmove(c->rbuf, c->rbuf + total, c->rlen - total);
        c->rlen -= total;
        c->inflight--;

        if (!atomic_load_explicit(&g_stop, memory_order_relaxed)) {
            uint64_t lat = now_us() - c->sent_at;
            t->hist[hist_index(lat)]++;
            t->sum_us += lat;
            if (lat > t->max_us)
                t->max_us = lat;
            t->bytes_in += total;
            atomic_store_explicit(&t->completed,
                atomic_load_explicit(&t->completed, memory_order_relaxed) + 1, memory_order_relaxed);
            if (status < 200 || status >= 400)
                t->err_status++;
        }
    }
    return 0;
}

static void conn_read(lthread_t *t, lconn_t *c)
{
    for (;;) {
        if (c->rcap - c->rlen < 4096) {
            size_t ncap = c->rcap ? c->rcap * 2 : 16384;
            char *p = realloc(c->rbuf, ncap);
            if (!p) {
                t->err_read++;
                conn_reset(t, c);
                return;
            }
            c->rbuf = p;
            c->rcap = ncap;
        }
        ssize_t n = recv(c->fd, c->rbuf + c->rlen, c->rcap - c->rlen, 0);
        if (n > 0) {
            c->rlen += (size_t)n;
            if (parse_responses(t, c) < 0)
                return;
            continue;
        }
        if (n == 0) {
            if (c->inflight > 0 && !c->server_close)
                t->err_read++;
            conn_reset(t, c);
            return;
        }
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            break;
        t->err_read++;
        conn_reset(t, c);
        return;
    }

    if (c->inflight == 0) {
        if (c->server_close)
            conn_reset(t, c);
        else if (!atomic_load_explicit(&g_stop, memory_order_relaxed))
            start_batch(t, c);
    }
}

static void *thread_main(void *arg)
{
    lthread_t *t = arg;
    struct epoll_event evs[512];

    for (int i = 0; i < t->nconns; i++) {
        t->conns[i].fd = -1;
        conn_open(t, &t->conns[i]);
    }

    while (!atomic_load_explicit(&g_stop, memory_order_relaxed)) {
        int n = epoll_wait(t->epfd, evs, 512, 100);
        for (int i = 0; i < n; i++) {
            lconn_t *c = evs[i].data.ptr;
            uint32_t e = evs[i].events;
            if (c->fd < 0)
                continue;
            if (c->state == C_CONNECTING) {
                if (e & (EPOLLERR | EPOLLHUP)) {
                    t->err_connect++;
                    conn_reset(t, c);
                    continue;
                }
                if (e & EPOLLOUT) {
                    c->state = C_READY;
                    start_batch(t, c);
                    if (c->fd < 0 || c->state != C_READY)
                        continue;
                }
            }
            if (c->state != C_READY)
                continue;
            if (e & EPOLLERR) {
                t->err_read++;
                conn_reset(t, c);
                continue;
            }
            if (e & (EPOLLIN | EPOLLRDHUP | EPOLLHUP))
                conn_read(t, c);
            if (c->fd >= 0 && c->state == C_READY && (e & EPOLLOUT) && c->woff < g_batch_len)
                conn_write(t, c);
        }
        /* retry connections that failed to open */
        for (int i = 0; i < t->nconns; i++)
            if (t->conns[i].fd < 0 && !atomic_load_explicit(&g_stop, memory_order_relaxed))
                conn_open(t, &t->conns[i]);
    }

    for (int i = 0; i < t->nconns; i++) {
        if (t->conns[i].fd >= 0)
            close(t->conns[i].fd);
        free(t->conns[i].rbuf);
    }
    close(t->epfd);
    return NULL;
}

static void usage(const char *p)
{
    fprintf(stderr,
        "Usage: %s [options] [http://host:port/path]\n"
        "  -c N   concurrent connections (default 1000)\n"
        "  -t N   threads (default 4)\n"
        "  -d S   duration in seconds (default 10)\n"
        "  -P N   pipelined requests per connection (default 1)\n"
        "  -q     no per-second progress\n", p);
}

static void fmt_us(char *out, size_t n, double us)
{
    if (us < 1000)
        snprintf(out, n, "%.0fus", us);
    else if (us < 1e6)
        snprintf(out, n, "%.2fms", us / 1000);
    else
        snprintf(out, n, "%.2fs", us / 1e6);
}

int main(int argc, char **argv)
{
    int nconns = 1000, nthreads = 4, duration = 10, quiet = 0;
    const char *url = "http://127.0.0.1:8080/";
    int opt;
    while ((opt = getopt(argc, argv, "c:t:d:P:qh")) != -1) {
        switch (opt) {
        case 'c': nconns = atoi(optarg); break;
        case 't': nthreads = atoi(optarg); break;
        case 'd': duration = atoi(optarg); break;
        case 'P': g_pipeline = atoi(optarg); break;
        case 'q': quiet = 1; break;
        default: usage(argv[0]); return 2;
        }
    }
    if (optind < argc)
        url = argv[optind];
    if (nconns < 1 || nthreads < 1 || duration < 1 || g_pipeline < 1) {
        usage(argv[0]);
        return 2;
    }
    if (nthreads > nconns)
        nthreads = nconns;

    /* parse http://host[:port][/path] */
    char host[300] = "127.0.0.1", path[1024] = "/";
    int port = 80;
    const char *u = url;
    if (!strncmp(u, "http://", 7))
        u += 7;
    const char *slash = strchr(u, '/');
    size_t hostport_len = slash ? (size_t)(slash - u) : strlen(u);
    if (slash)
        snprintf(path, sizeof path, "%s", slash);
    char hostport[300];
    snprintf(hostport, sizeof hostport, "%.*s", (int)hostport_len, u);
    char *colon = strrchr(hostport, ':');
    if (colon) {
        port = atoi(colon + 1);
        *colon = '\0';
    }
    snprintf(host, sizeof host, "%s", hostport);

    struct addrinfo hints = { .ai_family = AF_INET, .ai_socktype = SOCK_STREAM }, *res;
    if (getaddrinfo(host, NULL, &hints, &res) != 0) {
        fprintf(stderr, "cannot resolve %s\n", host);
        return 1;
    }
    g_addr = *(struct sockaddr_in *)res->ai_addr;
    g_addr.sin_port = htons((uint16_t)port);
    freeaddrinfo(res);

    char req[1500];
    int rl = snprintf(req, sizeof req,
                      "GET %s HTTP/1.1\r\nHost: %s:%d\r\nUser-Agent: loadgen\r\n\r\n", path, host, port);
    g_batch_len = (size_t)rl * (size_t)g_pipeline;
    g_batch = malloc(g_batch_len);
    for (int i = 0; i < g_pipeline; i++)
        memcpy(g_batch + (size_t)i * (size_t)rl, req, (size_t)rl);

    struct rlimit rlim;
    if (getrlimit(RLIMIT_NOFILE, &rlim) == 0) {
        rlim.rlim_cur = rlim.rlim_max;
        setrlimit(RLIMIT_NOFILE, &rlim);
    }

    printf("Running %ds test @ http://%s:%d%s\n", duration, host, port, path);
    printf("  %d threads, %d connections, pipeline depth %d\n", nthreads, nconns, g_pipeline);
    fflush(stdout);

    lthread_t *ts = calloc((size_t)nthreads, sizeof *ts);
    for (int i = 0; i < nthreads; i++) {
        lthread_t *t = &ts[i];
        t->nconns = nconns / nthreads + (i < nconns % nthreads);
        t->conns = calloc((size_t)t->nconns, sizeof *t->conns);
        t->hist = calloc(H_BUCKETS, sizeof *t->hist);
        t->epfd = epoll_create1(EPOLL_CLOEXEC);
        pthread_create(&t->th, NULL, thread_main, t);
    }

    uint64_t t0 = now_us(), prev = 0;
    for (int s = 1; s <= duration; s++) {
        uint64_t target = t0 + (uint64_t)s * 1000000;
        uint64_t now = now_us();
        if (target > now)
            usleep((useconds_t)(target - now));
        if (!quiet) {
            uint64_t total = 0;
            for (int i = 0; i < nthreads; i++)
                total += atomic_load_explicit(&ts[i].completed, memory_order_relaxed);
            printf("  [%2ds] %8llu req/s\n", s, (unsigned long long)(total - prev));
            fflush(stdout);
            prev = total;
        }
    }
    atomic_store(&g_stop, 1);
    double elapsed = (double)(now_us() - t0) / 1e6;
    for (int i = 0; i < nthreads; i++)
        pthread_join(ts[i].th, NULL);

    /* aggregate */
    uint32_t *hist = calloc(H_BUCKETS, sizeof *hist);
    uint64_t total = 0, bytes = 0, sum = 0, maxl = 0;
    uint64_t ec = 0, er = 0, ew = 0, es = 0, rc = 0;
    for (int i = 0; i < nthreads; i++) {
        lthread_t *t = &ts[i];
        total += t->completed;
        bytes += t->bytes_in;
        sum += t->sum_us;
        if (t->max_us > maxl) maxl = t->max_us;
        ec += t->err_connect; er += t->err_read; ew += t->err_write;
        es += t->err_status; rc += t->reconnects;
        for (int b = 0; b < H_BUCKETS; b++)
            hist[b] += t->hist[b];
    }

    const double pct[] = { 50, 75, 90, 99, 99.9 };
    double pv[5] = { 0 };
    uint64_t cum = 0;
    int pi = 0;
    for (int b = 0; b < H_BUCKETS && pi < 5; b++) {
        cum += hist[b];
        while (pi < 5 && total && (double)cum >= pct[pi] / 100.0 * (double)total)
            pv[pi++] = (double)hist_value(b);
    }

    char s_avg[32], s_max[32], s[5][32];
    fmt_us(s_avg, sizeof s_avg, total ? (double)sum / (double)total : 0);
    fmt_us(s_max, sizeof s_max, (double)maxl);
    for (int i = 0; i < 5; i++)
        fmt_us(s[i], sizeof s[i], pv[i]);

    printf("\n  Requests:    %llu in %.2fs\n", (unsigned long long)total, elapsed);
    printf("  Throughput:  %.0f req/s   (%.2f MB/s)\n", (double)total / elapsed, (double)bytes / elapsed / 1e6);
    printf("  Latency:     avg %s   p50 %s   p75 %s   p90 %s   p99 %s   p99.9 %s   max %s\n",
           s_avg, s[0], s[1], s[2], s[3], s[4], s_max);
    printf("  Errors:      connect %llu, read %llu, write %llu, non-2xx/3xx %llu  (reconnects %llu)\n",
           (unsigned long long)ec, (unsigned long long)er, (unsigned long long)ew,
           (unsigned long long)es, (unsigned long long)rc);
    return (ec + er + ew + es) ? 1 : 0;
}
