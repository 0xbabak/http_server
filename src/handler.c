#include "handler.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <unistd.h>

static const char *status_text(int s)
{
    switch (s) {
    case 200: return "OK";
    case 400: return "Bad Request";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 408: return "Request Timeout";
    case 413: return "Content Too Large";
    case 414: return "URI Too Long";
    case 431: return "Request Header Fields Too Large";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 503: return "Service Unavailable";
    case 505: return "HTTP Version Not Supported";
    default:  return "Unknown";
    }
}

static void write_head(conn_t *c, int status, const char *ctype, uint64_t clen,
                       int keep, const char *extra)
{
    int rc = buf_appendf(&c->out,
        "HTTP/1.1 %d %s\r\n"
        "Server: cserve/1.0\r\n"
        "Date: %s\r\n"
        "Content-Type: %s\r\n"
        "Content-Length: %llu\r\n"
        "Connection: %s\r\n"
        "%s"
        "\r\n",
        status, status_text(status), c->w->date, ctype,
        (unsigned long long)clen, keep ? "keep-alive" : "close", extra ? extra : "");
    if (rc < 0)
        c->close_after_write = 1;
}

static void respond(conn_t *c, int status, const char *ctype, const void *body,
                    size_t blen, int keep, int head_only, const char *extra)
{
    write_head(c, status, ctype, blen, keep, extra);
    if (!head_only && buf_append(&c->out, body, blen) < 0)
        c->close_after_write = 1;
}

static void respond_status(conn_t *c, int status, int keep, int head_only, const char *extra)
{
    char body[64];
    int n = snprintf(body, sizeof body, "%d %s\n", status, status_text(status));
    respond(c, status, "text/plain", body, (size_t)n, keep, head_only, extra);
}

void send_error_response(conn_t *c, int status)
{
    respond_status(c, status, 0, 0, NULL);
}

static int path_is(const char *p, size_t n, const char *lit)
{
    size_t l = strlen(lit);
    return n == l && memcmp(p, lit, n) == 0;
}

static const char *mime_type(const char *path)
{
    static const struct { const char *ext, *type; } types[] = {
        { "html", "text/html; charset=utf-8" },
        { "htm",  "text/html; charset=utf-8" },
        { "css",  "text/css; charset=utf-8" },
        { "js",   "text/javascript; charset=utf-8" },
        { "json", "application/json" },
        { "txt",  "text/plain; charset=utf-8" },
        { "xml",  "application/xml" },
        { "svg",  "image/svg+xml" },
        { "png",  "image/png" },
        { "jpg",  "image/jpeg" },
        { "jpeg", "image/jpeg" },
        { "gif",  "image/gif" },
        { "ico",  "image/x-icon" },
        { "webp", "image/webp" },
        { "wasm", "application/wasm" },
        { "pdf",  "application/pdf" },
    };
    const char *dot = strrchr(path, '.');
    const char *slash = strrchr(path, '/');
    if (dot && (!slash || dot > slash)) {
        for (size_t i = 0; i < sizeof types / sizeof types[0]; i++)
            if (strcasecmp(dot + 1, types[i].ext) == 0)
                return types[i].type;
    }
    return "application/octet-stream";
}

static int hexval(unsigned char c)
{
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

/*
 * Serve docroot/<path>. `p` starts with '/'. The path is percent-decoded and
 * any ".." segment is rejected, so requests cannot escape the docroot.
 */
static void serve_static(conn_t *c, const char *p, size_t n, int keep, int head_only)
{
    int dfd = c->w->srv->docroot_fd;
    if (dfd < 0) {
        respond_status(c, 404, keep, head_only, NULL);
        return;
    }

    char path[1024];
    size_t len = 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char ch = (unsigned char)p[i];
        if (ch == '%') {
            int hi = i + 2 < n ? hexval((unsigned char)p[i + 1]) : -1;
            int lo = i + 2 < n ? hexval((unsigned char)p[i + 2]) : -1;
            if (hi < 0 || lo < 0) {
                respond_status(c, 400, keep, head_only, NULL);
                return;
            }
            ch = (unsigned char)(hi * 16 + lo);
            i += 2;
        }
        if (ch == '\0') {
            respond_status(c, 400, keep, head_only, NULL);
            return;
        }
        if (len >= sizeof path - 16) {
            respond_status(c, 414, keep, head_only, NULL);
            return;
        }
        path[len++] = (char)ch;
    }
    path[len] = '\0';

    /* reject any ".." path segment */
    for (const char *s = path; *s;) {
        while (*s == '/')
            s++;
        const char *e = s;
        while (*e && *e != '/')
            e++;
        if (e - s == 2 && s[0] == '.' && s[1] == '.') {
            respond_status(c, 403, keep, head_only, NULL);
            return;
        }
        s = e;
    }

    if (len == 0 || path[len - 1] == '/')
        strcpy(path + len, "index.html");

    const char *rel = path;
    while (*rel == '/')
        rel++;

    int fd = openat(dfd, rel, O_RDONLY | O_CLOEXEC | O_NOCTTY);
    if (fd < 0) {
        int st = (errno == EACCES) ? 403
               : (errno == ENOENT || errno == ENOTDIR || errno == ELOOP || errno == ENAMETOOLONG) ? 404
               : 500;
        respond_status(c, st, keep, head_only, NULL);
        return;
    }

    struct stat sb;
    if (fstat(fd, &sb) < 0 || !S_ISREG(sb.st_mode)) {
        close(fd);
        respond_status(c, 404, keep, head_only, NULL);
        return;
    }

    write_head(c, 200, mime_type(rel), (uint64_t)sb.st_size, keep, NULL);
    if (head_only || sb.st_size == 0) {
        close(fd);
        return;
    }
    c->file_fd = fd;
    c->file_off = 0;
    c->file_end = sb.st_size;
}

static void serve_stats(conn_t *c, int keep, int head_only)
{
    server_t *srv = c->w->srv;
    uint64_t accepted = 0, requests = 0, timeouts = 0, errors = 0, bytes = 0;
    int64_t active = 0;
    for (int i = 0; i < srv->nworkers; i++) {
        worker_t *w = srv->workers[i];
        accepted += STAT_GET(w, accepted);
        requests += STAT_GET(w, requests);
        timeouts += STAT_GET(w, timeouts);
        errors   += STAT_GET(w, errors);
        bytes    += STAT_GET(w, bytes_out);
        active   += STAT_GET(w, active);
    }
    char body[512];
    int n = snprintf(body, sizeof body,
        "{\"uptime_s\":%.1f,\"workers\":%d,\"connections_active\":%lld,"
        "\"connections_total\":%llu,\"requests_total\":%llu,\"timeouts\":%llu,"
        "\"parse_errors\":%llu,\"bytes_out\":%llu}\n",
        (double)(now_ms() - srv->start_ms) / 1000.0, srv->nworkers, (long long)active,
        (unsigned long long)accepted, (unsigned long long)requests,
        (unsigned long long)timeouts, (unsigned long long)errors, (unsigned long long)bytes);
    respond(c, 200, "application/json", body, (size_t)n, keep, head_only, NULL);
}

void handle_request(conn_t *c, const char *base, int keep)
{
    const http_request_t *r = &c->req;
    const char *uri = base + r->uri_off;
    const char *q = memchr(uri, '?', r->uri_len);
    size_t plen = q ? (size_t)(q - uri) : r->uri_len;

    int head = r->method == HTTP_HEAD;
    int get  = r->method == HTTP_GET || head;

    if (r->method == HTTP_OTHER) {
        respond_status(c, 501, keep, 0, NULL);
        return;
    }
    if (plen == 0 || uri[0] != '/') {
        respond_status(c, 400, keep, head, NULL);
        return;
    }

    if (path_is(uri, plen, "/")) {
        if (!get) { respond_status(c, 405, keep, 0, "Allow: GET, HEAD\r\n"); return; }
        static const char hello[] = "Hello, World!\n";
        respond(c, 200, "text/plain", hello, sizeof hello - 1, keep, head, NULL);
    } else if (path_is(uri, plen, "/health")) {
        if (!get) { respond_status(c, 405, keep, 0, "Allow: GET, HEAD\r\n"); return; }
        static const char ok[] = "{\"status\":\"ok\"}\n";
        respond(c, 200, "application/json", ok, sizeof ok - 1, keep, head, NULL);
    } else if (path_is(uri, plen, "/stats")) {
        if (!get) { respond_status(c, 405, keep, 0, "Allow: GET, HEAD\r\n"); return; }
        serve_stats(c, keep, head);
    } else if (path_is(uri, plen, "/echo")) {
        if (r->method != HTTP_POST && r->method != HTTP_PUT) {
            respond_status(c, 405, keep, head, "Allow: POST, PUT\r\n");
            return;
        }
        char ctype[128] = "application/octet-stream";
        size_t vlen;
        const char *v = http_header_find(r, base, "content-type", &vlen);
        if (v && vlen > 0 && vlen < sizeof ctype) {
            memcpy(ctype, v, vlen);
            ctype[vlen] = '\0';
        }
        respond(c, 200, ctype, base + r->body_off, (size_t)r->content_length, keep, 0, NULL);
    } else if (plen >= 8 && memcmp(uri, "/static/", 8) == 0) {
        if (!get) { respond_status(c, 405, keep, 0, "Allow: GET, HEAD\r\n"); return; }
        serve_static(c, uri + 7, plen - 7, keep, head);
    } else {
        respond_status(c, 404, keep, head, NULL);
    }
}
