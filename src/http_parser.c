#include "http_parser.h"

#include <stddef.h>
#include <string.h>
#include <strings.h>

enum {
    S_START = 0,        /* skipping leading CRLFs (RFC 9112 2.2) */
    S_METHOD,
    S_URI_START,
    S_URI,
    S_VERSION,
    S_REQ_LINE_LF,
    S_HDR_START,        /* start of a header line, or the empty line */
    S_HDR_NAME,
    S_HDR_VALUE_START,  /* skipping OWS after ':' */
    S_HDR_VALUE,
    S_HDR_LF,
    S_HDRS_END_LF,
    S_BODY,
    S_DONE,
    S_ERROR,
};

void http_request_reset(http_request_t *r)
{
    /* headers[] is only read up to num_headers, so leave it dirty */
    memset(r, 0, offsetof(http_request_t, headers));
    r->state = S_START;
}

static http_parse_result_t fail(http_request_t *r, int status)
{
    r->state = S_ERROR;
    r->error_status = status;
    return HTTP_PARSE_ERROR;
}

/* RFC 9110 token characters */
static inline int is_tchar(unsigned char c)
{
    if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'))
        return 1;
    switch (c) {
    case '!': case '#': case '$': case '%': case '&': case '\'': case '*':
    case '+': case '-': case '.': case '^': case '_': case '`': case '|': case '~':
        return 1;
    }
    return 0;
}

static inline int ieq(const char *s, size_t n, const char *lit)
{
    size_t l = strlen(lit);
    return n == l && strncasecmp(s, lit, n) == 0;
}

static http_method_t parse_method(const char *m, size_t n)
{
    switch (n) {
    case 3:
        if (!memcmp(m, "GET", 3)) return HTTP_GET;
        if (!memcmp(m, "PUT", 3)) return HTTP_PUT;
        break;
    case 4:
        if (!memcmp(m, "HEAD", 4)) return HTTP_HEAD;
        if (!memcmp(m, "POST", 4)) return HTTP_POST;
        break;
    case 5:
        if (!memcmp(m, "PATCH", 5)) return HTTP_PATCH;
        break;
    case 6:
        if (!memcmp(m, "DELETE", 6)) return HTTP_DELETE;
        break;
    case 7:
        if (!memcmp(m, "OPTIONS", 7)) return HTTP_OPTIONS;
        break;
    }
    return HTTP_OTHER;
}

/* Interpret the headers that affect framing / connection management. */
static int process_header(http_request_t *r, const char *buf, const http_header_t *h)
{
    const char *n = buf + h->name_off;
    const char *v = buf + h->value_off;

    if (ieq(n, h->name_len, "content-length")) {
        if (h->value_len == 0)
            return 400;
        uint64_t cl = 0;
        for (uint32_t i = 0; i < h->value_len; i++) {
            if (v[i] < '0' || v[i] > '9')
                return 400;
            if (cl > (UINT64_MAX - 9) / 10)
                return 413;
            cl = cl * 10 + (uint64_t)(v[i] - '0');
        }
        /* duplicate Content-Length headers must agree (request smuggling) */
        if (r->has_content_length && cl != r->content_length)
            return 400;
        r->has_content_length = 1;
        r->content_length = cl;
    } else if (ieq(n, h->name_len, "transfer-encoding")) {
        r->transfer_encoding = 1;
    } else if (ieq(n, h->name_len, "host")) {
        r->has_host = 1;
    } else if (ieq(n, h->name_len, "connection")) {
        /* comma-separated list of tokens */
        uint32_t i = 0;
        while (i < h->value_len) {
            while (i < h->value_len && (v[i] == ' ' || v[i] == '\t' || v[i] == ','))
                i++;
            uint32_t s = i;
            while (i < h->value_len && v[i] != ',' && v[i] != ' ' && v[i] != '\t')
                i++;
            if (ieq(v + s, i - s, "close"))
                r->conn_close = 1;
            else if (ieq(v + s, i - s, "keep-alive"))
                r->conn_keep_alive = 1;
        }
    }
    return 0;
}

static http_parse_result_t finish_headers(http_request_t *r, size_t p, uint64_t max_body)
{
    if (r->transfer_encoding)
        return fail(r, r->has_content_length ? 400 : 501); /* chunked uploads unsupported */
    if (r->version_minor == 1 && !r->has_host)
        return fail(r, 400);

    if (r->version_minor >= 1)
        r->keep_alive = !r->conn_close;
    else
        r->keep_alive = r->conn_keep_alive && !r->conn_close;

    if (r->content_length > max_body)
        return fail(r, 413);

    r->body_off = (uint32_t)p;
    r->pos = p;
    if (r->content_length == 0) {
        r->state = S_DONE;
        r->total_len = p;
        return HTTP_PARSE_COMPLETE;
    }
    r->state = S_BODY;
    return HTTP_PARSE_INCOMPLETE;
}

http_parse_result_t http_parse(http_request_t *r, const char *buf, size_t len, uint64_t max_body)
{
    if (r->state == S_DONE)
        return HTTP_PARSE_COMPLETE;
    if (r->state == S_ERROR)
        return HTTP_PARSE_ERROR;

    size_t p = r->pos;
    http_parse_result_t rc;

    while (p < len) {
        unsigned char c = (unsigned char)buf[p];

        /* Enforce the header size limit as bytes are scanned, so it holds
         * whether the request trickles in or arrives in a single read. */
        if (r->state < S_BODY && p >= HTTP_MAX_HEADER_BYTES)
            return fail(r, r->state <= S_URI ? 414 : 431);

        switch (r->state) {
        case S_START:
            if (c == '\r' || c == '\n') {
                p++;
                break;
            }
            if (!is_tchar(c))
                return fail(r, 400);
            r->method_off = (uint32_t)p;
            r->state = S_METHOD;
            p++;
            break;

        case S_METHOD:
            if (c == ' ') {
                r->method_len = (uint32_t)(p - r->method_off);
                r->method = parse_method(buf + r->method_off, r->method_len);
                r->state = S_URI_START;
                p++;
                break;
            }
            if (!is_tchar(c) || p - r->method_off > 32)
                return fail(r, 400);
            p++;
            break;

        case S_URI_START:
            if (c <= 0x20 || c == 0x7f)
                return fail(r, 400);
            r->uri_off = (uint32_t)p;
            r->state = S_URI;
            p++;
            break;

        case S_URI:
            if (c == ' ') {
                r->uri_len = (uint32_t)(p - r->uri_off);
                r->state = S_VERSION;
                r->tok = (uint32_t)(p + 1);
                p++;
                break;
            }
            if (c < 0x21 || c == 0x7f)
                return fail(r, 400);
            p++;
            break;

        case S_VERSION:
            if (c == '\r' || c == '\n') {
                const char *v = buf + r->tok;
                size_t vlen = p - r->tok;
                if (vlen == 8 && !memcmp(v, "HTTP/1.", 7) && (v[7] == '0' || v[7] == '1'))
                    r->version_minor = v[7] - '0';
                else if (vlen >= 5 && !memcmp(v, "HTTP/", 5))
                    return fail(r, 505);
                else
                    return fail(r, 400);
                r->state = (c == '\r') ? S_REQ_LINE_LF : S_HDR_START;
                p++;
                break;
            }
            if (p - r->tok >= 16)
                return fail(r, 400);
            p++;
            break;

        case S_REQ_LINE_LF:
            if (c != '\n')
                return fail(r, 400);
            r->state = S_HDR_START;
            p++;
            break;

        case S_HDR_START:
            if (c == '\r') {
                r->state = S_HDRS_END_LF;
                p++;
                break;
            }
            if (c == '\n') {
                p++;
                if ((rc = finish_headers(r, p, max_body)) != HTTP_PARSE_INCOMPLETE)
                    return rc;
                break;
            }
            if (!is_tchar(c))
                return fail(r, 400);         /* also rejects obsolete line folding */
            if (r->num_headers == HTTP_MAX_HEADERS)
                return fail(r, 431);
            r->headers[r->num_headers].name_off = (uint32_t)p;
            r->state = S_HDR_NAME;
            p++;
            break;

        case S_HDR_NAME:
            if (c == ':') {
                http_header_t *h = &r->headers[r->num_headers];
                h->name_len = (uint32_t)(p - h->name_off);
                r->state = S_HDR_VALUE_START;
                p++;
                break;
            }
            if (!is_tchar(c))
                return fail(r, 400);
            p++;
            break;

        case S_HDR_VALUE_START:
            if (c == ' ' || c == '\t') {
                p++;
                break;
            }
            r->headers[r->num_headers].value_off = (uint32_t)p;
            r->state = S_HDR_VALUE;
            break; /* re-examine this byte as part of the value */

        case S_HDR_VALUE:
            if (c == '\r' || c == '\n') {
                http_header_t *h = &r->headers[r->num_headers];
                size_t end = p;
                while (end > h->value_off && (buf[end - 1] == ' ' || buf[end - 1] == '\t'))
                    end--;
                h->value_len = (uint32_t)(end - h->value_off);
                r->num_headers++;
                int st = process_header(r, buf, h);
                if (st)
                    return fail(r, st);
                r->state = (c == '\r') ? S_HDR_LF : S_HDR_START;
                p++;
                break;
            }
            if ((c < 0x20 && c != '\t') || c == 0x7f)
                return fail(r, 400);
            p++;
            break;

        case S_HDR_LF:
            if (c != '\n')
                return fail(r, 400);
            r->state = S_HDR_START;
            p++;
            break;

        case S_HDRS_END_LF:
            if (c != '\n')
                return fail(r, 400);
            p++;
            if ((rc = finish_headers(r, p, max_body)) != HTTP_PARSE_INCOMPLETE)
                return rc;
            break;

        case S_BODY: {
            size_t need = (size_t)r->body_off + (size_t)r->content_length;
            if (len >= need) {
                r->pos = r->total_len = need;
                r->state = S_DONE;
                return HTTP_PARSE_COMPLETE;
            }
            p = len;
            break;
        }

        default:
            return fail(r, 500);
        }
    }

    r->pos = p;
    return HTTP_PARSE_INCOMPLETE;
}

const char *http_header_find(const http_request_t *r, const char *buf,
                             const char *name, size_t *vlen)
{
    size_t nl = strlen(name);
    for (int i = 0; i < r->num_headers; i++) {
        const http_header_t *h = &r->headers[i];
        if (h->name_len == nl && strncasecmp(buf + h->name_off, name, nl) == 0) {
            *vlen = h->value_len;
            return buf + h->value_off;
        }
    }
    return NULL;
}
