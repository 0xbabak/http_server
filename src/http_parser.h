/*
 * http_parser.h - incremental (resumable) HTTP/1.x request parser.
 *
 * The parser is a byte-level state machine. It is fed the bytes of the
 * current request as they accumulate and resumes exactly where it stopped
 * last time, so a request that arrives one byte per packet costs O(n) in
 * total, never O(n^2). It never copies: every token (method, URI, header
 * names and values, body) is recorded as an offset/length relative to the
 * start of the request, which stays valid when the caller compacts or
 * reallocates its buffer.
 */
#ifndef HTTP_PARSER_H
#define HTTP_PARSER_H

#include <stddef.h>
#include <stdint.h>

#define HTTP_MAX_HEADERS      64
#define HTTP_MAX_HEADER_BYTES 8192   /* request line + headers */

typedef enum {
    HTTP_PARSE_ERROR      = -1,
    HTTP_PARSE_INCOMPLETE = 0,
    HTTP_PARSE_COMPLETE   = 1,
} http_parse_result_t;

typedef enum {
    HTTP_GET, HTTP_HEAD, HTTP_POST, HTTP_PUT,
    HTTP_DELETE, HTTP_OPTIONS, HTTP_PATCH, HTTP_OTHER,
} http_method_t;

typedef struct {
    uint32_t name_off, name_len;
    uint32_t value_off, value_len;
} http_header_t;

typedef struct {
    /* --- parser state (private) --- */
    int      state;
    size_t   pos;            /* next byte to examine */
    uint32_t tok;            /* start of the token being scanned */

    /* --- results; offsets are relative to the start of the request --- */
    http_method_t method;
    uint32_t method_off, method_len;
    uint32_t uri_off, uri_len;
    int      version_minor;  /* 0 or 1 */
    int      num_headers;
    uint64_t content_length;
    uint32_t body_off;
    size_t   total_len;      /* bytes this request occupies once complete */
    int      error_status;   /* HTTP status to answer with on HTTP_PARSE_ERROR */
    unsigned has_content_length : 1;
    unsigned has_host           : 1;
    unsigned transfer_encoding  : 1;
    unsigned conn_close         : 1;
    unsigned conn_keep_alive    : 1;
    unsigned keep_alive         : 1;

    /* kept last so reset only has to clear the fields above */
    http_header_t headers[HTTP_MAX_HEADERS];
} http_request_t;

void http_request_reset(http_request_t *r);

/*
 * Feed the parser. `buf` points at the first byte of the request and `len`
 * is how many bytes are available (it may include bytes of the following
 * pipelined requests, which are left untouched). Call again with the same
 * `buf` start and a larger `len` after more data arrives.
 */
http_parse_result_t http_parse(http_request_t *r, const char *buf, size_t len,
                               uint64_t max_body);

/* Case-insensitive header lookup. Returns NULL if absent. */
const char *http_header_find(const http_request_t *r, const char *buf,
                             const char *name, size_t *vlen);

#endif
