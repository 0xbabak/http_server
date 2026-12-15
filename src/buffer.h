/*
 * buffer.h - growable byte buffer with a read cursor.
 *
 * Bytes in [off, len) are "readable" (not yet consumed). Consuming advances
 * `off`; when everything is consumed the buffer rewinds to zero for free.
 * buf_reserve() compacts before it reallocates, so long-lived keep-alive
 * connections reuse the same allocation for every request.
 */
#ifndef BUFFER_H
#define BUFFER_H

#include <stddef.h>

typedef struct {
    char  *data;
    size_t off;  /* read cursor */
    size_t len;  /* end of valid data */
    size_t cap;  /* allocated size */
} buffer_t;

void buf_init(buffer_t *b);
void buf_free(buffer_t *b);
int  buf_reserve(buffer_t *b, size_t extra);           /* ensure cap - len >= extra */
int  buf_append(buffer_t *b, const void *p, size_t n);
int  buf_appendf(buffer_t *b, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
void buf_consume(buffer_t *b, size_t n);
void buf_compact(buffer_t *b);

static inline size_t buf_readable(const buffer_t *b) { return b->len - b->off; }
static inline char  *buf_rptr(const buffer_t *b)     { return b->data + b->off; }

#endif
