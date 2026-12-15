#include "buffer.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void buf_init(buffer_t *b)
{
    b->data = NULL;
    b->off = b->len = b->cap = 0;
}

void buf_free(buffer_t *b)
{
    free(b->data);
    buf_init(b);
}

void buf_compact(buffer_t *b)
{
    if (b->off == 0)
        return;
    size_t n = b->len - b->off;
    if (n)
        memmove(b->data, b->data + b->off, n);
    b->off = 0;
    b->len = n;
}

int buf_reserve(buffer_t *b, size_t extra)
{
    if (b->cap - b->len >= extra)
        return 0;
    buf_compact(b);
    if (b->cap - b->len >= extra)
        return 0;

    size_t need = b->len + extra;
    size_t ncap = b->cap ? b->cap : 1024;
    while (ncap < need)
        ncap *= 2;

    char *p = realloc(b->data, ncap);
    if (!p)
        return -1;
    b->data = p;
    b->cap = ncap;
    return 0;
}

int buf_append(buffer_t *b, const void *p, size_t n)
{
    if (n == 0)
        return 0;
    if (buf_reserve(b, n) < 0)
        return -1;
    memcpy(b->data + b->len, p, n);
    b->len += n;
    return 0;
}

int buf_appendf(buffer_t *b, const char *fmt, ...)
{
    if (buf_reserve(b, 256) < 0)
        return -1;

    va_list ap, ap2;
    va_start(ap, fmt);
    va_copy(ap2, ap);
    size_t space = b->cap - b->len;
    int n = vsnprintf(b->data + b->len, space, fmt, ap);
    va_end(ap);

    if (n < 0) {
        va_end(ap2);
        return -1;
    }
    if ((size_t)n >= space) {
        if (buf_reserve(b, (size_t)n + 1) < 0) {
            va_end(ap2);
            return -1;
        }
        vsnprintf(b->data + b->len, b->cap - b->len, fmt, ap2);
    }
    va_end(ap2);
    b->len += (size_t)n;
    return 0;
}

void buf_consume(buffer_t *b, size_t n)
{
    b->off += n;
    if (b->off >= b->len)
        b->off = b->len = 0;
}
