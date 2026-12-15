#ifndef HANDLER_H
#define HANDLER_H

#include "server_internal.h"

/*
 * Route the complete request parsed in c->req (whose bytes start at `base`)
 * and append the response to c->out. For static files only the header goes
 * into c->out; the body is streamed later with sendfile(2) via c->file_fd.
 */
void handle_request(conn_t *c, const char *base, int keep_alive);

/* Append a small error response that closes the connection. */
void send_error_response(conn_t *c, int status);

#endif
