#ifndef SERVER_H
#define SERVER_H

#include <stddef.h>

typedef struct {
    const char *bind_addr;   /* IPv4 address to listen on */
    int         port;
    int         threads;     /* worker threads, each with its own epoll loop */
    int         backlog;     /* listen(2) backlog */
    int         timeout_ms;  /* idle / slow-client timeout per connection */
    int         grace_ms;    /* how long graceful shutdown waits for in-flight requests */
    const char *docroot;     /* directory served under /static/, or NULL */
    size_t      max_body;    /* largest accepted request body */
} server_config_t;

/* Runs until SIGINT/SIGTERM, then drains and returns 0 (non-zero on setup failure). */
int server_run(const server_config_t *cfg);

#endif
