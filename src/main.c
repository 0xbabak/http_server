#include <getopt.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#include "server.h"

static void usage(const char *prog)
{
    fprintf(stderr,
        "Usage: %s [options]\n"
        "  -p, --port N         port to listen on (default 8080)\n"
        "  -b, --bind ADDR      IPv4 address to bind (default 0.0.0.0)\n"
        "  -t, --threads N      worker threads (default: number of CPUs)\n"
        "  -d, --docroot DIR    serve files from DIR under /static/\n"
        "  -T, --timeout SEC    idle/slow-client timeout (default 10)\n"
        "  -g, --grace SEC      graceful-shutdown drain period (default 5)\n"
        "  -m, --max-body BYTES largest request body accepted (default 1048576)\n"
        "  -B, --backlog N      listen backlog (default 4096)\n"
        "  -h, --help           show this help\n"
        "\n"
        "Routes: GET /  GET /health  GET /stats  POST /echo  GET /static/<path>\n",
        prog);
}

static double parse_num(const char *s, const char *what, double lo, double hi)
{
    char *end;
    double v = strtod(s, &end);
    if (*s == '\0' || *end != '\0' || v < lo || v > hi) {
        fprintf(stderr, "invalid %s: '%s'\n", what, s);
        exit(2);
    }
    return v;
}

int main(int argc, char **argv)
{
    long ncpu = sysconf(_SC_NPROCESSORS_ONLN);
    server_config_t cfg = {
        .bind_addr  = "0.0.0.0",
        .port       = 8080,
        .threads    = ncpu > 0 ? (int)ncpu : 4,
        .backlog    = 4096,
        .timeout_ms = 10000,
        .grace_ms   = 5000,
        .docroot    = NULL,
        .max_body   = 1 << 20,
    };

    static const struct option opts[] = {
        { "port",     required_argument, 0, 'p' },
        { "bind",     required_argument, 0, 'b' },
        { "threads",  required_argument, 0, 't' },
        { "docroot",  required_argument, 0, 'd' },
        { "timeout",  required_argument, 0, 'T' },
        { "grace",    required_argument, 0, 'g' },
        { "max-body", required_argument, 0, 'm' },
        { "backlog",  required_argument, 0, 'B' },
        { "help",     no_argument,       0, 'h' },
        { 0, 0, 0, 0 },
    };

    int opt;
    while ((opt = getopt_long(argc, argv, "p:b:t:d:T:g:m:B:h", opts, NULL)) != -1) {
        switch (opt) {
        case 'p': cfg.port = (int)parse_num(optarg, "port", 1, 65535); break;
        case 'b': cfg.bind_addr = optarg; break;
        case 't': cfg.threads = (int)parse_num(optarg, "thread count", 1, 1024); break;
        case 'd': cfg.docroot = optarg; break;
        case 'T': cfg.timeout_ms = (int)(parse_num(optarg, "timeout", 0.001, 86400) * 1000); break;
        case 'g': cfg.grace_ms = (int)(parse_num(optarg, "grace period", 0, 3600) * 1000); break;
        case 'm': cfg.max_body = (size_t)parse_num(optarg, "max body", 0, 1 << 30); break;
        case 'B': cfg.backlog = (int)parse_num(optarg, "backlog", 1, 1 << 20); break;
        case 'h': usage(argv[0]); return 0;
        default:  usage(argv[0]); return 2;
        }
    }
    if (optind < argc) {
        usage(argv[0]);
        return 2;
    }
    if (cfg.timeout_ms < 1)
        cfg.timeout_ms = 1;

    return server_run(&cfg);
}
