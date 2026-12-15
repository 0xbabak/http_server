CC      ?= cc
CFLAGS  ?= -O2 -g
CFLAGS  += -std=c11 -D_GNU_SOURCE -Wall -Wextra -Wshadow -Wpointer-arith -Wstrict-prototypes -pthread
LDFLAGS += -pthread

SRCS    := src/main.c src/server.c src/handler.c src/http_parser.c src/buffer.c
OBJS    := $(SRCS:src/%.c=build/%.o)

.PHONY: all clean test bench asan tsan

all: bin/cserve bin/loadgen

bin/cserve: $(OBJS) | bin
	$(CC) $(LDFLAGS) -o $@ $^

bin/loadgen: bench/loadgen.c | bin
	$(CC) $(CFLAGS) -O2 -o $@ $< $(LDFLAGS) -lm

build/%.o: src/%.c src/*.h | build
	$(CC) $(CFLAGS) -c -o $@ $<

bin build:
	mkdir -p $@

# Functional test suite (python3, stdlib only)
test: bin/cserve
	python3 tests/test_server.py

# 50k+ req/s target: 1,000 concurrent keep-alive clients
bench: all
	./bench/run_bench.sh

# Sanitizer builds: rebuild everything with the given flags
asan:
	$(MAKE) clean
	$(MAKE) bin/cserve CFLAGS="-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer" \
	                   LDFLAGS="-fsanitize=address,undefined"

tsan:
	$(MAKE) clean
	$(MAKE) bin/cserve CFLAGS="-O1 -g -fsanitize=thread" LDFLAGS="-fsanitize=thread"

clean:
	rm -rf build bin
