#!/usr/bin/env python3
"""Functional tests for cserve. Starts the server binary, talks raw HTTP over sockets.

Run from the project root:  python3 tests/test_server.py   (or: make test)
"""
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BINARY = os.environ.get("CSERVE_BIN", os.path.join(ROOT, "bin", "cserve"))
HOST = "127.0.0.1"


def free_port():
    with socket.socket() as s:
        s.bind((HOST, 0))
        return s.getsockname()[1]


def start_server(*args, docroot=None):
    port = free_port()
    cmd = [BINARY, "-p", str(port), "-b", HOST, "-t", "4"] + list(args)
    if docroot:
        cmd += ["-d", docroot]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    deadline = time.time() + 5
    while time.time() < deadline:
        try:
            socket.create_connection((HOST, port), timeout=0.2).close()
            return proc, port
        except OSError:
            time.sleep(0.02)
    proc.kill()
    raise RuntimeError("server did not start:\n" + proc.stdout.read().decode())


class Conn:
    """Minimal HTTP/1.1 client that can send arbitrary bytes and read framed responses."""

    def __init__(self, port, timeout=3):
        self.sock = socket.create_connection((HOST, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""

    def send(self, data):
        self.sock.sendall(data if isinstance(data, bytes) else data.encode())

    def _fill(self):
        chunk = self.sock.recv(65536)
        if not chunk:
            raise ConnectionError("closed by server")
        self.buf += chunk

    def read_response(self, head=False):
        while b"\r\n\r\n" not in self.buf:
            self._fill()
        raw, self.buf = self.buf.split(b"\r\n\r\n", 1)
        lines = raw.decode("latin-1").split("\r\n")
        version, status, _ = (lines[0].split(" ", 2) + [""])[:3]
        headers = {}
        for line in lines[1:]:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
        n = 0 if head else int(headers.get("content-length", "0"))
        while len(self.buf) < n:
            self._fill()
        body, self.buf = self.buf[:n], self.buf[n:]
        return int(status), headers, body

    def is_closed(self, wait=3.0):
        """True if the server closes the connection within `wait` seconds."""
        self.sock.settimeout(wait)
        try:
            data = self.sock.recv(65536)
            return data == b""
        except (ConnectionResetError, BrokenPipeError):
            return True
        except socket.timeout:
            return False

    def close(self):
        self.sock.close()


def reap(proc):
    if proc.poll() is None:
        proc.kill()
        proc.wait()
    proc.stdout.close()


def get(path, host="x"):
    return f"GET {path} HTTP/1.1\r\nHost: {host}\r\n\r\n"


class ServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.docroot = tempfile.mkdtemp()
        with open(os.path.join(cls.docroot, "index.html"), "w") as f:
            f.write("<h1>hi</h1>\n")
        cls.big = os.urandom(3 * 1024 * 1024 + 17)
        with open(os.path.join(cls.docroot, "big.bin"), "wb") as f:
            f.write(cls.big)
        cls.proc, cls.port = start_server("-T", "1", "-m", "65536", docroot=cls.docroot)

    @classmethod
    def tearDownClass(cls):
        cls.proc.send_signal(signal.SIGTERM)
        cls.proc.wait(timeout=10)
        reap(cls.proc)

    def conn(self):
        c = Conn(self.port)
        self.addCleanup(c.close)
        return c

    # --- basics -----------------------------------------------------------
    def test_get_root(self):
        c = self.conn()
        c.send(get("/"))
        status, h, body = c.read_response()
        self.assertEqual(status, 200)
        self.assertEqual(body, b"Hello, World!\n")
        self.assertEqual(h["connection"], "keep-alive")
        self.assertIn("date", h)

    def test_head(self):
        c = self.conn()
        c.send("HEAD / HTTP/1.1\r\nHost: x\r\n\r\n")
        status, h, body = c.read_response(head=True)
        self.assertEqual(status, 200)
        self.assertEqual(h["content-length"], "14")
        c.send(get("/health"))  # no stray body bytes may precede the next response
        status, _, body = c.read_response()
        self.assertEqual((status, body), (200, b'{"status":"ok"}\n'))

    def test_query_string_ignored_for_routing(self):
        c = self.conn()
        c.send(get("/health?verbose=1"))
        self.assertEqual(c.read_response()[0], 200)

    def test_not_found_and_methods(self):
        c = self.conn()
        c.send(get("/nope"))
        self.assertEqual(c.read_response()[0], 404)
        c.send("DELETE / HTTP/1.1\r\nHost: x\r\n\r\n")
        status, h, _ = c.read_response()
        self.assertEqual(status, 405)
        self.assertEqual(h["allow"], "GET, HEAD")
        c.send("BREW / HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertEqual(c.read_response()[0], 501)

    def test_stats(self):
        c = self.conn()
        c.send(get("/stats"))
        status, h, body = c.read_response()
        self.assertEqual(status, 200)
        stats = json.loads(body)
        self.assertGreaterEqual(stats["requests_total"], 1)
        self.assertEqual(stats["workers"], 4)

    # --- keep-alive / pipelining / incremental parsing --------------------
    def test_keep_alive_many_requests(self):
        c = self.conn()
        for _ in range(100):
            c.send(get("/"))
            self.assertEqual(c.read_response()[0], 200)

    def test_pipelining_preserves_order(self):
        c = self.conn()
        c.send(get("/") + get("/health") + get("/missing") + get("/"))
        self.assertEqual([c.read_response()[0] for _ in range(4)], [200, 200, 404, 200])

    def test_deep_pipeline(self):
        c = self.conn()
        c.send(get("/") * 2000)
        for _ in range(2000):
            self.assertEqual(c.read_response()[1]["content-length"], "14")

    def test_byte_at_a_time(self):
        c = self.conn()
        req = b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Type: text/plain\r\nContent-Length: 5\r\n\r\nhello"
        for b in req:
            c.send(bytes([b]))
            time.sleep(0.001)
        status, h, body = c.read_response()
        self.assertEqual((status, body, h["content-type"]), (200, b"hello", "text/plain"))

    def test_request_split_across_packets_with_pipelined_tail(self):
        c = self.conn()
        c.send("GET / HT")
        time.sleep(0.05)
        c.send("TP/1.1\r\nHo")
        time.sleep(0.05)
        c.send("st: x\r\n\r\nGET /health HTTP/1.1\r\nHost: x\r\n")
        self.assertEqual(c.read_response()[0], 200)
        time.sleep(0.05)
        c.send("\r\n")
        self.assertEqual(c.read_response()[2], b'{"status":"ok"}\n')

    def test_echo_large_body(self):
        c = self.conn()
        body = os.urandom(60000)
        c.send(b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % len(body) + body)
        status, _, got = c.read_response()
        self.assertEqual((status, got), (200, body))

    def test_bare_lf_line_endings(self):
        c = self.conn()
        c.send("GET / HTTP/1.1\nHost: x\n\n")
        self.assertEqual(c.read_response()[0], 200)

    # --- connection management --------------------------------------------
    def test_connection_close_header(self):
        c = self.conn()
        c.send("GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        status, h, _ = c.read_response()
        self.assertEqual((status, h["connection"]), (200, "close"))
        self.assertTrue(c.is_closed())

    def test_http10_closes_by_default(self):
        c = self.conn()
        c.send("GET / HTTP/1.0\r\n\r\n")
        status, h, _ = c.read_response()
        self.assertEqual((status, h["connection"]), (200, "close"))
        self.assertTrue(c.is_closed())

    def test_http10_keep_alive(self):
        c = self.conn()
        c.send("GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n")
        self.assertEqual(c.read_response()[1]["connection"], "keep-alive")
        c.send("GET / HTTP/1.0\r\n\r\n")
        self.assertEqual(c.read_response()[0], 200)

    def test_idle_timeout(self):
        c = self.conn()
        c.send(get("/"))
        c.read_response()
        start = time.time()
        self.assertTrue(c.is_closed(wait=4))
        self.assertLess(time.time() - start, 3)

    def test_slow_request_gets_408(self):
        c = self.conn()
        c.send("GET / HTTP/1.1\r\nHost: x\r\n")   # never finished
        status, h, _ = c.read_response()
        self.assertEqual((status, h["connection"]), (408, "close"))

    def test_activity_resets_timeout(self):
        c = self.conn()
        for _ in range(4):           # 4 x 0.6s = 2.4s > 1s timeout
            time.sleep(0.6)
            c.send(get("/"))
            self.assertEqual(c.read_response()[0], 200)

    # --- malformed / hostile input -------------------------------------------
    def assert_rejected(self, raw, code):
        c = self.conn()
        c.send(raw)
        status, h, _ = c.read_response()
        self.assertEqual(status, code)
        self.assertEqual(h["connection"], "close")
        self.assertTrue(c.is_closed())

    def test_garbage(self):
        self.assert_rejected(b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03", 400)

    def test_missing_host_http11(self):
        self.assert_rejected("GET / HTTP/1.1\r\n\r\n", 400)

    def test_bad_version(self):
        self.assert_rejected("GET / HTTP/2.0\r\nHost: x\r\n\r\n", 505)

    def test_header_too_large(self):
        self.assert_rejected("GET / HTTP/1.1\r\nHost: x\r\nX-Big: " + "a" * 9000 + "\r\n\r\n", 431)

    def test_uri_too_long(self):
        self.assert_rejected("GET /" + "a" * 9000 + " HTTP/1.1\r\nHost: x\r\n\r\n", 414)

    def test_too_many_headers(self):
        hdrs = "".join(f"X-{i}: v\r\n" for i in range(70))
        self.assert_rejected("GET / HTTP/1.1\r\nHost: x\r\n" + hdrs + "\r\n", 431)

    def test_body_too_large(self):
        self.assert_rejected("POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 70000\r\n\r\n", 413)

    def test_conflicting_content_length(self):
        self.assert_rejected(
            "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabcd", 400)

    def test_chunked_not_supported(self):
        self.assert_rejected(
            "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", 501)

    def test_obs_fold_rejected(self):
        self.assert_rejected("GET / HTTP/1.1\r\nHost: x\r\nX-A: 1\r\n  folded\r\n\r\n", 400)

    # --- static files -----------------------------------------------------------
    def test_static_index(self):
        c = self.conn()
        c.send(get("/static/"))
        status, h, body = c.read_response()
        self.assertEqual((status, body), (200, b"<h1>hi</h1>\n"))
        self.assertTrue(h["content-type"].startswith("text/html"))

    def test_static_large_file_sendfile(self):
        c = self.conn()
        c.send(get("/static/big.bin") + get("/health"))   # pipelined behind a 3 MB file
        status, h, body = c.read_response()
        self.assertEqual(status, 200)
        self.assertEqual(len(body), len(self.big))
        self.assertEqual(body, self.big)
        self.assertEqual(c.read_response()[0], 200)

    def test_static_path_traversal(self):
        c = self.conn()
        for path in ["/static/../secret.txt", "/static/%2e%2e/secret.txt", "/static/a/../../secret.txt"]:
            c.send(get(path))
            self.assertEqual(c.read_response()[0], 403, path)
        c.send(get("/static/nothere.txt"))
        self.assertEqual(c.read_response()[0], 404)

    # --- concurrency ----------------------------------------------------------
    def test_many_concurrent_clients(self):
        errors = []

        def client():
            try:
                c = Conn(self.port, timeout=10)
                for _ in range(25):
                    c.send(get("/"))
                    s, _, b = c.read_response()
                    assert s == 200 and b == b"Hello, World!\n"
                c.close()
            except Exception as e:  # noqa: BLE001
                errors.append(repr(e))

        threads = [threading.Thread(target=client) for _ in range(300)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])


class ShutdownTests(unittest.TestCase):
    def test_graceful_shutdown_drains_in_flight_requests(self):
        proc, port = start_server("-T", "30", "-g", "5")
        try:
            idle = Conn(port)
            self.addCleanup(idle.close)
            idle.send(get("/"))
            idle.read_response()                       # keep-alive, now idle

            busy = Conn(port)
            self.addCleanup(busy.close)
            busy.send("POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhe")  # half a request
            time.sleep(0.2)

            proc.send_signal(signal.SIGTERM)
            self.assertTrue(idle.is_closed(wait=2), "idle connection should be closed at once")

            with self.assertRaises(OSError):            # listener is gone
                socket.create_connection((HOST, port), timeout=1)

            busy.send("llo")                            # finish the in-flight request
            status, h, body = busy.read_response()
            self.assertEqual((status, body, h["connection"]), (200, b"hello", "close"))
            self.assertTrue(busy.is_closed())

            self.assertEqual(proc.wait(timeout=5), 0)
            out = proc.stdout.read().decode()
            self.assertIn("shutdown complete", out)
        finally:
            reap(proc)

    def test_grace_period_expires(self):
        proc, port = start_server("-T", "30", "-g", "1")
        try:
            stuck = Conn(port)
            self.addCleanup(stuck.close)
            stuck.send("GET / HTTP/1.1\r\n")            # never completes
            time.sleep(0.2)
            t0 = time.time()
            proc.send_signal(signal.SIGINT)
            self.assertEqual(proc.wait(timeout=5), 0)
            self.assertLess(time.time() - t0, 3)
            self.assertTrue(stuck.is_closed())
        finally:
            reap(proc)

    def test_second_signal_forces_exit(self):
        proc, port = start_server("-T", "30", "-g", "60")
        try:
            stuck = Conn(port)
            self.addCleanup(stuck.close)
            stuck.send("GET / HTTP/1.1\r\n")
            time.sleep(0.2)
            proc.send_signal(signal.SIGTERM)
            time.sleep(0.3)
            self.assertIsNone(proc.poll(), "should still be draining")
            proc.send_signal(signal.SIGTERM)
            self.assertEqual(proc.wait(timeout=3), 0)
        finally:
            reap(proc)


if __name__ == "__main__":
    if not os.path.exists(BINARY):
        sys.exit(f"{BINARY} not found; run `make` first")
    unittest.main(verbosity=2)
