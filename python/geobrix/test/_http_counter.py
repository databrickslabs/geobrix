"""A local HTTP file server that counts the requests it gets, for tests that prove GDAL made none.

It runs in a process of its own: GDAL holds the GIL through an open, so a server thread in the test's process cannot
answer, and a request would wait out GDAL's timeout. ``CountingServer(root)`` serves the files under ``root`` (with
HTTP ranges, so GDAL reads a GeoTIFF from it; an S3-style listing is a 404) on 127.0.0.1, and ``hits()`` returns the
request lines since the last call. Run as a script it is the server: ``python _http_counter.py <root> <log>``.
"""

import http.server
import os
import re
import subprocess
import sys
import time


class CountingServer:
    def __init__(self, root: str):
        self.root = str(root)
        os.makedirs(self.root, exist_ok=True)
        self.log = os.path.join(self.root, ".requests.log")
        open(self.log, "w").close()
        self.proc = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), self.root, self.log],
            stdout=subprocess.PIPE,
            text=True,
        )
        self.port = int(self.proc.stdout.readline())
        self.host = f"127.0.0.1:{self.port}"
        self.url = f"http://{self.host}"

    def hits(self) -> list:
        """The request lines received since the last call (after a short wait for late ones)."""
        time.sleep(0.3)
        with open(self.log) as fh:
            lines = fh.read().splitlines()
        open(self.log, "w").close()
        return lines

    def close(self) -> None:
        self.proc.kill()
        self.proc.wait()


def _serve(root: str, log: str) -> None:
    class Handler(http.server.BaseHTTPRequestHandler):
        def _answer(self, body: bool) -> None:
            with open(log, "a") as fh:
                fh.write(f"{self.command} {self.path}\n")
            fp = os.path.join(root, self.path.split("?")[0].lstrip("/"))
            if not os.path.isfile(fp) or os.path.basename(fp) == ".requests.log":
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            with open(fp, "rb") as fh:
                data = fh.read()
            rng = self.headers.get("Range")
            if rng:
                m = re.match(r"bytes=(\d+)-(\d*)", rng)
                start = int(m.group(1))
                end = min(int(m.group(2) or len(data) - 1), len(data) - 1)
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                chunk = data[start : end + 1]
            else:
                self.send_response(200)
                chunk = data
            self.send_header("Content-Length", str(len(chunk)))
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()
            if body:
                self.wfile.write(chunk)

        def do_GET(self):
            self._answer(True)

        def do_HEAD(self):
            self._answer(False)

        def log_message(self, *args):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    print(srv.server_address[1], flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    _serve(sys.argv[1], sys.argv[2])
