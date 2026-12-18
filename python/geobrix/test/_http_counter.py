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
            if "?" in self.path and os.path.exists(os.path.join(root, ".s3-listing")):
                self._list(body)
                return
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

        def _list(self, body: bool) -> None:
            """An S3 ListObjects answer for ``/<bucket>/?prefix=...&delimiter=...`` (served only where the root holds
            a ``.s3-listing`` file: a listing is a 404 otherwise)."""
            from urllib.parse import parse_qs, urlsplit
            from xml.sax.saxutils import escape

            parts = urlsplit(self.path)
            bucket = parts.path.strip("/").split("/", 1)[0]
            q = {k: v[0] for k, v in parse_qs(parts.query).items()}
            prefix, delim = q.get("prefix", ""), q.get("delimiter", "")
            base = os.path.join(root, bucket)
            keys = sorted(
                os.path.relpath(os.path.join(d, f), base).replace(os.sep, "/")
                for d, _, files in os.walk(base)
                for f in files
            )
            files, folders = [], set()
            for key in keys:
                if not key.startswith(prefix):
                    continue
                rest = key[len(prefix) :]
                if delim and delim in rest:
                    folders.add(prefix + rest.split(delim, 1)[0] + delim)
                else:
                    files.append(key)
            xml = (
                '<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>'
                f"<Name>{escape(bucket)}</Name><Prefix>{escape(prefix)}</Prefix><IsTruncated>false</IsTruncated>"
                + "".join(
                    f"<Contents><Key>{escape(k)}</Key><Size>{os.path.getsize(os.path.join(base, k))}</Size>"
                    "<LastModified>2026-01-01T00:00:00.000Z</LastModified></Contents>"
                    for k in files
                )
                + "".join(
                    f"<CommonPrefixes><Prefix>{escape(f)}</Prefix></CommonPrefixes>"
                    for f in sorted(folders)
                )
                + "</ListBucketResult>"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(xml)))
            self.end_headers()
            if body:
                self.wfile.write(xml)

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
