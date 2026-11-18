"""Test peer for the Orion-LD findings.

  :1026  blackhole - accepts TCP connections and never answers, like a peer that
         was cut off without warning (connect succeeds, the reply never comes)
  :8080  sink - answers 204 to any POST and counts requests per path;
         GET /count/<path> returns {"count": n}
"""

import json
import socket
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

counts = Counter()


def blackhole(port=1026):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", port))
    srv.listen(128)
    held = []
    while True:
        conn, _ = srv.accept()
        held.append((time.monotonic(), conn))
        now = time.monotonic()
        for t, c in [h for h in held if now - h[0] > 120]:
            c.close()
        held = [h for h in held if now - h[0] <= 120]


class Sink(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("content-length") or 0))
        counts[self.path.split("?")[0]] += 1
        self.send_response(204)
        self.end_headers()

    def do_GET(self):
        if self.path.startswith("/count/"):
            body = json.dumps({"count": counts["/" + self.path[len("/count/"):]]}).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    threading.Thread(target=blackhole, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8080), Sink).serve_forever()
