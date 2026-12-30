"""A marketing API with the usual habits: pagination, rate limits, random 500s, restatements."""
import json
import random
import sqlite3
import threading
from contextlib import contextmanager
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from . import world

PAGE = 200


def _handler(shop_db: Path, failure_rate: float):
    chaos = random.Random(7)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, code: int, body: dict, headers=()):
            data = json.dumps(body).encode()
            self.send_response(code)
            for k, v in headers:
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            roll = chaos.random()
            if roll < failure_rate / 2:
                return self._send(500, {"error": "internal"})
            if roll < failure_rate:
                return self._send(429, {"error": "rate limited"}, [("Retry-After", "0.1")])
            url = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(url.query).items()}
            con = sqlite3.connect(shop_db)
            as_of = date.fromisoformat(con.execute("SELECT now FROM _clock").fetchone()[0][:10])
            con.close()
            start = max(date.fromisoformat(q.get("date_from", "2000-01-01")), world.START)
            days = [start + timedelta(days=i) for i in range((as_of - start).days + 1)]
            if url.path == "/v1/ad_spend":
                rows = [{"date": str(d), "channel": c, "spend": world.spend(d, c, as_of)}
                        for d in days for c in world.CHANNELS if world.CHANNELS[c][2]]
            elif url.path == "/v1/sessions":
                rows = [{"date": str(d), "channel": c, "sessions": world.sessions(d, c)}
                        for d in days for c in world.CHANNELS]
            else:
                return self._send(404, {"error": "not found"})
            page = int(q.get("page", 1))
            more = len(rows) > page * PAGE
            self._send(200, {"data": rows[(page - 1) * PAGE:page * PAGE],
                             "next_page": page + 1 if more else None})
    return Handler


def make_server(data_dir: Path, port: int = 0, failure_rate: float = 0.15):
    return ThreadingHTTPServer(("127.0.0.1", port), _handler(data_dir / "shop.db", failure_rate))


@contextmanager
def serve(data_dir: Path, **kw):
    server = make_server(data_dir, **kw)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
