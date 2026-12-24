"""Two fixed HTTPS responses on an internal Docker network, using only fake values."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import ssl


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass  # Do not log request data.

    def reply(self, body):
        raw = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if (self.headers.get("Host") == "seller-analytics-api.wildberries.ru"
                and self.path == "/ping"
                and self.headers.get("Authorization") == "Bearer " + os.environ["DRILL_WB_TOKEN"]):
            self.reply({"Status": "OK", "TS": "2026-01-01T00:00:00Z"})
        else:
            self.send_error(403)

    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        if (self.headers.get("Host") == "api-seller.ozon.ru"
                and self.path == "/v2/warehouse/list"
                and self.headers.get("Client-Id") == os.environ["DRILL_CLIENT"]
                and self.headers.get("Api-Key") == os.environ["DRILL_API"]
                and 0 < size < 4096 and json.loads(self.rfile.read(size)) == {"limit": 1}):
            self.reply({"warehouses": [{"warehouse_id": 321, "name": "Drill"}], "has_next": False})
        else:
            self.send_error(403)


if __name__ == "__main__":
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain("/tls/fixture.pem")
    with ThreadingHTTPServer(("0.0.0.0", 443), Fixture) as server:
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        server.serve_forever()
