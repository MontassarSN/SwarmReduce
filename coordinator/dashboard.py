"""Read-only HTTP status page (http.server). GET / and GET /api/state only read data."""
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common import config

PAGE = os.path.join(config.ROOT, "dashboard", "index.html")


def _query_params(path):
    """Split '/api/events?since=0' into ('/api/events', {'since': '0'})."""
    if "?" not in path:
        return path, {}
    route, query = path.split("?", 1)
    params = {}
    for part in query.split("&"):
        if "=" in part:
            key, value = part.split("=", 1)
            params[key] = value
    return route, params


class DashboardHandler(BaseHTTPRequestHandler):
    coordinator = None
    token = None

    def log_message(self, *args):
        pass

    def _send(self, code, body, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, payload, code=200):
        self._send(code, json.dumps(payload).encode(), "application/json")

    def do_GET(self):
        route, query = _query_params(self.path)
        if self.token:
            if query.get("token", "") != self.token:
                return self._json({"error": "dashboard token required"}, 401)
        coord = self.coordinator
        if route == "/":
            with open(PAGE, "rb") as f:
                return self._send(200, f.read(), "text/html; charset=utf-8")
        if route == "/api/state":
            return self._json(coord.snapshot())
        if route == "/api/events":
            try:
                since = int(query.get("since", "0"))
            except ValueError:
                since = 0
            return self._json(coord.events.since(since))
        if route == "/api/result":
            found = coord.scheduler.job_result(query.get("id", ""))
            if found:
                return self._json(found)
            return self._json({"error": "unknown job"}, 404)
        self._json({"error": "not found"}, 404)


def start_dashboard(coordinator, host, port, token=None):
    DashboardHandler.coordinator = coordinator
    DashboardHandler.token = token
    server = ThreadingHTTPServer((host, port), DashboardHandler)
    threading.Thread(target=server.serve_forever, name="dashboard", daemon=True).start()
    return server
