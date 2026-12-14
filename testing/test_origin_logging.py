"""Run in the origin runtime image: python3 /source/testing/test_origin_logging.py."""

import base64
import http.client
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile
import time
import unittest


ROOT = Path(__file__).resolve().parents[1]
PATH_CANARY = "PRIVACY-path-a403"
QUERY_CANARY = "PRIVACY-query-5b83"
USER_CANARY = "PRIVACY-user-9c32"
AUTH_CANARY = base64.b64encode(f"{USER_CANARY}:test-only".encode()).decode()
COOKIE_CANARY = "PRIVACY-cookie-e406"
REFERER_CANARY = "PRIVACY-referer-1108"
CANARIES = (PATH_CANARY, QUERY_CANARY, USER_CANARY, AUTH_CANARY, COOKIE_CANARY, REFERER_CANARY)
TARGET = f"/{PATH_CANARY}?lookup={QUERY_CANARY}"
BODY = f"username={USER_CANARY}"
HEADERS = {
    "Authorization": f"Basic {AUTH_CANARY}",
    "Cookie": f"session={COOKIE_CANARY}",
    "Referer": f"https://invalid.example/{REFERER_CANARY}",
    "Content-Type": "application/x-www-form-urlencoded",
}

DASH_FIXTURE = '''\
import os
from flask import Flask, request

server = Flask(__name__)

@server.get("/")
def home():
    return "ready"

@server.post("/<path:path>")
def dashboard(path):
    if path.startswith("fail/"):
        details = f"{request.url} {dict(request.headers)} {request.form['username']}"
        server.logger.error("Dashboard error: %s", details)
        os.write(2, details.encode() + b"\\n")
        os.write(1, details.encode() + b"\\n")
        raise RuntimeError(details)
    return "ok"
'''

TILE_FIXTURE = '''\
async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        while True:
            event = await receive()
            await send({"type": event["type"] + ".complete"})
            if event["type"] == "lifespan.shutdown":
                return

    path = scope["path"]
    if path.startswith("/stats/disconnect/"):
        await send({"type": "http.response.start", "status": 200,
                    "headers": [(b"x-invalid", b"line\\r\\nbreak")]})
        return
    if path.startswith("/stats/fail/"):
        request = await receive()
        raise RuntimeError(repr((path, scope["query_string"], scope["headers"], request["body"])))
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})
'''


class OriginLoggingTest(unittest.TestCase):
    def test_origin_keeps_status_and_failure_events_but_drops_request_data(self):
        with tempfile.TemporaryDirectory(prefix="aots-origin-") as directory:
            fixture = Path(directory)
            proc, (public_port, dash_port, tile_port) = self._start_origin(fixture)
            try:
                self._wait_for_dashboard(public_port, proc)
                self.assertEqual(self._request(public_port, "/health")[0], 200)
                self.assertEqual(self._request(public_port, "/tiles/test-tile", headers={}), (200, "MISS"))
                self.assertEqual(self._request(public_port, "/tiles/test-tile", headers={}), (200, "HIT"))
                self.assertEqual(self._request(public_port, TARGET, BODY)[0], 200)
                self.assertEqual(self._request(public_port, f"/fail{TARGET}", BODY)[0], 500)
                self.assertEqual(self._request(public_port, f"/stats/fail{TARGET}", BODY)[0], 500)
                self.assertEqual(self._malformed(public_port), 400)
                self.assertEqual(self._malformed(dash_port), 400)
                self.assertEqual(self._malformed(tile_port), 400)
                self.assertEqual(self._request(public_port, f"/stats/disconnect{TARGET}", BODY)[0], 502)
                self._kill_tile_log_consumer(proc)
                self.assertEqual(proc.wait(timeout=5), 1)
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)
                output, _ = proc.communicate(timeout=5)

            outputs = [output, *(log.read_bytes() for log in fixture.rglob("*.log"))]
            for index, observed in enumerate(outputs):
                for canary in CANARIES:
                    self.assertNotIn(canary.encode(), observed, f"{canary!r} leaked to log sink {index}")

            self.assertIn(b"component=entrypoint severity=INFO event=tiles_ready", output)
            self.assertIn(b"component=entrypoint severity=ERROR event=log_consumer_exited source=uvicorn", output)
            self.assertIn(b"component=gunicorn severity=INFO event=worker_started", output)
            self.assertIn(b"component=uvicorn severity=INFO event=ready", output)
            self.assertRegex(output, rb"component=gunicorn severity=INFO event=request status=200 duration_s=\d+\.\d{6}")

            for status in (200, 400, 500, 502):
                severity = "ERROR" if status >= 500 else "WARNING" if status >= 400 else "INFO"
                self.assertRegex(output, rb"component=nginx severity=%s event=request status=%d duration_s=\d+\.\d{3}" % (severity.encode(), status))
            for component, event in (
                ("nginx", "upstream_closed"),
                ("gunicorn", "invalid_request"),
                ("uvicorn", "invalid_request"),
                ("uvicorn", "request_failed"),
                ("dashboard", "exception"),
                ("gunicorn", "native_output"),
            ):
                self.assertRegex(output, rb"component=%s severity=(?:WARNING|ERROR) event=%s\b" % (component.encode(), event.encode()))

    def test_nginx_startup_failure_preserves_severity_without_raw_message(self):
        with tempfile.TemporaryDirectory(prefix="aots-origin-startup-") as directory:
            proc, _ = self._start_origin(Path(directory), nginx_extra=f"\n{PATH_CANARY};\n")
            try:
                output, _ = proc.communicate(timeout=6)
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.communicate(timeout=5)
            self.assertEqual(proc.returncode, 1)
            self.assertNotIn(PATH_CANARY.encode(), output)
            self.assertIn(b"component=nginx severity=CRITICAL event=native_output", output)

    @staticmethod
    def _start_origin(fixture, *, nginx_extra=""):
        # Nginx's unprivileged worker needs to traverse the runtime root for its cache.
        fixture.chmod(0o755)
        (fixture / "services").mkdir()
        (fixture / "services/tile_server.py").write_text(TILE_FIXTURE)
        (fixture / "app.py").write_text(DASH_FIXTURE)
        for name in ("origin_logging.py", "origin_logging.json"):
            (fixture / name).write_bytes((ROOT / name).read_bytes())

        paths = {
            "/app/": f"{fixture}/",
            "/var/cache/nginx": f"{fixture}/cache",
            "/var/log/nginx": f"{fixture}/logs",
            "/run/nginx": f"{fixture}/run",
            "/tmp/nginx.conf": f"{fixture}/nginx.conf",
        }
        for name in ("entrypoint.sh", "nginx.spcs.conf"):
            template = (ROOT / name).read_text()
            for source, target in paths.items():
                template = template.replace(source, target)
            (fixture / name).write_text(template + (nginx_extra if name == "nginx.spcs.conf" else ""))

        with socket.socket() as public, socket.socket() as dash, socket.socket() as tile:
            for listener in (public, dash, tile):
                listener.bind(("127.0.0.1", 0))
            ports = tuple(listener.getsockname()[1] for listener in (public, dash, tile))
        env = {"PATH": os.environ["PATH"], "PYTHONUNBUFFERED": "1"}
        env.update(zip(("PORT", "DASH_PORT", "TILE_PORT"), map(str, ports)))
        proc = subprocess.Popen(
            ["bash", str(fixture / "entrypoint.sh")], cwd=fixture, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True,
        )
        return proc, ports

    @staticmethod
    def _request(port, target, body=None, headers=HEADERS):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        try:
            conn.request("GET" if body is None else "POST", target, body, headers)
            response = conn.getresponse()
            response.read()
            return response.status, response.getheader("X-Cache-Status")
        finally:
            conn.close()

    def _wait_for_dashboard(self, port, proc):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline and proc.poll() is None:
            try:
                if self._request(port, "/")[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        self.fail("fixture dashboard did not become ready")

    def _kill_tile_log_consumer(self, proc):
        children = Path(f"/proc/{proc.pid}/task/{proc.pid}/children").read_text().split()
        for child in children:
            try:
                args = Path(f"/proc/{child}/cmdline").read_bytes().split(b"\0")
            except FileNotFoundError:
                continue
            if b"uvicorn" in args and any(arg.endswith(b"/origin_logging.py") for arg in args):
                os.kill(int(child), signal.SIGKILL)
                return
        self.fail("Uvicorn native log consumer not found")

    @staticmethod
    def _malformed(port):
        with socket.create_connection(("127.0.0.1", port), timeout=3) as conn:
            # A duplicate Content-Length is rejected by all three HTTP parsers.
            headers = "".join(f"{name}: {value}\r\n" for name, value in HEADERS.items())
            data = f"POST {TARGET} HTTP/1.1\r\nHost: localhost\r\n{headers}Content-Length: 0\r\nContent-Length: {len(BODY)}\r\n\r\n{BODY}"
            conn.sendall(data.encode())
            with conn.makefile("rb") as response:
                line = response.readline()
        match = re.match(rb"HTTP/1\.[01] (\d{3}) ", line)
        return int(match[1]) if match else None


if __name__ == "__main__":
    unittest.main()
