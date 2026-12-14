"""Exercise each nginx configuration against credential-free Dash and tile servers."""

from base64 import b64encode
from collections import Counter
from contextlib import ExitStack, closing, contextmanager
import ctypes
import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
from threading import Thread
import time
import unittest


_REPO = Path(__file__).resolve().parents[1]
_NGINX = shutil.which("nginx")
_QUERY_CANARY = "synthetic_proxy_query_canary"
_REFERER_CANARY = "synthetic_proxy_referer_canary"
_AUTH_FILE = "/run/secrets/aots/dashboard-auth"
_AUTH_USER = "synthetic-proxy-auth-canary"
_AUTH_PASSWORD = "synthetic_proxy_auth_fixture_password"
_WRONG_USER = "synthetic-proxy-wrong-user-canary"
_WRONG_PASSWORD = "synthetic_proxy_auth_wrong_password"
_HEADER_CANARY = "synthetic_proxy_other_credential_canary"


def _basic_auth(password, user=_AUTH_USER):
    return "Basic " + b64encode(f"{user}:{password}".encode()).decode()


_AUTHORIZATION = _basic_auth(_AUTH_PASSWORD)
_WRONG_AUTHORIZATION = _basic_auth(_WRONG_PASSWORD)
_WRONG_USER_AUTHORIZATION = _basic_auth(_AUTH_PASSWORD, _WRONG_USER)
_AUTH_CANARIES = (
    _AUTH_USER, _WRONG_USER, _AUTH_PASSWORD, _WRONG_PASSWORD,
    *[header.removeprefix("Basic ") for header in (_AUTHORIZATION, _WRONG_AUTHORIZATION, _WRONG_USER_AUTHORIZATION)],
)
_PRIVATE_CANARIES = (_QUERY_CANARY, _REFERER_CANARY, _HEADER_CANARY, *_AUTH_CANARIES)
_CREDENTIAL_HEADERS = {
    "Authorization": _AUTHORIZATION,
    "Proxy-Authorization": _HEADER_CANARY,
    "X-Api-Key": _HEADER_CANARY,
    "Cookie": f"synthetic={_HEADER_CANARY}",
}


def _write_synthetic_auth(path):
    darwin = sys.platform == "darwin"
    if not darwin:
        # Alpine exposes crypt through libc; glibc has a separate libcrypt.
        # The fixed bcrypt salt is for this intentionally public fixture only.
        salt = b"$2b$10$" + b"." * 22
        for library in (None, "libcrypt.so.1"):
            try:
                crypt = ctypes.CDLL(library).crypt
            except (AttributeError, OSError):
                continue
            crypt.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
            crypt.restype = ctypes.c_char_p
            hashed = crypt(_AUTH_PASSWORD.encode(), salt)
            if hashed and hashed.startswith(salt):
                path.write_bytes(_AUTH_USER.encode() + b":" + hashed + b"\n")
                return
    # Stock Darwin nginx delegates bcrypt to Darwin crypt(), which lacks it.
    # Its built-in APR1 verifies the HTTP transport only; Linux/image tests
    # and the launcher contract still require bcrypt.
    options = ("-nim",) if darwin else ("-niBC", "10")
    result = subprocess.run(
        ["htpasswd", *options, _AUTH_USER],
        input=(_AUTH_PASSWORD + "\n").encode(), capture_output=True, check=True, timeout=5,
    )
    path.write_bytes(result.stdout.strip() + b"\n")


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_until_listening(process, port, output):
    deadline = time.monotonic() + 12
    while process.poll() is None and time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except ConnectionRefusedError:
            time.sleep(0.05)
    raise AssertionError(f"Process did not listen on {port}:\n{output.read_text()}")


@contextmanager
def _run_process(args, output, env=None):
    with output.open("w") as stream:
        process = subprocess.Popen(
            args, cwd=_REPO, env=env, stdout=stream, stderr=subprocess.STDOUT,
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)


def _local_config(name, dash_port, tile_port, proxy_port, flags, *, auth_file=None):
    # Change only bindings and filesystem destinations; keep the log format,
    # levels, routing, and caching from the real nginx configuration.
    config = (_REPO / name).read_text()
    for before, after in (
        ("__NGINX_PORT__", "80"), ("__DASH_PORT__", "8050"), ("__TILE_PORT__", "8001"),
        ("127.0.0.1:8050", f"127.0.0.1:{dash_port}"),
        ("127.0.0.1:8001", f"127.0.0.1:{tile_port}"),
        ("/var/cache/nginx/aots_tiles", "tile_cache"),
        ("/var/log/nginx/", "logs/"),
        ("/run/nginx/nginx.pid", "nginx.pid"),
    ):
        config = config.replace(before, after)
    if name == "nginx.conf":
        config = "pid nginx.pid;\n" + config
    config = re.sub(r"(?m)^(\s*listen\s+)(?:(?:127\.0\.0\.1|0\.0\.0\.0):)?(?:80|8000);",
                    rf"\g<1>127.0.0.1:{proxy_port};", config)
    if name == "nginx.synthetic.conf":
        config = config.replace("127.0.0.1:8002", f"127.0.0.1:{_free_port()}")
        return config.replace(_AUTH_FILE, json.dumps(str(auth_file)))
    temp_paths = "\n    client_body_temp_path client_body_temp;"
    for module in ("proxy", "fastcgi", "uwsgi", "scgi"):
        if f"--without-http_{module}_module" not in flags:
            temp_paths += f"\n    {module}_temp_path {module}_temp;"
    return config.replace("http {", "http {" + temp_paths, 1)


def _get(port, path, *, canary=True, headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        if canary:
            path += f"?canary={_QUERY_CANARY}"
        connection.request("GET", path, headers={
            "Referer": f"https://example.invalid/?canary={_REFERER_CANARY}",
            "Connection": "close",
            **(headers or {}),
        })
        response = connection.getresponse()
        return response.status, response.read(), response.getheader("WWW-Authenticate")
    finally:
        connection.close()


@unittest.skipUnless(_NGINX, "requires nginx on PATH (no real credentials needed)")
class ProxyLogPrivacyTest(unittest.TestCase):
    def check_synthetic_forecast_tiles(self, proxy_port):
        from PIL import Image

        forecasts = (
            ("20500101000000", "Synthetic expected population exposure: 3 (01 Jan 2050 00:00 UTC)."),
            ("20500101060000", "Synthetic expected population exposure: 12 (01 Jan 2050 06:00 UTC)."),
        )
        pixels = []
        for run, exposure in forecasts:
            payload = json.dumps({
                "output": "..forecast-tile.src...forecast-exposure.children..",
                "outputs": [
                    {"id": "forecast-tile", "property": "src"},
                    {"id": "forecast-exposure", "property": "children"},
                ],
                "inputs": [
                    {"id": f"forecast-run-{item}", "property": "n_clicks", "value": int(item == run)}
                    for item, _ in forecasts
                ],
                "state": [],
                "changedPropIds": [f"forecast-run-{run}.n_clicks"],
            })
            with closing(http.client.HTTPConnection("127.0.0.1", proxy_port, timeout=5)) as connection:
                connection.request("POST", "/_dash-update-component", payload, {
                    "Content-Type": "application/json",
                    **_CREDENTIAL_HEADERS,
                })
                response = connection.getresponse()
                self.assertEqual(response.status, 200)
                view = json.load(response)["response"]
            self.assertEqual(view["forecast-exposure"]["children"], exposure)
            path = view["forecast-tile"]["src"]
            self.assertTrue(path.startswith("/tiles/raster/"))
            for headers in (None, {"Authorization": _WRONG_AUTHORIZATION}):
                status, _, challenge = _get(proxy_port, path, canary=False, headers=headers)
                self.assertEqual((status, challenge), (401, 'Basic realm="Synthetic Dashboard"'))
            status, data, _ = _get(proxy_port, path, canary=False, headers=_CREDENTIAL_HEADERS)
            self.assertEqual(status, 200)
            with Image.open(io.BytesIO(data)) as tile:
                self.assertEqual((tile.format, tile.size), ("WEBP", (512, 512)))
                pixel = tile.convert("RGBA").getpixel((256, 256))
            self.assertGreater(pixel[3], 0)
            pixels.append(pixel)
        self.assertNotEqual(*pixels)

    def capture_proxy_logs(self, directory, *, synthetic=False):
        env = {
            "PATH": os.defpath,
            "HOME": str(directory),
            "MPLCONFIGDIR": str(directory),
            "PYTHONPATH": str(_REPO),
            "PYTHON_DOTENV_DISABLED": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
            "SPCS_RUN": "false",
            "IMPACT_DATA_SOURCE": "STAGE",
            "IMPACT_DATA_STORE": "LOCAL",
            "ROOT_DATA_DIR": str(directory),
            "VIEWS_DIR": "aos_views",
        }
        flags = subprocess.run([_NGINX, "-V"], capture_output=True, text=True, check=True, timeout=3).stderr
        logs = {}
        auth_file = directory / "dashboard-auth"
        if synthetic:
            _write_synthetic_auth(auth_file)
        with ExitStack() as stack:
            dash_port = _free_port()
            dash_output = directory / "dash.stderr"
            dash = stack.enter_context(_run_process([
                sys.executable, "-m", "gunicorn", "--bind", f"127.0.0.1:{dash_port}",
                *(
                    ["--config", str(_REPO / "gunicorn_request_logging.py"),
                     "--worker-class", "gthread", "--workers", "1", "--threads", "4",
                     "--error-logfile", "-"]
                    if synthetic else ["--preload"]
                ),
                "synthetic_dashboard:server" if synthetic else "app:server",
            ], dash_output, env))
            _wait_until_listening(dash, dash_port, dash_output)
            tile_port = _free_port()
            tile_output = directory / "tile.stderr"
            tile = stack.enter_context(_run_process([
                sys.executable, "-m", "uvicorn",
                "services.synthetic_tiles:app" if synthetic else "services.tile_server:app",
                "--host", "127.0.0.1",
                "--port", str(tile_port), "--no-access-log",
                *(["--no-proxy-headers", "--ws", "none"] if synthetic else []),
            ], tile_output, env))
            _wait_until_listening(tile, tile_port, tile_output)
            names = ("nginx.synthetic.conf",) if synthetic else ("nginx.conf", "nginx.spcs.conf")
            for name in names:
                prefix = directory / name
                log_dir = prefix if synthetic else prefix / "logs"
                log_dir.mkdir(parents=True)
                proxy_port = _free_port()
                (prefix / "proxy.conf").write_text(_local_config(
                    name, dash_port, tile_port, proxy_port, flags, auth_file=auth_file,
                ))
                output = prefix / "nginx.stderr"
                proxy = stack.enter_context(_run_process([
                    _NGINX, "-p", str(prefix), "-c", "proxy.conf", "-e", str(log_dir / "error.log"),
                    "-g", "daemon off; master_process off;",
                ], output, env))
                _wait_until_listening(proxy, proxy_port, output)
                with self.subTest(config=name):
                    status, body, challenge = _get(proxy_port, "/health")
                    self.assertEqual((status, challenge), (200, None))
                    if synthetic:
                        self.assertEqual(json.loads(body), {"status": "ok"})
                        for path in ("/", "/_dash-layout", "/_dash-dependencies", "/_favicon.ico",
                                     "/_dash-update-component", "/tiles", "/tiles/", "/report",
                                     "/openapi.json", "/health/"):
                            with self.subTest(path=path):
                                status, _, challenge = _get(proxy_port, path)
                                self.assertEqual((status, challenge), (401, 'Basic realm="Synthetic Dashboard"'))
                        for authorization in (_WRONG_AUTHORIZATION, _WRONG_USER_AUTHORIZATION):
                            status, _, challenge = _get(proxy_port, "/", headers={"Authorization": authorization})
                            self.assertEqual((status, challenge), (401, 'Basic realm="Synthetic Dashboard"'))
                        for path, expected in (
                            ("/", 200), ("/_dash-layout", 200), ("/report", 404), ("/openapi.json", 404),
                        ):
                            status, _, challenge = _get(proxy_port, path, headers=_CREDENTIAL_HEADERS)
                            self.assertEqual((status, challenge), (expected, None))
                        self.check_synthetic_forecast_tiles(proxy_port)
                    else:
                        self.assertEqual(_get(proxy_port, "/_dash-layout")[0], 200)
                logs[name] = (log_dir, proxy_port)

            if synthetic:
                dash.terminate()
                dash.wait(timeout=5)
                self.assertEqual(_get(proxy_port, "/health", canary=False)[0], 500)

            tile.terminate()
            tile.wait(timeout=5)
            for name, (_, proxy_port) in logs.items():
                with self.subTest(config=name):
                    if synthetic:
                        self.assertEqual(_get(proxy_port, "/tiles/unavailable", headers=_CREDENTIAL_HEADERS)[0], 502)
                    else:
                        self.assertEqual(_get(proxy_port, "/health")[0], 502)

        if synthetic:
            for file in (dash_output, tile_output, output):
                data = file.read_text()
                for canary in _PRIVATE_CANARIES:
                    self.assertNotIn(canary, data)
        return {name: ((folder / "access.log").read_text(), (folder / "error.log").read_text())
                for name, (folder, _) in logs.items()}

    def test_proxy_access_logs_omit_query_and_referer_on_success_and_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            logs = self.capture_proxy_logs(Path(directory))
        for name, (access, errors) in logs.items():
            with self.subTest(config=name):
                self.assertNotIn(_QUERY_CANARY, access)
                self.assertNotIn(_REFERER_CANARY, access)
                requests = {(row["route"], row["status"], row["upstream_status"])
                            for row in map(json.loads, access.splitlines()) if row["method"] == "GET"}
                self.assertTrue({("dash", "200", "200"), ("health", "200", "200"),
                                 ("health", "502", "502")} <= requests, access)
                # The native error sink is not subject to the access log format.
                self.assertIn("while connecting to upstream", errors)

    def test_synthetic_proxy_retains_private_errors_without_exporting_canaries(self):
        with tempfile.TemporaryDirectory() as directory:
            logs = self.capture_proxy_logs(Path(directory), synthetic=True)
        access, errors = logs["nginx.synthetic.conf"]
        for canary in _PRIVATE_CANARIES:
            self.assertNotIn(canary, access)
        for canary in _AUTH_CANARIES:
            self.assertNotIn(canary, errors)
        for canary in (_QUERY_CANARY, _REFERER_CANARY):
            # Prove the native sink still gets the full failed request, so a
            # release reviewer must not approve plain native-log forwarding.
            self.assertIn(canary, errors)
        rows = [json.loads(line) for line in access.splitlines()]
        failures = [row for row in rows if row["status"] == "502"]
        self.assertEqual([(row["route"], row["upstream_status"]) for row in failures], [("tiles", "502")])
        dash_successes = Counter(
            row["method"] for row in rows
            if row["route"] == "dash" and row["status"] == row["upstream_status"] == "200"
        )
        self.assertEqual(dash_successes, {"GET": 2, "POST": 2})
        self.assertIn("while connecting to upstream", errors)

    def test_synthetic_proxy_never_forwards_credential_headers(self):
        seen = []

        class HeaderProbe(BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append(set(map(str.lower, self.headers)))
                self.send_response_only(204)
                self.end_headers()

        with tempfile.TemporaryDirectory() as directory, HTTPServer(("127.0.0.1", 0), HeaderProbe) as upstream:
            prefix = Path(directory)
            auth_file = prefix / "dashboard-auth"
            _write_synthetic_auth(auth_file)
            upstream_port = upstream.server_port
            proxy_port = _free_port()
            (prefix / "proxy.conf").write_text(_local_config(
                "nginx.synthetic.conf", upstream_port, upstream_port, proxy_port, "", auth_file=auth_file,
            ))
            output = prefix / "nginx.stderr"
            thread = Thread(target=upstream.serve_forever, kwargs={"poll_interval": 0.02})
            thread.start()
            try:
                with _run_process([
                    _NGINX, "-p", str(prefix), "-c", "proxy.conf", "-e", str(prefix / "error.log"),
                    "-g", "daemon off; master_process off;",
                ], output) as proxy:
                    _wait_until_listening(proxy, proxy_port, output)
                    for path in ("/", "/tiles/probe", "/health"):
                        self.assertEqual(_get(proxy_port, path, headers=_CREDENTIAL_HEADERS)[0], 204)
            finally:
                upstream.shutdown()
                thread.join()
        blocked = {name.lower() for name in _CREDENTIAL_HEADERS} | {"referer"}
        for headers in seen:
            self.assertFalse(headers & blocked)

    def test_synthetic_launcher_rejects_missing_and_invalid_auth_files(self):
        with tempfile.TemporaryDirectory() as directory:
            prefix = Path(directory)
            auth_file = prefix / "dashboard-auth"
            entrypoint = prefix / "synthetic_entrypoint.sh"
            entrypoint.write_text((_REPO / entrypoint.name).read_text().replace(_AUTH_FILE, str(auth_file)))
            for label, invalid in (
                ("missing", None), ("empty", b""), ("plaintext", b"synthetic:{PLAIN}invalid\n"),
                ("malformed bcrypt", b"synthetic:$2b$10$truncated\n"),
            ):
                with self.subTest(label=label):
                    if invalid is not None:
                        auth_file.write_bytes(invalid)
                    result = subprocess.run(
                        ["bash", str(entrypoint)], env={"PATH": os.environ["PATH"]},
                        capture_output=True, text=True, timeout=5,
                    )
                    self.assertEqual(result.returncode, 1)
                    self.assertEqual(result.stdout, "")
                    self.assertIn("Synthetic dashboard requires a readable bcrypt htpasswd file", result.stderr)
                    self.assertNotIn("{PLAIN}", result.stderr)
