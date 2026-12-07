"""Exercise each nginx configuration against credential-free Dash and tile servers."""

from collections import Counter
from contextlib import ExitStack, closing, contextmanager
import http.client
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
import time
import unittest


_REPO = Path(__file__).resolve().parents[1]
_NGINX = shutil.which("nginx")
_QUERY_CANARY = "synthetic_proxy_query_canary"
_REFERER_CANARY = "synthetic_proxy_referer_canary"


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


def _local_config(name, dash_port, tile_port, proxy_port, flags):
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
    config = re.sub(r"(?m)^(\s*listen\s+)(?:127\.0\.0\.1:)?(?:80|8000);",
                    rf"\g<1>127.0.0.1:{proxy_port};", config)
    if name == "nginx.synthetic.conf":
        return config
    temp_paths = "\n    client_body_temp_path client_body_temp;"
    for module in ("proxy", "fastcgi", "uwsgi", "scgi"):
        if f"--without-http_{module}_module" not in flags:
            temp_paths += f"\n    {module}_temp_path {module}_temp;"
    return config.replace("http {", "http {" + temp_paths, 1)


def _get(port, path, *, canary=True):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        if canary:
            path += f"?canary={_QUERY_CANARY}"
        connection.request("GET", path, headers={
            "Referer": f"https://example.invalid/?canary={_REFERER_CANARY}",
            "Connection": "close",
        })
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


@unittest.skipUnless(_NGINX, "requires nginx on PATH (no container or credentials needed)")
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
                })
                response = connection.getresponse()
                self.assertEqual(response.status, 200)
                view = json.load(response)["response"]
            self.assertEqual(view["forecast-exposure"]["children"], exposure)
            path = view["forecast-tile"]["src"]
            self.assertTrue(path.startswith("/tiles/raster/"))
            status, data = _get(proxy_port, path, canary=False)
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
                (prefix / "proxy.conf").write_text(_local_config(name, dash_port, tile_port, proxy_port, flags))
                output = prefix / "nginx.stderr"
                proxy = stack.enter_context(_run_process([
                    _NGINX, "-p", str(prefix), "-c", "proxy.conf", "-e", str(log_dir / "error.log"),
                    "-g", "daemon off; master_process off;",
                ], output, env))
                _wait_until_listening(proxy, proxy_port, output)
                with self.subTest(config=name):
                    self.assertEqual(_get(proxy_port, "/_dash-layout")[0], 200)
                    self.assertEqual(_get(proxy_port, "/health")[0], 200)
                    if synthetic:
                        self.assertEqual(_get(proxy_port, "/")[0], 200)
                        self.check_synthetic_forecast_tiles(proxy_port)
                        self.assertEqual(_get(proxy_port, "/report")[0], 404)
                        self.assertEqual(_get(proxy_port, "/openapi.json")[0], 404)
                logs[name] = (log_dir, proxy_port)

            tile.terminate()
            tile.wait(timeout=5)
            for name, (_, proxy_port) in logs.items():
                with self.subTest(config=name):
                    self.assertEqual(_get(proxy_port, "/health")[0], 502)

        if synthetic:
            for file in (dash_output, tile_output, output):
                data = file.read_text()
                self.assertNotIn(_QUERY_CANARY, data)
                self.assertNotIn(_REFERER_CANARY, data)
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
        for canary in (_QUERY_CANARY, _REFERER_CANARY):
            self.assertNotIn(canary, access)
            # Prove the native sink still gets the full failed request, so a
            # release reviewer must not approve plain native-log forwarding.
            self.assertIn(canary, errors)
        rows = [json.loads(line) for line in access.splitlines()]
        failures = [row for row in rows if row["status"] == "502"]
        self.assertEqual([(row["route"], row["upstream_status"]) for row in failures], [("health", "502")])
        dash_successes = Counter(
            row["method"] for row in rows
            if row["route"] == "dash" and row["status"] == row["upstream_status"] == "200"
        )
        self.assertEqual(dash_successes, {"GET": 2, "POST": 2})
        self.assertIn("while connecting to upstream", errors)
