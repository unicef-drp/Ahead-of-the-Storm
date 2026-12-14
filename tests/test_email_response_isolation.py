"""Exercise the email routes through Flask without loading live dashboard data."""

import sys
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import ModuleType

import dash
import dotenv
import pytest


EMAIL_HTML = """<!doctype html>
<html><head><style>p { color: teal; }</style></head>
<body><p style="font-weight: bold">Synthetic forecast — test only</p>
<img alt="Map" src="data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7">
</body></html>"""


@pytest.fixture(scope="module")
def client():
    app_path = Path(__file__).resolve().parents[1] / "app.py"
    spec = spec_from_file_location("dashboard_email_test_app", app_path)
    assert spec is not None and spec.loader is not None
    dashboard = module_from_spec(spec)

    with pytest.MonkeyPatch.context() as patch:
        # Keep the real Dash/Flask routes but skip live-data page discovery and .env loading.
        patch.setitem(sys.modules, spec.name, dashboard)
        patch.setattr(dash._get_app, "APP", None)
        patch.setattr(dash._pages, "CONFIG", {})
        patch.setattr(dash._callback, "GLOBAL_CALLBACK_MAP", {})
        patch.setattr(dash._callback, "GLOBAL_CALLBACK_LIST", [])
        patch.setattr(dash._dash_renderer, "_js_dist_dependencies", [])
        dash_class = dash.Dash
        with patch.context() as startup:
            def offline_dash(*args, **kwargs):
                kwargs["use_pages"] = False
                return dash_class(*args, **kwargs)

            startup.setattr(dash, "Dash", offline_dash)
            startup.setattr(dotenv, "load_dotenv", lambda: False)
            spec.loader.exec_module(dashboard)
        dashboard.server.config.update(TESTING=True, PROPAGATE_EXCEPTIONS=False)
        yield dashboard.server.test_client()


@pytest.mark.parametrize(
    ("kind", "suffix"),
    [
        ("alert", "SYNTHETIC/2026-01-01%2000:00:00/TST"),
        ("warning", "SYNTHETIC/20260101000000"),
    ],
    ids=["alert", "warning"],
)
@pytest.mark.parametrize("status", [200, 404, 500])
def test_email_response_isolation(client, monkeypatch, kind, suffix, status):
    def lookup(*_args):
        if status == 500:
            raise RuntimeError("synthetic lookup exception details")
        return EMAIL_HTML if status == 200 else None

    lookups = ModuleType("components.data.snowflake_utils")
    setattr(lookups, f"get_{kind}_email_body", lookup)
    monkeypatch.setitem(sys.modules, lookups.__name__, lookups)

    response = client.get(f"/{kind}-email/{suffix}")
    assert response.status_code == status
    assert response.headers["X-Content-Type-Options"] == "nosniff"
    policy = response.headers["Content-Security-Policy"]
    assert {directive.strip() for directive in policy.split(";")} == {
        "sandbox",
        "default-src 'none'",
        "img-src data:",
        "style-src 'unsafe-inline'",
        "base-uri 'none'",
        "form-action 'none'",
    }
    if status == 200:
        assert response.mimetype == "text/html"
        assert response.data == EMAIL_HTML.encode("utf-8")
    elif status == 404:
        assert response.mimetype == "text/plain"
        assert response.data == f"{kind.title()} email not found.".encode("utf-8")
    else:
        assert b"synthetic lookup exception details" not in response.data


@pytest.mark.parametrize("path", ["/", "/map-static/tile_palettes.js"])
def test_other_dashboard_routes_are_not_sandboxed(client, path):
    response = client.get(path)

    assert response.status_code == 200
    assert "Content-Security-Policy" not in response.headers
    assert "X-Content-Type-Options" not in response.headers
