"""Server-side smoke checks with no Snowflake or map provider credentials."""

from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest


_REPO = Path(__file__).resolve().parents[1]


class SyntheticDashboardTest(unittest.TestCase):
    def check_in_clean_process(self, component):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [sys.executable, __file__, component],
                cwd=_REPO,
                env={
                    "PATH": os.defpath,
                    "HOME": directory,
                    "MPLCONFIGDIR": directory,
                    "PYTHONPATH": str(_REPO),
                    "PYTHON_DOTENV_DISABLED": "1",
                    "PYTHONDONTWRITEBYTECODE": "1",
                    "SPCS_RUN": "false",
                    "IMPACT_DATA_SOURCE": "STAGE",
                    "IMPACT_DATA_STORE": "LOCAL",
                    "ROOT_DATA_DIR": directory,
                    "VIEWS_DIR": "aos_views",
                },
                capture_output=True,
                text=True,
                timeout=25,
            )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_dashboard_serves_shell_and_empty_forecast_options(self):
        self.check_in_clean_process("dash")

    def test_tile_server_renders_only_the_synthetic_tile(self):
        self.check_in_clean_process("tiles")

    def test_synthetic_dashboard_selects_forecasts_and_serves_matching_tiles(self):
        self.check_in_clean_process("synthetic")


def _check_dashboard():
    from app import server

    with server.test_client() as client:
        shell = client.get("/")
        assert shell.status_code == 200 and b"_dash-config" in shell.data
        layout = client.get("/_dash-layout")
        assert layout.status_code == 200 and layout.is_json
        dependency = next(
            entry for entry in client.get("/_dash-dependencies").get_json()
            if entry["output"] == "..forecast-date.data...forecast-date.value.."
        )
        response = client.post("/_dash-update-component", json={
            "output": dependency["output"],
            "outputs": [{"id": "forecast-date", "property": prop} for prop in ("data", "value")],
            "inputs": [
                {"id": "effective-country-store", "property": "data", "value": ""},
                {"id": "metadata-refresh-interval", "property": "n_intervals", "value": 0},
            ],
            "state": [],
            "changedPropIds": ["metadata-refresh-interval.n_intervals"],
        })
        assert response.status_code == 200, response.status_code
        assert response.get_json()["response"]["forecast-date"] == {"data": [], "value": None}


def _check_tiles():
    import mapbox_vector_tile
    import pandas as pd
    from fastapi.testclient import TestClient

    from services.tile_server import app

    views = Path(os.environ["ROOT_DATA_DIR"], "aos_views", "mercator_views")
    views.mkdir(parents=True)
    quadkey = "1" + "0" * 13
    pd.DataFrame({"TILE_ID": [quadkey], "POPULATION": [17]}).to_parquet(views / "ZZZ_14.parquet", index=False)
    (views / "ZZZ_SYNTHETIC_20500101000000_34_14.csv").write_text(f"TILE_ID,E_POPULATION\n{quadkey},3\n")

    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        url = "/tiles/mercator/ZZZ/SYNTHETIC/20500101000000/14"
        tile = client.get(f"{url}/8192/0.pbf?wind_threshold=34")
        assert tile.status_code == 200, tile.status_code
        features = mapbox_vector_tile.decode(tile.content)["tiles"]["features"]
        assert len(features) == 1 and features[0]["properties"]["POPULATION"] == 17
        assert features[0]["properties"]["E_POPULATION"] == 3
        assert client.get(f"{url}/8193/0.pbf?wind_threshold=34").status_code == 204


def _check_synthetic_surface():
    import io
    from urllib.parse import urlsplit

    import mapbox_vector_tile
    from fastapi.testclient import TestClient
    from PIL import Image

    from synthetic_dashboard import app
    from services.synthetic_tiles import app as tiles

    assert "snowflake.connector" not in sys.modules
    assert "gigaspatial" not in sys.modules
    with app.server.test_client() as dash, TestClient(tiles) as tile_client:
        shell = dash.get("/")
        assert shell.status_code == 200 and b"_dash-config" in shell.data
        assert b'<html lang="en">' in shell.data
        assert b"https://" not in shell.data
        assert b"Synthetic forecast" in dash.get("/_dash-layout").data
        values = []
        images = []
        for run, expected_exposure, label in (
            ("20500101000000", 3, "01 Jan 2050 00:00"),
            ("20500101060000", 12, "01 Jan 2050 06:00"),
        ):
            response = dash.post("/_dash-update-component", json={
                "output": "..forecast-tile.src...forecast-exposure.children..",
                "outputs": [
                    {"id": "forecast-tile", "property": "src"},
                    {"id": "forecast-exposure", "property": "children"},
                ],
                "inputs": [
                    {"id": f"forecast-run-{item}", "property": "n_clicks", "value": int(item == run)}
                    for item in ("20500101000000", "20500101060000")
                ],
                "state": [],
                "changedPropIds": [f"forecast-run-{run}.n_clicks"],
            })
            assert response.status_code == 200, response.data
            view = response.get_json()["response"]
            assert view["forecast-exposure"]["children"] == (
                f"Synthetic expected population exposure: {expected_exposure} ({label} UTC)."
            )
            raster_url = view["forecast-tile"]["src"]
            assert not urlsplit(raster_url).netloc
            raster = tile_client.get(raster_url)
            assert raster.status_code == 200 and raster.headers["content-type"] == "image/webp"
            image = Image.open(io.BytesIO(raster.content)).convert("RGBA")
            assert image.size == (512, 512) and image.getpixel((256, 256))[3]
            images.append(image.getpixel((256, 256)))
            url = f"/tiles/mercator/ZZZ/SYNTHETIC/{run}/14"
            tile = tile_client.get(f"{url}/8192/8191.pbf?wind_threshold=34")
            assert tile.status_code == 200, tile.status_code
            features = mapbox_vector_tile.decode(tile.content)["tiles"]["features"]
            assert len(features) == 1 and features[0]["properties"]["POPULATION"] == 17
            values.append(features[0]["properties"]["E_POPULATION"])
            assert tile_client.get(f"{url}/8193/8191.pbf?wind_threshold=34").status_code == 204
            assert tile_client.get(f"{url}/8192/8191.pbf?wind_threshold=50").status_code == 404
        assert values == [3, 12] and images[0] != images[1]
        assert tile_client.get("/openapi.json").status_code == 404
        assert tile_client.get("/preload/ZZZ/SYNTHETIC/20500101000000?wind_threshold=34").status_code == 404
        unknown_run = "/tiles/mercator/ZZZ/SYNTHETIC/20500101030000/14/8192/8191.pbf"
        assert tile_client.get(unknown_run + "?wind_threshold=34").status_code == 404
        canary = "synthetic-callback-log-canary"
        with unittest.TestCase().assertLogs(app.server.logger, "ERROR") as logs:
            failure = dash.post(f"/_dash-update-component?canary={canary}", json={
                "output": f"{canary}.src",
                "outputs": {"id": canary, "property": "src"},
                "inputs": [],
                "state": [],
                "changedPropIds": [],
            }, headers={"Referer": f"https://example.invalid/{canary}"})
        assert failure.status_code == 500
        assert any("Synthetic Dash request failed" in line for line in logs.output)
        assert all(canary not in line for line in logs.output)


_NETWORK_ATTEMPTS = []


def _deny_external_connections(event, args):
    if event in {"socket.connect", "socket.getaddrinfo", "socket.gethostbyname", "socket.sendto"}:
        _NETWORK_ATTEMPTS.append(event)
        raise AssertionError(f"Unexpected network call during synthetic validation: {event}")


if __name__ == "__main__":
    sys.addaudithook(_deny_external_connections)
    {"dash": _check_dashboard, "tiles": _check_tiles, "synthetic": _check_synthetic_surface}[sys.argv[1]]()
    assert not _NETWORK_ATTEMPTS, _NETWORK_ATTEMPTS
