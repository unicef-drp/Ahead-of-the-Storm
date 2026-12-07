"""Expose only fixture-backed routes from the existing FastAPI tile service."""

import os
from pathlib import Path
from tempfile import TemporaryDirectory

from starlette.responses import Response

from synthetic_fixture import FORECASTS, TILE_QUERY, X, tile_path, write_fixture

# The directory is generated from code per process. Neither an environment
# override nor a mount can select a different upstream or supply these rows.
_fixture = TemporaryDirectory(prefix="aots-synthetic-")
write_fixture(Path(_fixture.name))
os.environ.update(
    IMPACT_DATA_STORE="LOCAL", ROOT_DATA_DIR=_fixture.name, VIEWS_DIR="aos_views",
    SPCS_RUN="false", PYTHON_DOTENV_DISABLED="1",
)

from services.tile_server import app as tile_server  # noqa: E402 - configure data before importing

_TILE_PATHS = frozenset(
    tile_path(run, x, raster=raster)
    for run in FORECASTS
    for x in (X, X + 1)
    for raster in (False, True)
)
_TILE_QUERY = TILE_QUERY.encode("ascii")


async def app(scope, receive, send):
    if scope["type"] == "http":
        path = scope["path"]
        is_fixture_tile = path in _TILE_PATHS and scope["query_string"] == _TILE_QUERY
        if scope["method"] != "GET" or not (path == "/health" or is_fixture_tile):
            await Response(status_code=404)(scope, receive, send)
            return
    await tile_server(scope, receive, send)
