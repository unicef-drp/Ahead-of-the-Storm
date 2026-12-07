"""Invented forecast metadata and input rows, not a transformed data export."""

FORECASTS = {
    "20500101000000": ("01 Jan 2050 00:00", 3),
    "20500101060000": ("01 Jan 2050 06:00", 12),
}
COUNTRY = "ZZZ"
STORM = "SYNTHETIC"
THRESHOLD = 34
ZOOM = 14
X = 8192
Y = 8191
TILE_QUERY = f"wind_threshold={THRESHOLD}"


def tile_path(run, x, *, raster=False):
    layer = "raster" if raster else "mercator"
    prop = "/E_population" if raster else ""
    extension = "webp" if raster else "pbf"
    return f"/tiles/{layer}/{COUNTRY}/{STORM}/{run}{prop}/{ZOOM}/{x}/{Y}.{extension}"


def raster_url(run):
    return f"{tile_path(run, X, raster=True)}?{TILE_QUERY}"


def write_fixture(root):
    import mercantile
    import pandas as pd

    views = root / "aos_views" / "mercator_views"
    views.mkdir(parents=True)
    # A second row outside the displayed tile supplies a fixed comparison
    # value so selecting the other run changes the displayed raster color.
    keys = [mercantile.quadkey(X, y, ZOOM) for y in (Y, Y + 1)]
    pd.DataFrame({"TILE_ID": keys, "POPULATION": [17, 21]}).to_parquet(views / f"{COUNTRY}_{ZOOM}.parquet", index=False)
    for run, (_, exposure) in FORECASTS.items():
        (views / f"{COUNTRY}_{STORM}_{run}_{THRESHOLD}_{ZOOM}.csv").write_text(
            f"TILE_ID,E_POPULATION\n{keys[0]},{exposure}\n{keys[1]},6\n", encoding="ascii"
        )
