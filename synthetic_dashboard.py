"""Isolated offline Dash surface; never imports the operational pages."""

from dash import Dash, Input, Output, ctx, html
from flask import Flask

from synthetic_fixture import FORECASTS, raster_url


class SyntheticServer(Flask):
    def log_exception(self, exc_info):
        # Exception messages and request details can contain submitted form data.
        self.logger.error("Synthetic Dash request failed (exception=%s)", exc_info[0].__name__)


app = Dash(__name__, server=SyntheticServer(__name__), use_pages=False, include_assets_files=False)
app.title = "Ahead of the Storm — synthetic dashboard"
app.index_string = app.index_string.replace("<html>", '<html lang="en">')
app.layout = html.Main([
    html.H1("Ahead of the Storm — synthetic dashboard"),
    html.P("Artificial data in fictitious area ZZZ. Not an operational forecast."),
    html.Fieldset([
        html.Legend("Synthetic forecast (UTC)"),
        *[
            html.Button(label, id=f"forecast-run-{run}", n_clicks=0, type="button")
            for run, (label, _) in FORECASTS.items()
        ],
    ]),
    html.Output(id="forecast-exposure", **{"aria-live": "polite"}),
    html.Figure([
        html.Img(id="forecast-tile", alt="Synthetic expected population exposure at 34 kt", width=256, height=256),
        html.Figcaption("Synthetic expected population exposure for one Mercator tile, at 34 kt."),
    ]),
])


@app.server.get("/health")
def health():
    return "", 204


def select_forecast(run):
    if not isinstance(run, str) or run not in FORECASTS:
        return None, "No synthetic forecast selected."
    label, exposure = FORECASTS[run]
    return raster_url(run), f"Synthetic expected population exposure: {exposure} ({label} UTC)."


@app.callback(
    Output("forecast-tile", "src"),
    Output("forecast-exposure", "children"),
    [Input(f"forecast-run-{run}", "n_clicks") for run in FORECASTS],
)
def update_forecast(*_clicks):
    selected = ctx.triggered_id
    run = selected.removeprefix("forecast-run-") if selected else next(iter(FORECASTS))
    return select_forecast(run)


server = app.server
