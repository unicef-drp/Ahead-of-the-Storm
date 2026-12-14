"""Project runtime logs onto fixed fields; never render request text or exceptions."""

import logging
import os
import re
import sys


_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
_ACCESS = re.compile(r"([1-5][0-9]{2}) ([0-9]{1,5}\.[0-9]{6})")
_COMPONENTS = {
    "app": "dashboard",
    "pages.map_shell_concept": "dashboard",
    "services.tile_server": "tiles",
    "components.data.data_store_utils": "data",
    "components.data.snowflake_utils": "data",
}
_SERVER_EVENTS = {
    "gunicorn": (
        ("Starting gunicorn", "starting"),
        ("Listening at:", "listening"),
        ("Booting worker", "worker_started"),
        ("Worker exiting", "worker_exited"),
        ("Invalid request", "invalid_request"),
        ("Error handling", "request_failed"),
        ("WORKER TIMEOUT", "worker_timeout"),
        ("Exception in worker process", "worker_failed"),
        ("Shutting down", "stopping"),
    ),
    "uvicorn": (
        ("Started server process", "worker_started"),
        ("Application startup complete", "ready"),
        ("Application startup failed", "startup_failed"),
        ("Uvicorn running", "listening"),
        ("Invalid HTTP request", "invalid_request"),
        ("Exception in ASGI application", "request_failed"),
        ("Shutting down", "stopping"),
        ("Finished server process", "worker_exited"),
    ),
}
_NGINX_PREFIX = re.compile(
    rb"(?:nginx: |[0-9/]{10} [0-9:]{8} )\[(emerg|alert|crit|error|warn)\] "
    rb"(?:[0-9]+#[0-9]+: (?:\*[0-9]+ )?)?"
)
_NGINX_SEVERITY = {
    b"emerg": "CRITICAL", b"alert": "CRITICAL", b"crit": "CRITICAL",
    b"error": "ERROR", b"warn": "WARNING",
}
_NGINX_EVENTS = (
    (b"connect() failed", "upstream_connect_failed"),
    (b"upstream prematurely closed connection", "upstream_closed"),
    (b"upstream timed out", "upstream_timeout"),
    (b"upstream sent invalid", "upstream_response_invalid"),
    (b"no live upstreams", "upstream_unavailable"),
)


class ConsoleHandler(logging.FileHandler):
    """Structured records bypass the private pipes for native stdout/stderr."""

    def __init__(self):
        super().__init__(os.environ["ORIGIN_LOG_CONSOLE"], encoding="utf-8")


class OriginFormatter(logging.Formatter):
    def format(self, record):
        # Do not call Formatter.format: even without %(message)s it appends traceback text.
        severity = _LEVELS[min(max(record.levelno // 10, 1), 5) - 1]
        if record.name == "gunicorn.access":
            # Gunicorn supplies only its status and elapsed-time atoms in this format.
            # Refuse any other template, values, or extra fields.
            if record.msg == "%(s)s %(L)s":
                access = _ACCESS.fullmatch(record.getMessage())
                if access:
                    status, duration = access.groups()
                    severity = _LEVELS[3 if status[0] == "5" else 2 if status[0] == "4" else 1]
                    return f"component=gunicorn severity={severity} event=request status={status} duration_s={duration}"
            return "component=gunicorn severity=WARNING event=unexpected_access_record"

        server = record.name.split(".", 1)[0]
        default_event = "exception" if record.exc_info else "diagnostic"
        if server in _SERVER_EVENTS:
            event = default_event
            if isinstance(record.msg, str):
                for prefix, label in _SERVER_EVENTS[server]:
                    if record.msg.startswith(prefix):
                        event = label
                        break
            return f"component={server} severity={severity} event={event}"

        component = _COMPONENTS.get(record.name, "dependency")
        # A source line locates known application diagnostics without exposing arguments.
        line = f" line={record.lineno}" if component != "dependency" else ""
        return f"component={component} severity={severity} event={default_event}{line}"


def relay_native_output(component):
    """Drain bounded chunks from a pipe, retaining only severity and fixed event labels."""
    stream = sys.stdin.buffer
    while chunk := stream.readline(4096):
        severity, event = "WARNING", "native_output"
        if component == "nginx" and (match := _NGINX_PREFIX.match(chunk)):
            severity = _NGINX_SEVERITY[match[1]]
            for prefix, label in _NGINX_EVENTS:
                if chunk.startswith(prefix, match.end()):
                    event = label
                    break
        print(f"component={component} severity={severity} event={event}", flush=True)
        # Native writes may contain newlines, but a long line is still only one event.
        while len(chunk) == 4096 and not chunk.endswith(b"\n"):
            chunk = stream.readline(4096)


if __name__ == "__main__":
    relay_native_output(sys.argv[1])
