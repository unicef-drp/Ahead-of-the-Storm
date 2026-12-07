"""Gunicorn access and request-target error logging policy for both launchers."""

import sys

from gunicorn.glogging import Logger


def _route_family(path):
    if path == "/":
        return "dashboard"
    if path and path.startswith("/_dash-"):
        return "dash"
    if path and path.startswith(("/assets/", "/map-static/")):
        return "asset"
    return "other"


class RequestPrivacyLogger(Logger):
    def atoms(self, resp, req, environ, request_time):
        method = environ.get("REQUEST_METHOD")
        status = resp.status
        return {
            "t": self.now(),
            "m": method if method in {"GET", "HEAD", "POST", "OPTIONS"} else "other",
            "U": _route_family(environ.get("PATH_INFO")),
            "s": status.split(None, 1)[0] if isinstance(status, str) else status,
            "B": getattr(resp, "sent", None),
            "D": request_time.seconds * 1_000_000 + request_time.microseconds,
        }

    def exception(self, msg, *args, **kwargs):
        if msg.startswith("Error handling request"):
            exc_type = sys.exc_info()[0]
            if exc_type is not None:
                self.error("Error handling request (exception=%s)", exc_type.__name__)
            else:
                self.error("Error handling request")
            return
        super().exception(msg, *args, **kwargs)

    def warning(self, msg, *args, **kwargs):
        if isinstance(msg, str) and msg.startswith("Invalid request from ip="):
            # Gunicorn includes raw data for multiple parse failures, not only
            # malformed targets: header names, methods, and versions as well.
            msg = "Invalid HTTP request (request details omitted)"
            args = ()
        super().warning(msg, *args, **kwargs)


logger_class = RequestPrivacyLogger
# U is our bounded route family, not Gunicorn's raw path atom.
access_log_format = '%(t)s "%(m)s %(U)s" %(s)s %(B)s duration_us=%(D)s'
