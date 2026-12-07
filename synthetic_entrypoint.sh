#!/usr/bin/env bash
set -euo pipefail
umask 077
if ((BASH_VERSINFO[0] < 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] < 4))); then
    echo 'The synthetic launcher requires Bash 4.4 or newer.' >&2
    exit 1
fi
if ! command -v nginx >/dev/null; then
    echo 'The synthetic launcher requires nginx on PATH.' >&2
    exit 1
fi
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

# Validate the read-only mount before starting any listener. Only bcrypt
# records are accepted, not nginx's legacy or plaintext password schemes.
if ! python - <<'PY'
from pathlib import Path
import re
import sys

path = Path("/run/secrets/aots/dashboard-auth")
record = re.compile(rb"[A-Za-z0-9_.@-]{1,128}:\$2[by]\$1[0-2]\$[./A-Za-z0-9]{53}")
try:
    entries = path.read_bytes().removesuffix(b"\n").split(b"\n") if path.is_file() else []
except OSError:
    sys.exit(1)
sys.exit(not entries or not all(record.fullmatch(entry) for entry in entries))
PY
then
    echo 'Synthetic dashboard requires a readable bcrypt htpasswd file at /run/secrets/aots/dashboard-auth.' >&2
    exit 1
fi

runtime_dir=$(mktemp -d /tmp/aots-nginx.XXXXXXXX)
echo "Request-bearing nginx diagnostics (local only): ${runtime_dir}/error.log" >&2

# One origin port; native parser/upstream errors remain request-bearing in a
# private ephemeral file. Structured access outcomes remain on stdout.
# Pass -e as well so nginx startup errors use the same private sink.
pids=()
stop_children() {
    if ((${#pids[@]})); then
        kill -TERM "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
}
trap stop_children EXIT

: > "${runtime_dir}/access.log"
tail -n +1 -f "${runtime_dir}/access.log" &
pids+=("$!")
trap 'exit 143' TERM
trap 'exit 130' INT

python -m gunicorn --config gunicorn_request_logging.py --bind 127.0.0.1:8050 \
    --worker-class gthread --workers 1 --threads 4 --error-logfile - synthetic_dashboard:server &
pids+=("$!")
python -m uvicorn services.synthetic_tiles:app --host 127.0.0.1 --port 8001 \
    --no-access-log --no-proxy-headers --ws none &
pids+=("$!")
nginx -p "${runtime_dir}/" -c "${PWD}/nginx.synthetic.conf" \
    -e "${runtime_dir}/error.log" -g 'daemon off;' 2>> "${runtime_dir}/error.log" &
pids+=("$!")

# Treat even a nominal child exit as a failure (origin readiness is lost).
if wait -n; then
    echo 'Synthetic dashboard service exited unexpectedly' >&2
    exit 1
else
    status=$?
    echo "Synthetic dashboard service failed (exit=$status)" >&2
    exit "$status"
fi
