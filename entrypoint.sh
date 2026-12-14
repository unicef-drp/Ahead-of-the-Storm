#!/bin/bash
# entrypoint.sh orchestrates three processes inside the SPCS container:
#
#   nginx        0.0.0.0:8000  (public: proxy + tile cache)
#     └─► Dash   127.0.0.1:8050  (gunicorn, 1 worker, 8 threads)
#     └─► Tiles  127.0.0.1:8001  (uvicorn, 1 async worker)
#
# Horizontal scaling is handled by the SPCS compute pool (more container
# instances), not more workers per container. One process per service avoids
# snowflake-connector fork-safety issues and lets threads share the LRU cache.
#
# nginx provides:
#   - Tile response caching (4h for 200 responses, matching tile_server _TILE_TTL;
#     1m for empty 204 tiles; cross-request, survives Dash restarts)
#   - Single public port (8000) for both Dash and tile endpoints
#   - proxy_cache_lock: one upstream render per cache miss, no thundering herd

set -e

PORT=${PORT:-8000}
DASH_PORT=${DASH_PORT:-8050}
TILE_PORT=${TILE_PORT:-8001}

# ── jemalloc ──────────────────────────────────────────────────────────────────
# glibc's own arena allocator does not shrink or share free space across
# arenas/threads once fragmented under this app's load/evict churn
# (see components/data/snowflake_utils.py's own _malloc_trim docstring).
# jemalloc measurably reduces that growth (11-16%). Found via ldconfig
# rather than a hardcoded path, since the library path differs by
# architecture and Debian release; a missing/renamed library fails open
# (plain glibc) rather than crashing the container at startup. Scoped to
# the two Python processes only, not nginx, whose allocation pattern is
# unrelated to this fragmentation.
JEMALLOC_PATH=$(ldconfig -p 2>/dev/null | grep -o '/[^ ]*libjemalloc\.so\.2' | head -1 || true)
if [ -n "${JEMALLOC_PATH}" ]; then
    echo "component=entrypoint severity=INFO event=jemalloc_enabled"
else
    echo "component=entrypoint severity=WARNING event=jemalloc_unavailable" >&2
fi

# Native stderr (and Python stdout outside the configured logger) can carry
# request data. These private FIFOs transport it in memory only. The Python
# logging handler writes its already-projected records directly to our console.
mkdir -p /var/cache/nginx/aots_tiles /run/nginx
LOG_CONFIG=/app/origin_logging.json
export ORIGIN_LOG_CONSOLE="/proc/$$/fd/1"
if [ ! -r "${LOG_CONFIG}" ]; then
    echo "component=entrypoint severity=ERROR event=log_config_unavailable" >&2
    exit 1
fi
LOG_PIPES=$(mktemp -d /run/nginx/origin.XXXXXX)
service_pids=()
logger_pids=()
components=(nginx uvicorn gunicorn)
lost_consumer=

cleanup() {
    # Startup may be interrupted between launching a FIFO reader and its writer.
    if ((${#logger_pids[@]} > ${#service_pids[@]})); then
        kill "${logger_pids[-1]}" 2>/dev/null || true
    fi
    if ((${#service_pids[@]})); then
        kill "${service_pids[@]}" 2>/dev/null || true
        if [ -z "${lost_consumer}" ]; then
            wait "${service_pids[@]}" 2>/dev/null || true
        fi
    fi
    # A collector drains its pipe and exits once its service has stopped.
    if [ -z "${lost_consumer}" ] && ((${#logger_pids[@]})); then
        wait "${logger_pids[@]}" 2>/dev/null || true
    fi
    rm -f "${LOG_PIPES}"/{nginx,uvicorn,gunicorn}
    rmdir "${LOG_PIPES}"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

start_log_consumer() {
    python3 /app/origin_logging.py "$1" < "${LOG_PIPES}/$1" >&2 &
    logger_pids+=("$!")
}
mkfifo "${LOG_PIPES}"/{nginx,uvicorn,gunicorn}

check_log_consumers() {
    local index
    for index in "${!logger_pids[@]}"; do
        if ! kill -0 "${logger_pids[index]}" 2>/dev/null; then
            # Do not let a stuck backend delay container exit after losing its logs.
            lost_consumer=true
            echo "component=entrypoint severity=ERROR event=log_consumer_exited source=${components[index]}" >&2
            exit 1
        fi
    done
}

# ── 1. nginx ──────────────────────────────────────────────────────────────────
# Inject runtime ports into the nginx config
sed -e "s/__NGINX_PORT__/${PORT}/g" \
    -e "s/__DASH_PORT__/${DASH_PORT}/g" \
    -e "s/__TILE_PORT__/${TILE_PORT}/g" \
    /app/nginx.spcs.conf > /tmp/nginx.conf

start_log_consumer nginx
nginx -e stderr -g 'daemon off;' -c /tmp/nginx.conf 2> "${LOG_PIPES}/nginx" &
service_pids+=("$!")

# ── 2. Tile server ────────────────────────────────────────────────────────────
start_log_consumer uvicorn
LD_PRELOAD="${JEMALLOC_PATH}" uvicorn services.tile_server:app \
    --host 127.0.0.1 \
    --port "${TILE_PORT}" \
    --workers "${TILE_WORKERS:-1}" \
    --log-config "${LOG_CONFIG}" \
    --log-level info \
    --no-access-log \
    > "${LOG_PIPES}/uvicorn" 2>&1 &
service_pids+=("$!")

# Wait for tile server: exit hard if it never becomes healthy
for i in $(seq 1 30); do
    if ! kill -0 "${service_pids[@]}" 2>/dev/null; then
        echo "component=entrypoint severity=ERROR event=origin_startup_failed" >&2
        exit 1
    fi
    check_log_consumers
    if curl --max-time 1 -sf "http://127.0.0.1:${TILE_PORT}/health" > /dev/null 2>&1; then
        echo "component=entrypoint severity=INFO event=tiles_ready"
        break
    fi
    if [ "$i" -eq 30 ]; then
        echo "component=entrypoint severity=ERROR event=tiles_health_timeout" >&2
        exit 1
    fi
    sleep 1
done

# ── 3. Dash app ──────────────────────────────────────────────────────────────
# nginx is always in front of us here (step 1, both under SPCS and Azure Web
# App for Containers: same image, same entrypoint.sh). Tell the app so it
# serves browser-facing tile URLs relative/same-origin instead of an absolute
# http://localhost:8001 that would resolve against the viewer's own machine.
# See components/config.py's BEHIND_REVERSE_PROXY for the full rationale.
export BEHIND_REVERSE_PROXY=true
export LD_PRELOAD="${JEMALLOC_PATH}"
start_log_consumer gunicorn
gunicorn \
    --bind "127.0.0.1:${DASH_PORT}" \
    --workers 1 \
    --worker-class gthread \
    --threads 8 \
    --timeout 300 \
    --keep-alive 5 \
    --access-logfile - \
    --access-logformat '%(s)s %(L)s' \
    --log-config-json "${LOG_CONFIG}" \
    --error-logfile - \
    --log-level info \
    app:server > "${LOG_PIPES}/gunicorn" 2>&1 &
DASH_PID=$!
service_pids+=("${DASH_PID}")

# Poll all children, including those that may have already exited before
# reaching this point. Bash wait -n can skip jobs that are already reaped.
while :; do
    if ! kill -0 "${DASH_PID}" 2>/dev/null; then
        wait "${DASH_PID}"
        exit
    fi
    for index in 0 1; do
        if ! kill -0 "${service_pids[index]}" 2>/dev/null; then
            echo "component=entrypoint severity=ERROR event=origin_service_exited source=${components[index]}" >&2
            exit 1
        fi
    done
    check_log_consumers
    sleep 1
done
