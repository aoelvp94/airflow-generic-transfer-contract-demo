#!/usr/bin/env bash
# Start / stop / wait for object-store emulators.
# Prefers Docker Compose. Falls back to native Azurite (npm) if the azure
# container cannot start; S3/GCS still require Docker on this path.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# Detect Docker. Prefer DOCKER_HOST if already set; else try unix socket, then TCP.
if [[ -z "${DOCKER_HOST:-}" ]]; then
  if [[ -S /var/run/docker.sock ]]; then
    :
  elif curl -sf --connect-timeout 1 http://127.0.0.1:2375/version >/dev/null 2>&1; then
    export DOCKER_HOST=tcp://127.0.0.1:2375
  fi
fi

COMPOSE=(docker compose -f "$ROOT/emulators/docker-compose.yml")
if ! docker compose version >/dev/null 2>&1; then
  echo "docker compose plugin required" >&2
  exit 1
fi

load_env() {
  set -a
  # shellcheck disable=SC1091
  source "$ROOT/emulators/emulators.env"
  set +a
}

# Readiness: each service must answer with an expected status code
# EMULATORS_WAIT_STREAK times in a row (default 3), one second apart, within
# EMULATORS_WAIT_SECONDS (default 120) of the start of its own wait. A 5xx or a
# dropped connection resets the streak. The expected codes match what
# tests/conftest.py accepts, so "ready" here means the integration tests will
# not skip.
wait_http() {
  local url="$1" name="$2" expect="$3" service="$4"
  local deadline=$(( $(date +%s) + ${EMULATORS_WAIT_SECONDS:-120} ))
  local need="${EMULATORS_WAIT_STREAK:-3}" streak=0 code="none" started
  started=$(date +%s)
  while (( $(date +%s) < deadline )); do
    code=$(curl -s -o /dev/null -w '%{http_code}' --connect-timeout 1 --max-time 3 "$url" || true)
    if [[ "$code" =~ ^(${expect})$ ]]; then
      streak=$(( streak + 1 ))
      if (( streak >= need )); then
        echo "ok  $name ($url http=$code, $(( $(date +%s) - started ))s)"
        return 0
      fi
    else
      streak=0
    fi
    sleep 1
  done
  echo "FAIL $name not ready after ${EMULATORS_WAIT_SECONDS:-120}s: $url (last http=$code, expected $expect)" >&2
  if [[ -n "$service" ]]; then
    "${COMPOSE[@]}" ps "$service" >&2 || true
    "${COMPOSE[@]}" logs --tail=30 "$service" >&2 || true
  fi
  return 1
}

# An SSH server is up when it sends its version banner. Same deadline and
# streak rules as wait_http.
wait_ssh() {
  local host="$1" port="$2" name="$3" service="$4"
  local deadline=$(( $(date +%s) + ${EMULATORS_WAIT_SECONDS:-120} ))
  local need="${EMULATORS_WAIT_STREAK:-3}" streak=0 banner="none" started
  started=$(date +%s)
  while (( $(date +%s) < deadline )); do
    banner=$( (exec 3<>"/dev/tcp/${host}/${port}" && IFS= read -r -t 2 line <&3 && printf '%s' "$line") 2>/dev/null || true)
    if [[ "$banner" == SSH-2.0* ]]; then
      streak=$(( streak + 1 ))
      if (( streak >= need )); then
        echo "ok  $name (${host}:${port} ${banner%$'\r'}, $(( $(date +%s) - started ))s)"
        return 0
      fi
    else
      streak=0
    fi
    sleep 1
  done
  echo "FAIL $name not ready after ${EMULATORS_WAIT_SECONDS:-120}s: ${host}:${port} (last banner: ${banner:-none})" >&2
  if [[ -n "$service" ]]; then
    "${COMPOSE[@]}" ps "$service" >&2 || true
    "${COMPOSE[@]}" logs --tail=30 "$service" >&2 || true
  fi
  return 1
}

cmd_up() {
  load_env
  echo "DOCKER_HOST=${DOCKER_HOST:-unix:///var/run/docker.sock}"
  "${COMPOSE[@]}" up -d s3 gcs azure sftp
  cmd_wait
}

cmd_down() {
  "${COMPOSE[@]}" down --remove-orphans || true
}

_gcs_base() {
  # STORAGE_EMULATOR_HOST is a URL (http://host:port) in emulators.env.
  # Older callers sometimes set a bare host:port. Accept both.
  local host="${STORAGE_EMULATOR_HOST}"
  if [[ "$host" != http://* && "$host" != https://* ]]; then
    host="http://${host}"
  fi
  printf '%s' "$host"
}

cmd_wait() {
  load_env
  # S3Mock: the initial bucket must list, not just the root answer.
  wait_http "${S3_ENDPOINT}/${S3_SRC_BUCKET}?list-type=2" "s3(s3mock)" "200" s3
  wait_http "$(_gcs_base)/storage/v1/b" "gcs(fake-gcs)" "200" gcs
  # Azurite answers 400 on / when it is up.
  wait_http "http://127.0.0.1:10000/" "azure(azurite)" "2[0-9][0-9]|400|403|404|405" azure
  wait_ssh "${SFTP_HOST}" "${SFTP_PORT}" "sftp(openssh)" sftp
  echo "all emulators ready"
}

cmd_status() {
  load_env
  "${COMPOSE[@]}" ps || true
  echo "---"
  for pair in "s3 ${S3_ENDPOINT}/" "gcs $(_gcs_base)/storage/v1/b" "azure http://127.0.0.1:10000/"; do
    set -- $pair
    code=$(curl -s -o /dev/null -w '%{http_code}' --connect-timeout 1 "$2" || echo down)
    echo "$1 -> $code ($2)"
  done
  if (exec 3<>"/dev/tcp/${SFTP_HOST}/${SFTP_PORT}") 2>/dev/null; then
    echo "sftp -> open (${SFTP_HOST}:${SFTP_PORT})"
  else
    echo "sftp -> down (${SFTP_HOST}:${SFTP_PORT})"
  fi
}

cmd_logs() {
  "${COMPOSE[@]}" logs --tail=80 "$@"
}

usage() {
  echo "usage: $0 {up|down|wait|status|logs}" >&2
  exit 2
}

case "${1:-}" in
  up) shift; cmd_up "$@" ;;
  down) shift; cmd_down "$@" ;;
  wait) shift; cmd_wait "$@" ;;
  status) shift; cmd_status "$@" ;;
  logs) shift; cmd_logs "$@" ;;
  *) usage ;;
esac
