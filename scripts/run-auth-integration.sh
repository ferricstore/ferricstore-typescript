#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
binary="$("${script_dir}/ensure-ferricstore2.sh")"
password="${FERRICSTORE_AUTH_PASSWORD:-ts-sdk-integration-secret}"
work_dir="$(mktemp -d "${TMPDIR:-/tmp}/ferricstore-typescript-auth-integration.XXXXXX")"
server_pid=""

cleanup() {
  status=$?
  if [ "$status" -ne 0 ] && [ -f "${work_dir}/server.log" ]; then
    cat "${work_dir}/server.log" >&2 || true
  fi
  if [ -n "${server_pid}" ]; then
    kill "${server_pid}" >/dev/null 2>&1 || true
    wait "${server_pid}" >/dev/null 2>&1 || true
  fi
  rm -rf "${work_dir}"
}
trap cleanup EXIT

"${binary}" \
  --data-dir "${work_dir}/data" \
  --host 127.0.0.1 \
  --port 0 \
  --client-clock true \
  >"${work_dir}/server.log" 2>&1 &
server_pid=$!

port=""
for _ in $(seq 1 120); do
  if ! kill -0 "${server_pid}" >/dev/null 2>&1; then
    echo "ferricstore2 exited before becoming ready" >&2
    exit 1
  fi
  if [ -f "${work_dir}/server.log" ]; then
    port="$(sed -n 's/^READY port=\([0-9][0-9]*\).*/\1/p' "${work_dir}/server.log" | head -n 1)"
    if [ -n "${port}" ]; then
      break
    fi
  fi
  sleep 0.1
done

if [ -z "${port}" ]; then
  echo "ferricstore2 native listener did not become ready" >&2
  exit 1
fi

FERRICSTORE_HOST=127.0.0.1 FERRICSTORE_PORT="${port}" node "${script_dir}/wait-for-ferricstore.mjs"

FERRICSTORE_AUTH_BOOTSTRAP_URL="ferric://127.0.0.1:${port}" \
  FERRICSTORE_AUTH_PASSWORD="${password}" \
  node "${script_dir}/bootstrap-integration-auth.mjs"

FERRICSTORE_AUTH_PASSWORD="${password}" \
  FERRICSTORE_AUTH_URL="ferric://default:${password}@127.0.0.1:${port}" \
  npm run test:integration:deployment
