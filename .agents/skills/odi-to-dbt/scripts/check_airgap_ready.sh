#!/usr/bin/env bash
# Preflight verification script for air-gapped corporate deployment of odi2dbt.
# Usage: scripts/check_airgap_ready.sh [<venv-bin-dir>]
#   DBT_EXECUTABLE    dbt-core v1 (>= 1.8) to check when it is not <venv-bin-dir>/dbt or on PATH
#   CHECK_LIVE_LLM=1  probe /v1/models on $LLM_API_BASE_URL over TLS
set -euo pipefail

SKILL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV_BIN="${1:-${SKILL_DIR}/.venv/bin}"

echo "=== [1/5] Verifying offline wheelhouse SHA256SUMS ==="
WHEEL_DIR="${SKILL_DIR}/vendor/wheels"
verify_wheel_dir() {
  local dir="$1" label="$2" unlisted
  [[ -d "${dir}" ]] || { echo "FAIL: missing ${label}" >&2; exit 1; }
  [[ ! -e "${dir}/.gitignore" ]] || { echo "FAIL: stray ${label}/.gitignore found; remove it" >&2; exit 1; }
  [[ -f "${dir}/SHA256SUMS" ]] || { echo "FAIL: missing ${label}/SHA256SUMS" >&2; exit 1; }
  (cd "${dir}" && sha256sum --check --strict --quiet SHA256SUMS) \
    || { echo "FAIL: checksum mismatch in ${label}/SHA256SUMS" >&2; exit 1; }
  unlisted="$(cd "${dir}" && find . -maxdepth 1 -type f -name '*.whl' | sed 's|^\./||' \
    | LC_ALL=C sort | comm -23 - <(awk '{sub(/^\*/, "", $2); print $2}' SHA256SUMS | LC_ALL=C sort))"
  [[ -z "${unlisted}" ]] \
    || { echo "FAIL: unlisted wheel(s) in ${label}: ${unlisted}" >&2; exit 1; }
  echo "OK: ${label}/SHA256SUMS verified (no unlisted wheels)."
}

verify_wheel_dir "${WHEEL_DIR}" "vendor/wheels"
while IFS= read -r sub; do
  verify_wheel_dir "${sub}" "vendor/wheels/$(basename "${sub}")"
done < <(find "${WHEEL_DIR}" -mindepth 1 -maxdepth 1 -type d | LC_ALL=C sort)
if find "${WHEEL_DIR}" -mindepth 3 -type f -name '*.whl' | grep -q .; then
  echo "FAIL: wheels nested deeper than one subdirectory of vendor/wheels are not verified" >&2
  exit 1
fi

echo "=== [2/5] Verifying vendored local dbt packages ==="
for pkg in dbt_utils audit_helper audit_helper_ext; do
  [[ -d "${SKILL_DIR}/vendor/dbt_packages/${pkg}" ]] || { echo "MISSING: vendor/dbt_packages/${pkg}" >&2; exit 1; }
done
[[ -f "${SKILL_DIR}/vendor/dbt_packages/SHA256SUMS" ]] \
  || { echo "MISSING: vendor/dbt_packages/SHA256SUMS" >&2; exit 1; }
(cd "${SKILL_DIR}/vendor/dbt_packages" && sha256sum --check --strict --quiet SHA256SUMS) \
  || { echo "FAIL: vendor/dbt_packages checksum mismatch" >&2; exit 1; }
unlisted="$(cd "${SKILL_DIR}/vendor/dbt_packages" && find . -type f ! -name SHA256SUMS | sed 's|^\./||' \
  | LC_ALL=C sort | comm -23 - <(awk '{sub(/^\*/, "", $2); print $2}' SHA256SUMS | LC_ALL=C sort))"
[[ -z "${unlisted}" ]] || { echo "FAIL: files not listed in vendor/dbt_packages/SHA256SUMS: ${unlisted}" >&2; exit 1; }
echo "OK: dbt_utils, audit_helper, audit_helper_ext present and match SHA256SUMS."

echo "=== [3/5] Verifying the runtime stack (dbt-core v1, dbt-duckdb, dbt-oracle, python-oracledb) ==="
fail() { echo "FAIL: $*" >&2; exit 1; }
export DO_NOT_TRACK=1 DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_VERSION_CHECK=false DBT_DISABLE_VERSION_CHECK=true
RUNTIME_LOCK="${SKILL_DIR}/requirements-runtime.lock.txt"
INSTALL_HINT="install the runtime stack: INSTALL_RUNTIME=1 scripts/install_offline.sh"
[[ -f "${RUNTIME_LOCK}" ]] || fail "missing requirements-runtime.lock.txt"
pinned() { awk -v pin="$1==" 'index($1, pin) == 1 { print substr($1, length(pin) + 1); exit }' "${RUNTIME_LOCK}"; }
check_pin() {
  local pin
  pin="$(pinned "$1")"
  if [[ "$2" == "${pin}" ]]; then
    echo "OK: $1 $2."
  else
    echo "WARN: $1 $2 is not the pinned ${pin:-?} of requirements-runtime.lock.txt (the version CI tests)."
  fi
}
DBT_BIN=""
for cand in "${DBT_EXECUTABLE:-}" "${VENV_BIN}/dbt" "$(command -v dbt || true)" "${HOME}/.local/bin/dbt"; do
  if [[ -n "${cand}" && -f "${cand}" && -x "${cand}" ]]; then
    DBT_BIN="${cand}"
    break
  fi
done
[[ -n "${DBT_BIN}" ]] || fail "dbt not found (${INSTALL_HINT}, or set DBT_EXECUTABLE)"
# `dbt --version` always asks pypi.org for the latest release; a dead local proxy keeps it offline.
dead_proxy="http://127.0.0.1:9"
dbt_version="$(HTTP_PROXY="${dead_proxy}" HTTPS_PROXY="${dead_proxy}" ALL_PROXY="${dead_proxy}" \
  http_proxy="${dead_proxy}" https_proxy="${dead_proxy}" all_proxy="${dead_proxy}" NO_PROXY= no_proxy= \
  timeout 60 "${DBT_BIN}" --version 2>&1 | sed 's/\x1b\[[0-9;]*m//g' || true)"
dbt_semver="$(sed -nE 's/.*installed:[[:space:]]*([0-9]+\.[0-9]+\.[0-9]+).*/\1/p' <<<"${dbt_version}" | head -n 1)"
[[ -n "${dbt_semver}" ]] \
  || dbt_semver="$(grep -oE '\b[0-9]+\.[0-9]+\.[0-9]+\b' <<<"${dbt_version}" | head -n 1 || true)"
dbt_major="$(cut -d. -f1 <<<"${dbt_semver}")"
dbt_minor="$(cut -d. -f2 <<<"${dbt_semver}")"
[[ "${dbt_major}" == "1" && -n "${dbt_minor}" && "${dbt_minor}" -ge 8 ]] \
  || fail "${DBT_BIN} reports '${dbt_semver:-no version}'; dbt-core v1 (>= 1.8) is required"
echo "OK: ${DBT_BIN}."
check_pin dbt-core "${dbt_semver}"
for adapter in duckdb oracle; do
  adapter_version="$(sed -nE "s/^[[:space:]]*- ${adapter}:[[:space:]]*([0-9]+\.[0-9]+\.[0-9]+).*/\1/p" <<<"${dbt_version}" | head -n 1)"
  [[ -n "${adapter_version}" ]] || fail "${DBT_BIN} has no dbt-${adapter} adapter (${INSTALL_HINT})"
  check_pin "dbt-${adapter}" "${adapter_version}"
done
oracledb_version="$("${VENV_BIN}/python" -c 'import oracledb; print(oracledb.__version__)' 2>/dev/null)" \
  || fail "python-oracledb is not installed in ${VENV_BIN}/python, so reconcile --engine oracle is NOT_RUN (${INSTALL_HINT})"
check_pin oracledb "${oracledb_version}"

echo "=== [4/5] Verifying odi2dbt CLI & fail-closed zero-egress guard ==="
"${VENV_BIN}/odi2dbt" --help >/dev/null
"${VENV_BIN}/python" - <<'PY'
from odi2dbt.convert.egress_guard import EgressBlockedError, redact_url, validate_egress_url
import os

for bad in ("https://api.openai.com/v1", "http://llm-gateway.example.internal/v1", "https://169.254.169.254/latest"):
    try:
        validate_egress_url(bad)
        raise SystemExit(f"SECURITY FAILURE: {bad} was not blocked!")
    except EgressBlockedError:
        pass

base_url = os.environ.get("LLM_API_BASE_URL", "")
if base_url:
    validate_egress_url(base_url)
    print(f"OK: LLM_API_BASE_URL '{redact_url(base_url)}' passed fail-closed allowlist.")
else:
    print("INFO: LLM_API_BASE_URL not set; deterministic mode ready (source .env.airgap for hybrid mode).")
PY

echo "=== [5/5] Checking optional LLM gateway TLS connectivity ==="
if [[ -n "${LLM_API_BASE_URL:-}" && "${CHECK_LIVE_LLM:-0}" == "1" ]]; then
  "${VENV_BIN}/python" - <<'PY'
import os, ssl, openai
from odi2dbt.convert.egress_guard import redact_url, validate_egress_url
base_url = os.environ["LLM_API_BASE_URL"]
api_key = os.environ.get("LLM_API_KEY", "")
ca_bundle = os.environ.get("LLM_CA_BUNDLE")
http_client = None
if ca_bundle:
    http_client = openai.DefaultHttpxClient(verify=ssl.create_default_context(cafile=ca_bundle), timeout=15.0)
validate_egress_url(base_url)
client = openai.OpenAI(base_url=base_url, api_key=api_key, timeout=15.0, max_retries=0, http_client=http_client)
models = client.models.list()
print(f"OK: Connected to {redact_url(base_url)} ({len(models.data)} model(s) visible).")
PY
else
  echo "SKIP: Set CHECK_LIVE_LLM=1 and source .env.airgap to probe live /v1/models on the LLM gateway."
fi

echo "ALL AIR-GAP PREFLIGHT CHECKS PASSED!"
