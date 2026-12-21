#!/usr/bin/env bash
set -euo pipefail

SKILL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
UV_BIN="${UV_BIN:-$(command -v uv || echo "${HOME}/.local/bin/uv")}"

die() { echo "error: $*" >&2; exit 1; }

[[ "$(uname -sm)" == "Linux x86_64" ]] \
  || die "run this on Linux x86_64: environment markers resolve for the host platform"
[[ -x "${UV_BIN}" ]] || die "uv not found (set UV_BIN)"

name_re='[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?'
ver_re='([0-9]+!)?[0-9]+(\.[0-9]+)*((a|b|rc)[0-9]+)?(\.post[0-9]+)?(\.dev[0-9]+)?'
ver_re+='(\+[A-Za-z0-9]+(\.[A-Za-z0-9]+)*)?'
spec_re="^${name_re}==${ver_re}$"
upgrade_args=()
for spec in "$@"; do
  [[ "${spec}" =~ ${spec_re} ]] || die "expected name==version, got '${spec}'"
  upgrade_args+=(--upgrade-package "${spec}")
done

PYTHON_VERSION="$(tr -d '[:space:]' < "${SKILL_DIR}/vendor/wheels/PYTHON_VERSION")"

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT
cp "${SKILL_DIR}/requirements-runtime.in" "${work}/requirements-runtime.in"
if (( ${#upgrade_args[@]} > 0 )); then
  [[ -f "${SKILL_DIR}/requirements-runtime.lock.txt" ]] \
    || die "${SKILL_DIR}/requirements-runtime.lock.txt is missing"
  cp "${SKILL_DIR}/requirements-runtime.lock.txt" "${work}/requirements-runtime.lock.txt"
fi
(
  cd "${SKILL_DIR}"
  "${UV_BIN}" export --frozen --no-emit-project --no-header --no-hashes
) > "${work}/uv-lock-constraints.txt"

# Relative input names keep the "# via" annotations free of temporary paths.
(
  cd "${work}"
  "${UV_BIN}" pip compile requirements-runtime.in \
    --constraint uv-lock-constraints.txt \
    --generate-hashes \
    --python-version "${PYTHON_VERSION}" \
    --custom-compile-command "scripts/lock_runtime_requirements.sh" \
    --output-file requirements-runtime.lock.txt \
    --quiet \
    ${upgrade_args[@]+"${upgrade_args[@]}"}
)
mv "${work}/requirements-runtime.lock.txt" "${SKILL_DIR}/requirements-runtime.lock.txt"
echo "Wrote ${SKILL_DIR}/requirements-runtime.lock.txt"
