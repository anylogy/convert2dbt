#!/usr/bin/env bash
# Install odi2dbt completely offline (zero internet access) from a verified wheelhouse.
#
# Every file is checked against SHA256SUMS first. Dependencies install with
# --require-hashes from requirements.lock.txt; the odi2dbt wheel is covered by SHA256SUMS.
# Usage: scripts/install_offline.sh [<wheel dir> [<venv dir>]]
#   INSTALL_DEV=1      also install offline pytest & ruff from vendor/wheels/dev/
#   INSTALL_RUNTIME=1  also install the runtime stack (dbt-core, dbt-duckdb, dbt-oracle, Airflow,
#                      Cosmos, python-oracledb) from vendor/wheels/runtime/, pinned and
#                      hash-checked by requirements-runtime.lock.txt
#   RUNTIME_ONLY=1     install only the runtime stack into the existing venv <venv dir>
set -euo pipefail

SKILL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WHEEL_DIR="${1:-${SKILL_DIR}/vendor/wheels}"
VENV_DIR="${2:-${SKILL_DIR}/.venv}"
UV_BIN="${UV_BIN:-$(command -v uv || echo "${HOME}/.local/bin/uv")}"
INSTALL_DEV="${INSTALL_DEV:-0}"
INSTALL_RUNTIME="${INSTALL_RUNTIME:-0}"
RUNTIME_ONLY="${RUNTIME_ONLY:-0}"
RUNTIME_LOCK="${SKILL_DIR}/requirements-runtime.lock.txt"

die() { echo "error: $*" >&2; exit 1; }

[[ -d "${WHEEL_DIR}" ]] || die "offline wheelhouse not found at ${WHEEL_DIR}"
for f in SHA256SUMS requirements.lock.txt PYTHON_VERSION; do
  [[ -f "${WHEEL_DIR}/${f}" ]] || die "${WHEEL_DIR}/${f} is missing; rebuild with build_offline_wheelhouse.sh"
done

verify_dir() {
  local dir="$1" unlisted
  [[ -f "${dir}/SHA256SUMS" ]] || die "${dir} has wheels but no SHA256SUMS: do not install"
  (cd "${dir}" && sha256sum --check --strict --quiet SHA256SUMS) \
    || die "checksum mismatch in ${dir}: do not install"
  unlisted="$(cd "${dir}" && find . -maxdepth 1 -type f -name '*.whl' | sed 's|^\./||' \
    | LC_ALL=C sort | comm -23 - <(awk '{sub(/^\*/, "", $2); print $2}' SHA256SUMS | LC_ALL=C sort))"
  [[ -z "${unlisted}" ]] || die "wheels in ${dir} not listed in its SHA256SUMS: ${unlisted}"
}

echo "Verifying wheelhouse checksums..."
verify_dir "${WHEEL_DIR}"
while IFS= read -r sub; do
  echo "Verifying ${sub#"${WHEEL_DIR}"/} checksums..."
  verify_dir "${sub}"
done < <(find "${WHEEL_DIR}" -mindepth 1 -maxdepth 1 -type d | LC_ALL=C sort)
if find "${WHEEL_DIR}" -mindepth 3 -type f -name '*.whl' | grep -q .; then
  die "wheels nested deeper than one subdirectory of ${WHEEL_DIR} are not verified: remove them"
fi

PYTHON_VERSION="$(tr -d '[:space:]' < "${WHEEL_DIR}/PYTHON_VERSION")"

install_runtime() {
  local dir="${WHEEL_DIR}/runtime" whl name version
  local -a built=()
  [[ -f "${dir}/SHA256SUMS" ]] \
    || die "${dir} is missing; build it on a connected host with scripts/build_offline_wheelhouse.sh"
  [[ -f "${RUNTIME_LOCK}" ]] || die "${RUNTIME_LOCK} is missing"
  cmp -s "${RUNTIME_LOCK}" "${dir}/requirements-runtime.lock.txt" \
    || die "${dir} was built from other pins than ${RUNTIME_LOCK}: rebuild it"
  # Wheels the build host built from hash-checked sdists are covered by runtime/SHA256SUMS,
  # like the odi2dbt wheel. Install them first; the locked install then finds them satisfied.
  if [[ -f "${dir}/built-from-sdist.txt" ]]; then
    while IFS= read -r whl; do
      [[ -n "${whl}" ]] || continue
      [[ "${whl}" =~ ^([A-Za-z0-9_.]+)-([^-]+)-.+\.whl$ && -f "${dir}/${whl}" ]] \
        || die "built-from-sdist.txt names '${whl}', which is not a wheel in ${dir}"
      name="${BASH_REMATCH[1],,}"
      name="${name//[_.]/-}"
      version="${BASH_REMATCH[2]}"
      awk -v pin="${name}==${version}" '$1 == pin { found = 1 } END { exit !found }' "${RUNTIME_LOCK}" \
        || die "${whl} is not pinned as ${name}==${version} in ${RUNTIME_LOCK}"
      built+=("${dir}/${whl}")
    done < "${dir}/built-from-sdist.txt"
  fi
  if (( ${#built[@]} )); then
    "${PIP[@]}" --no-index --no-deps "${built[@]}"
  fi
  "${PIP[@]}" --no-index --find-links "${dir}" --require-hashes -r "${dir}/requirements-runtime.lock.txt"
  [[ -x "${VENV_DIR}/bin/dbt" ]] || die "the runtime install left no ${VENV_DIR}/bin/dbt"
}

if [[ "${RUNTIME_ONLY}" == "1" ]]; then
  [[ -x "${VENV_DIR}/bin/python" ]] || die "RUNTIME_ONLY=1 needs an existing venv at ${VENV_DIR}"
  actual="$("${VENV_DIR}/bin/python" -c 'import sys; print("%d.%d" % sys.version_info[:2])')"
  [[ "${actual}" == "${PYTHON_VERSION}" ]] \
    || die "venv Python is ${actual}, but the wheelhouse is for ${PYTHON_VERSION}"
  if [[ -x "${UV_BIN}" ]]; then
    PIP=("${UV_BIN}" pip install --python "${VENV_DIR}/bin/python" --offline)
  else
    PIP=("${VENV_DIR}/bin/python" -m pip install --disable-pip-version-check)
  fi
  echo "Installing the runtime stack offline into ${VENV_DIR}..."
  install_runtime
  echo "OK: the runtime stack is installed in ${VENV_DIR}."
  exit 0
fi

PKG_VERSION=""
if [[ -f "${SKILL_DIR}/pyproject.toml" ]]; then
  PKG_VERSION="$(awk -F'"' '/^\[project\]/{in_proj=1; next} /^\[/{in_proj=0} in_proj && /^version[[:space:]]*=/{print $2; exit}' "${SKILL_DIR}/pyproject.toml")"
fi
shopt -s nullglob
all_app_wheels=("${WHEEL_DIR}/odi2dbt-"*.whl)
if [[ -n "${PKG_VERSION}" ]]; then
  app_wheels=("${WHEEL_DIR}/odi2dbt-${PKG_VERSION}-"*.whl)
else
  app_wheels=("${all_app_wheels[@]}")
fi
shopt -u nullglob
[[ "${#all_app_wheels[@]}" -eq 1 ]] \
  || die "expected exactly one odi2dbt-*.whl in ${WHEEL_DIR}, found ${#all_app_wheels[@]}"
[[ "${#app_wheels[@]}" -eq 1 ]] \
  || die "wheel ${all_app_wheels[0]##*/} in ${WHEEL_DIR} does not match pyproject.toml version ${PKG_VERSION}"
APP_WHEEL="${app_wheels[0]}"

if [[ -x "${UV_BIN}" ]]; then
  echo "Installing offline via uv (Python ${PYTHON_VERSION}) into ${VENV_DIR}..."
  "${UV_BIN}" venv --offline --python "${PYTHON_VERSION}" --clear "${VENV_DIR}"
  PIP=("${UV_BIN}" pip install --python "${VENV_DIR}/bin/python" --offline)
else
  PY_BIN="$(command -v "python${PYTHON_VERSION}" || true)"
  [[ -n "${PY_BIN}" ]] || die "python${PYTHON_VERSION} not found; the wheels are built for it"
  echo "Installing offline via ${PY_BIN} -m venv + pip into ${VENV_DIR}..."
  "${PY_BIN}" -m venv --clear "${VENV_DIR}"
  PIP=("${VENV_DIR}/bin/pip" install --disable-pip-version-check)
fi

actual="$("${VENV_DIR}/bin/python" -c 'import sys; print("%d.%d" % sys.version_info[:2])')"
[[ "${actual}" == "${PYTHON_VERSION}" ]] \
  || die "venv Python is ${actual}, but the wheelhouse is for ${PYTHON_VERSION}"

"${PIP[@]}" --no-index --find-links "${WHEEL_DIR}" --require-hashes \
  -r "${WHEEL_DIR}/requirements.lock.txt"
"${PIP[@]}" --no-index --no-deps "${APP_WHEEL}"

if [[ "${INSTALL_DEV}" == "1" ]]; then
  DEV_DIR="${WHEEL_DIR}/dev"
  [[ -f "${DEV_DIR}/SHA256SUMS" ]] || die "${DEV_DIR}/SHA256SUMS missing"
  "${PIP[@]}" --no-index --find-links "${DEV_DIR}" --require-hashes \
    -r "${DEV_DIR}/requirements-dev.lock.txt"
fi

if [[ "${INSTALL_RUNTIME}" == "1" ]]; then
  echo "Installing the runtime stack offline..."
  install_runtime
fi

echo "Verifying offline installation..."
"${VENV_DIR}/bin/odi2dbt" --help >/dev/null
echo "OK: ${VENV_DIR}/bin/odi2dbt is ready for air-gapped execution."
