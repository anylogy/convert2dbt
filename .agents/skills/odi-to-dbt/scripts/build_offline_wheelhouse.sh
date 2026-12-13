#!/usr/bin/env bash
# Build a self-contained, hash-pinned offline Python wheelhouse for air-gapped deployment of odi2dbt.
#
# Output (in WHEEL_DIR):
#   *.whl                     runtime wheels for PYTHON_VERSION (CPython, manylinux x86_64)
#   requirements.lock.txt     pinned runtime requirements with sha256 hashes (from uv.lock)
#   PYTHON_VERSION            the CPython minor version the wheels were built for
#   SHA256SUMS                sha256 of every file above, checked by install_offline.sh
#   dev/*.whl                 optional offline test/lint wheels (pytest, ruff) with dev/SHA256SUMS
#   runtime/*.whl             the runtime stack pinned by requirements-runtime.lock.txt (dbt-core,
#                             dbt-duckdb, dbt-oracle, Airflow, Cosmos, python-oracledb), with
#                             runtime/SHA256SUMS and runtime/built-from-sdist.txt
#
# Run it on a connected Linux x86_64 build host. INCLUDE_DEV=0 skips dev/; INCLUDE_RUNTIME=0
# skips runtime/; RUNTIME_ONLY=1 refreshes only runtime/ and leaves every other file unchanged
# (CI uses it).
set -euo pipefail

SKILL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WHEEL_DIR="${1:-${SKILL_DIR}/vendor/wheels}"
DEV_DIR="${WHEEL_DIR}/dev"
UV_BIN="${UV_BIN:-$(command -v uv || echo "${HOME}/.local/bin/uv")}"
PYTHON_VERSION="${PYTHON_VERSION:-3.12}"
INCLUDE_RUNTIME="${INCLUDE_RUNTIME:-1}"
RUNTIME_ONLY="${RUNTIME_ONLY:-0}"
INCLUDE_DEV="${INCLUDE_DEV:-1}"
TARGET_ARGS=(
  --python-version "${PYTHON_VERSION}"
  --platform manylinux_2_28_x86_64
  --platform manylinux2014_x86_64
  --platform manylinux_2_17_x86_64
  --platform linux_x86_64
  --implementation cp
  --abi "cp${PYTHON_VERSION//./}"
  --abi abi3
  --abi none
)
PLATFORM_ARGS=(--only-binary=:all: "${TARGET_ARGS[@]}")
RUNTIME_DIR="${WHEEL_DIR}/runtime"
RUNTIME_LOCK="${SKILL_DIR}/requirements-runtime.lock.txt"
BUILD_PYTHON="${BUILD_PYTHON:-python3}"

die() { echo "error: $*" >&2; exit 1; }

wheel_fits_target() {
  local -a tags
  local py="${PYTHON_VERSION//./}" tag py_ok=0 abi_ok=0 plat_ok=0
  IFS=- read -r -a tags <<<"${1%.whl}"
  (( ${#tags[@]} >= 5 )) || return 1
  for tag in ${tags[-3]//./ }; do
    case "${tag}" in py3 | "py${py}" | "cp${py}") py_ok=1 ;; esac
    if [[ "${tags[-2]}" == "abi3" && "${tag}" =~ ^cp3([0-9]+)$ ]] \
      && (( BASH_REMATCH[1] <= ${py#3} )); then
      py_ok=1
    fi
  done
  for tag in ${tags[-2]//./ }; do
    case "${tag}" in none | abi3 | "cp${py}") abi_ok=1 ;; esac
  done
  for tag in ${tags[-1]//./ }; do
    case "${tag}" in any | manylinux_2_28_x86_64 | manylinux2014_x86_64 | manylinux_2_17_x86_64) plat_ok=1 ;; esac
  done
  (( py_ok && abi_ok && plat_ok ))
}

build_runtime_wheelhouse() {
  local sdist out whl
  local -a built
  [[ -f "${RUNTIME_LOCK}" ]] || die "${RUNTIME_LOCK} is missing"
  rm -rf "${RUNTIME_DIR}"
  mkdir -p "${RUNTIME_DIR}"
  cp "${RUNTIME_LOCK}" "${RUNTIME_DIR}/requirements-runtime.lock.txt"
  # --no-deps: the lock pins the whole closure. Wheels win; a release without a wheel for the
  # target comes as its sdist (pip refuses sdists with --platform unless --no-deps is set).
  "${BUILD_PYTHON}" -m pip download "${TARGET_ARGS[@]}" --no-deps --prefer-binary \
    --require-hashes \
    --dest "${RUNTIME_DIR}" \
    -r "${RUNTIME_DIR}/requirements-runtime.lock.txt"
  : > "${RUNTIME_DIR}/built-from-sdist.txt"
  shopt -s nullglob
  for sdist in "${RUNTIME_DIR}"/*.tar.gz "${RUNTIME_DIR}"/*.zip; do
    out="$(mktemp -d)"
    "${BUILD_PYTHON}" -m pip wheel --no-deps --wheel-dir "${out}" "${sdist}"
    built=("${out}"/*.whl)
    [[ "${#built[@]}" -eq 1 ]] || die "${sdist##*/} built ${#built[@]} wheels, expected 1"
    whl="${built[0]##*/}"
    wheel_fits_target "${whl}" \
      || die "${sdist##*/} built ${whl}, which does not install on CPython ${PYTHON_VERSION} manylinux x86_64"
    mv "${built[0]}" "${RUNTIME_DIR}/"
    echo "${whl}" >> "${RUNTIME_DIR}/built-from-sdist.txt"
    rm -rf "${out}" "${sdist}"
  done
  shopt -u nullglob
  (
    cd "${RUNTIME_DIR}"
    find . -maxdepth 1 -type f ! -name SHA256SUMS ! -name '.*' | sed 's|^\./||' | LC_ALL=C sort | xargs sha256sum > SHA256SUMS
    sha256sum --strict --quiet -c SHA256SUMS
  )
}

if [[ "${RUNTIME_ONLY}" == "1" ]]; then
  echo "Downloading the runtime stack into ${RUNTIME_DIR} (other files are left unchanged)..."
  build_runtime_wheelhouse
  echo "Runtime wheelhouse ready: $(find "${RUNTIME_DIR}" -name '*.whl' | wc -l) wheels, $(du -sh "${RUNTIME_DIR}" | cut -f1)."
  exit 0
fi

mkdir -p "${WHEEL_DIR}"
rm -f "${WHEEL_DIR}"/*.whl "${WHEEL_DIR}"/*.tar.gz "${WHEEL_DIR}/SHA256SUMS" "${WHEEL_DIR}/.gitignore"

echo "[1/6] Exporting hash-pinned runtime requirements from uv.lock..."
(
  cd "${SKILL_DIR}"
  "${UV_BIN}" export --frozen --no-dev --no-emit-project
) > "${WHEEL_DIR}/requirements.lock.txt"
echo "${PYTHON_VERSION}" > "${WHEEL_DIR}/PYTHON_VERSION"

echo "[2/6] Downloading runtime wheels into ${WHEEL_DIR} (hashes required)..."
python3 -m pip download "${PLATFORM_ARGS[@]}" \
  --require-hashes \
  --dest "${WHEEL_DIR}" \
  -r "${WHEEL_DIR}/requirements.lock.txt"

if [[ "${INCLUDE_DEV}" == "1" ]]; then
  echo "[3/6] Downloading offline dev/test wheels (pytest, ruff) into ${DEV_DIR}..."
  mkdir -p "${DEV_DIR}"
  rm -f "${DEV_DIR}"/*.whl "${DEV_DIR}/SHA256SUMS"
  (
    cd "${SKILL_DIR}"
    "${UV_BIN}" export --frozen --only-group dev --no-emit-project
  ) > "${DEV_DIR}/requirements-dev.lock.txt"
  python3 -m pip download "${PLATFORM_ARGS[@]}" \
    --require-hashes \
    --dest "${DEV_DIR}" \
    -r "${DEV_DIR}/requirements-dev.lock.txt"
  (
    cd "${DEV_DIR}"
    find . -maxdepth 1 -type f ! -name SHA256SUMS ! -name '.*' | sed 's|^\./||' | LC_ALL=C sort | xargs sha256sum > SHA256SUMS
    sha256sum --strict --quiet -c SHA256SUMS
  )
fi

if [[ "${INCLUDE_RUNTIME}" == "1" ]]; then
  echo "[3b/6] Downloading the runtime stack (requirements-runtime.lock.txt) into ${RUNTIME_DIR}..."
  build_runtime_wheelhouse
fi

echo "[4/6] Refreshing vendor/dbt_packages/SHA256SUMS..."
if [[ -d "${SKILL_DIR}/vendor/dbt_packages" ]]; then
  tmp_dbt_sums="$(mktemp)"
  (
    cd "${SKILL_DIR}/vendor/dbt_packages"
    find . -type f ! -name SHA256SUMS | sed 's|^\./||' | LC_ALL=C sort | xargs -d '\n' sha256sum
  ) > "${tmp_dbt_sums}"
  mv "${tmp_dbt_sums}" "${SKILL_DIR}/vendor/dbt_packages/SHA256SUMS"
  (cd "${SKILL_DIR}/vendor/dbt_packages" && sha256sum --strict --quiet -c SHA256SUMS)
fi

echo "[5/6] Building odi2dbt wheel into ${WHEEL_DIR}..."
"${UV_BIN}" --directory "${SKILL_DIR}" build --offline --wheel --out-dir "${WHEEL_DIR}"
rm -f "${WHEEL_DIR}/.gitignore"

echo "[6/6] Writing SHA256SUMS and refreshing SBOM..."
(
  cd "${WHEEL_DIR}"
  find . -maxdepth 1 -type f ! -name SHA256SUMS ! -name '.*' | sed 's|^\./||' | LC_ALL=C sort | xargs sha256sum > SHA256SUMS
  sha256sum --strict --quiet -c SHA256SUMS
)
python3 "${SKILL_DIR}/scripts/gen_sbom.py"

echo "Offline wheelhouse ready in ${WHEEL_DIR}:"
ls -lh "${WHEEL_DIR}" | tail -n +2
echo "Total size: $(du -sh "${WHEEL_DIR}" | cut -f1)"
