#!/usr/bin/env bash
# Registers self-hosted GitHub Actions runners for a private mirror of anylogy/convert2dbt on this Linux x64 host and
# runs each one as a systemd service under the current user (docs/ci-self-hosted-runners.md).
#
# Usage: .github/scripts/setup_self_hosted_runners.sh [count]   (default count: 2)
# It asks for the registration token from Settings > Actions > Runners > New self-hosted
# runner (valid for one hour, enough for all runners), or reads RUNNER_TOKEN.
# It runs `sudo ./svc.sh install` and `sudo ./svc.sh start`, so sudo asks for your password.
set -euo pipefail

readonly VERSION="2.339.0"
readonly SHA256="f0838d46be1acab720e7d01fdb60ff7b3b5b6c763c3de9d045aadfcbbb4a1599"
readonly REPO_URL="${GITHUB_REPO_URL:-https://github.com/anylogy/convert2dbt}"
readonly LABELS="2dbt"

count="${1:-2}"
base="${RUNNER_BASE:-$HOME/actions-runners}"
tarball="$base/actions-runner-linux-x64-$VERSION.tar.gz"

if [ "$(uname -s)-$(uname -m)" != "Linux-x86_64" ]; then
  echo "This script installs the Linux x64 runner only." >&2
  exit 1
fi
if ! loginctl show-user "$USER" -p Linger 2>/dev/null | grep -qx 'Linger=yes'; then
  echo "Rootless podman in a service needs lingering: run 'sudo loginctl enable-linger $USER'." >&2
  exit 1
fi
command -v podman >/dev/null || { echo "podman is required for the oracle-parity jobs." >&2; exit 1; }

if [ -z "${RUNNER_TOKEN:-}" ]; then
  read -rsp "Runner registration token: " RUNNER_TOKEN
  echo
fi

mkdir -p "$base"
if [ ! -f "$tarball" ]; then
  curl -fsSL -o "$tarball" \
    "https://github.com/actions/runner/releases/download/v$VERSION/actions-runner-linux-x64-$VERSION.tar.gz"
fi
echo "$SHA256  $tarball" | sha256sum --check --strict -

for i in $(seq 1 "$count"); do
  dir="$base/runner-$i"
  if [ -f "$dir/.runner" ]; then
    echo "runner-$i is already configured in $dir"
    continue
  fi
  mkdir -p "$dir"
  tar -xzf "$tarball" -C "$dir"
  (
    cd "$dir"
    ./config.sh --unattended --url "$REPO_URL" --token "$RUNNER_TOKEN" \
      --name "$(hostname -s)-$i" --labels "$LABELS" --work _work --replace
    # A systemd service has no login session; rootless podman needs the user's runtime dir.
    grep -q '^XDG_RUNTIME_DIR=' .env 2>/dev/null \
      || echo "XDG_RUNTIME_DIR=/run/user/$(id -u)" >> .env
    sudo ./svc.sh install "$USER"
    sudo ./svc.sh start
  )
done

echo "Runners are registered. Point CI at them with:"
echo "  gh variable set CI_RUNS_ON --repo anylogy/convert2dbt --body '[\"self-hosted\",\"linux\",\"x64\",\"$LABELS\"]'"
