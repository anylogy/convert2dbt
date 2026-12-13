# Self-Hosted CI Runners

> **Warning:** Never attach self-hosted GitHub Actions runners to a public repository.
> Any pull request from a public fork could execute arbitrary code on the runner host.
> Use this guide only for private enterprise forks or internal mirrors.

CI (`.github/workflows/ci.yml`) runs on GitHub-hosted `ubuntu-24.04` runners unless the repository variable `CI_RUNS_ON` is set.
When `CI_RUNS_ON` holds a JSON list of runner labels, every job runs on the self-hosted runners with those labels.

## Requirements on the Runner Host

- Linux x64 with `curl`, `git`, `python3` and `podman` (rootless).
- Lingering for the runner user (`sudo loginctl enable-linger <user>`), so rootless podman works inside the systemd service.
- Network access to github.com, ghcr.io (the Oracle Free image) and PyPI (the runtime wheelhouse download).
- About 4 GB of free memory per runner while the Oracle parity jobs run.

The oracle-parity jobs start Oracle Free with `podman run` on a free local port, so they need no Docker and two jobs on one host do not collide.
On self-hosted runners the jobs use the runner user's uv cache (`~/.cache/uv`) on disk and do not upload it to the GitHub cache; GitHub-hosted runs still cache it there.

## Set Up

1. Open Settings > Actions > Runners > New self-hosted runner in your private repository (`<owner>/<repo>`) and copy the registration token from the `config.sh` command.
   The token is valid for one hour.
2. Run the setup script and paste the token when it asks:

   ```bash
   GITHUB_REPO_URL="https://github.com/<owner>/<repo>" .github/scripts/setup_self_hosted_runners.sh 2
   ```

   It downloads runner `2.339.0`, checks its SHA-256, registers `<host>-1` and `<host>-2` with the label `convert2dbt`, and installs each as a systemd service under the current user.
3. Point CI at the runners:

   ```bash
   gh variable set CI_RUNS_ON --repo <owner>/<repo> --body '["self-hosted","linux","x64","convert2dbt"]'
   ```

## Switch Back to GitHub-Hosted Runners

Delete the variable; the next run uses `ubuntu-24.04` again:

```bash
gh variable delete CI_RUNS_ON --repo <owner>/<repo>
```

Queued jobs wait for a matching runner, so delete the variable before the runner host goes offline for a long time.

## Security

The runners run as the user who installed them.
A CI job from any branch pushed to the repository can read every file that user can read, including SSH keys and the `gh` login.
Never use self-hosted runners on a public repository, and keep "Fork pull request workflows" disabled on private forks.

## Remove a Runner

In the runner folder (`~/actions-runners/runner-<n>`), with a removal token from Settings > Actions > Runners:

```bash
sudo ./svc.sh stop
```

```bash
sudo ./svc.sh uninstall
```

```bash
./config.sh remove --token <removal token>
```
