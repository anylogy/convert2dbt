#!/usr/bin/env bash
# Copy the shared fixtures this case needs into the run directory.
# shortcut: inputs come from the repo's tests/fixtures (no duplicated multi-MB XML), so this case runs only inside this repository; copy them into files/ if the skill is ever evaluated on its own.
set -eu
REPO_ROOT="$(cd "$(dirname "$0")/../../../../.." && pwd)"
cp "${REPO_ROOT}/tests/fixtures/informatica/hhs_comptime.xml" .
cp "${REPO_ROOT}/tests/fixtures/informatica/hhs_pay_calendar.xml" .
cp "${REPO_ROOT}/tests/fixtures/informatica/sample_data/opb_sess_task_log.csv" .
