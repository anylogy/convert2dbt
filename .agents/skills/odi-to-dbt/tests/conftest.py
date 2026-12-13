from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest
from signing_helpers import enable_test_trust


@pytest.fixture(autouse=True)
def _trusted_test_signers(monkeypatch: pytest.MonkeyPatch) -> None:
    enable_test_trust(monkeypatch)


@pytest.fixture(autouse=True)
def _restore_root_logging() -> Iterator[None]:
    """Undo root logging changes a test makes, such as Airflow's import.

    Importing Airflow adds an INFO handler on the root logger that writes to the current
    sys.stdout. Later tests that read the CLI's JSON from stdout would then also read
    library log lines (httpx requests, sqlglot warnings) and fail to parse it.
    """
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    if root.handlers != handlers or root.level != level:
        root.handlers[:] = handlers
        root.setLevel(level)
