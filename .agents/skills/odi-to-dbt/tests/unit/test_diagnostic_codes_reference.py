from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SKILL_DIR = Path(__file__).resolve().parents[2]


def test_diagnostic_codes_reference_is_current() -> None:
    proc = subprocess.run(
        [sys.executable, str(SKILL_DIR / "scripts" / "gen_diagnostic_codes.py"), "--check"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
