from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from corpus_conversion import CorpusConversion

REPO_ROOT = Path(__file__).resolve().parents[5]
FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "informatica"
EMPLOYEES_XML = FIXTURES_DIR / "wf_m_employees_load.XML"


@pytest.fixture(scope="session")
def fixtures_dir() -> Path:
    assert FIXTURES_DIR.is_dir(), f"Missing fixtures directory: {FIXTURES_DIR}"
    return FIXTURES_DIR


@pytest.fixture(scope="session")
def employees_xml_path() -> Path:
    assert EMPLOYEES_XML.is_file(), f"Missing fixture: {EMPLOYEES_XML}"
    return EMPLOYEES_XML


@pytest.fixture(scope="session")
def employees_numeric_key_xml_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    text = EMPLOYEES_XML.read_text(encoding="windows-1252")
    patched = text.replace(
        'EXPRESSION ="MD5(department_nm)"', 'EXPRESSION ="LENGTH(department_nm)"'
    )
    assert patched != text, "fixture changed: MD5(department_nm) expression not found"
    out = tmp_path_factory.mktemp("employees") / "wf_m_employees_load.XML"
    out.write_text(patched, encoding="windows-1252")
    return out


@pytest.fixture(scope="session")
def corpus_conversion(
    fixtures_dir: Path, tmp_path_factory: pytest.TempPathFactory
) -> CorpusConversion:
    from corpus_conversion import convert_corpus

    return convert_corpus(fixtures_dir, tmp_path_factory.mktemp("corpus"))
