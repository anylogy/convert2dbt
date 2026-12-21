from __future__ import annotations

import importlib.util
import math
from pathlib import Path
from typing import Any

import pytest
import yaml

from odi2dbt.convert.dbt_emitter import render_template
from odi2dbt.core import strict_yaml
from odi2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict

SKILL_ROOT = Path(__file__).resolve().parents[2]
TEMPLATES_DIR = SKILL_ROOT / "assets" / "templates"


def _assert_equal_with_types(actual: Any, expected: Any, path: str = "$") -> None:
    assert type(actual) is type(expected), (
        f"Type mismatch at {path}: {type(actual).__name__} != {type(expected).__name__}"
    )
    if isinstance(actual, float) and math.isnan(actual):
        assert math.isnan(expected), f"Expected NaN at {path}"
        return
    if isinstance(actual, dict):
        assert len(actual) == len(expected), f"Dict length mismatch at {path}"
        for (ak, av), (ek, ev) in zip(actual.items(), expected.items(), strict=True):
            _assert_equal_with_types(ak, ek, f"{path}.<key {ek!r}>")
            _assert_equal_with_types(av, ev, f"{path}[{ek!r}]")
        return
    if isinstance(actual, list):
        assert len(actual) == len(expected), f"List length mismatch at {path}"
        for idx, (av, ev) in enumerate(zip(actual, expected, strict=True)):
            _assert_equal_with_types(av, ev, f"{path}[{idx}]")
        return
    assert actual == expected, f"Value mismatch at {path}: {actual!r} != {expected!r}"


def _capture_loaders(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    seen: list[Any] = []
    real_load = yaml.load

    def spy(stream: Any, Loader: Any) -> Any:  # noqa: N803
        seen.append(Loader)
        return real_load(stream, Loader=Loader)

    monkeypatch.setattr(yaml, "load", spy)
    return seen


def _compare_loaders(text: str) -> tuple[tuple[str, Any], tuple[str, Any]]:
    def run(loader: Any) -> tuple[str, Any]:
        try:
            return ("ok", yaml.load(text, Loader=loader))
        except Exception as exc:
            return ("err", (type(exc), str(exc)))

    assert strict_yaml._StrictCSafeLoader is not None
    return run(strict_yaml._StrictCSafeLoader), run(strict_yaml._StrictSafeLoader)


def test_fast_path_uses_shared_csafe_loader(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert yaml.__with_libyaml__ is True
    c_loader = strict_yaml._StrictCSafeLoader
    py_loader = strict_yaml._StrictSafeLoader
    assert c_loader is not None
    assert issubclass(c_loader, yaml.CSafeLoader)
    assert issubclass(py_loader, yaml.SafeLoader)

    assert c_loader._check_mapping_duplicates is py_loader._check_mapping_duplicates
    assert c_loader.construct_mapping is py_loader.construct_mapping
    assert yaml.SafeLoader.construct_mapping is not py_loader.construct_mapping
    assert yaml.CSafeLoader.construct_mapping is not c_loader.construct_mapping

    seen = _capture_loaders(monkeypatch)
    assert load_yaml_strict("a: 1\nb: [2, 3]\n") == {"a": 1, "b": [2, 3]}
    assert seen == [c_loader]

    seen.clear()
    cfg = tmp_path / "normal.yml"
    cfg.write_text("k: v\n", encoding="utf-8")
    assert load_yaml_strict(cfg) == {"k": "v"}
    assert seen == [c_loader]


@pytest.mark.parametrize("text", ["a:\t1\n", "a: b\tc\n"])
def test_tab_separator_uses_python_loader_and_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    text: str,
) -> None:
    with pytest.raises(yaml.scanner.ScannerError) as py_exc:
        yaml.load(text, Loader=strict_yaml._StrictSafeLoader)

    seen = _capture_loaders(monkeypatch)
    with pytest.raises(yaml.scanner.ScannerError) as got_exc:
        load_yaml_strict(text)
    assert seen == [strict_yaml._StrictSafeLoader]
    assert type(got_exc.value) is type(py_exc.value)
    assert str(got_exc.value) == str(py_exc.value)

    seen.clear()
    tab_file = tmp_path / "tab.yml"
    tab_file.write_text(text, encoding="utf-8")
    with pytest.raises(yaml.scanner.ScannerError) as file_exc:
        load_yaml_strict(tab_file)
    assert seen == [strict_yaml._StrictSafeLoader]
    assert type(file_exc.value) is type(py_exc.value)
    assert str(file_exc.value) == str(py_exc.value)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ('a: "b\tc"\n', {"a": "b\tc"}),
        ("a: |-\n  b\tc\n", {"a": "b\tc"}),
    ],
)
def test_tab_in_quoted_or_block_scalar_uses_python_loader(
    monkeypatch: pytest.MonkeyPatch,
    text: str,
    expected: dict[str, str],
) -> None:
    seen = _capture_loaders(monkeypatch)
    assert load_yaml_strict(text) == expected
    assert seen == [strict_yaml._StrictSafeLoader]


@pytest.mark.parametrize(
    "text",
    [
        "a: 1\na: 2\n",
        "top:\n  nested:\n    k: 1\n    k: 2\n",
        "tables:\n  - name: t1\n    join: [id]\n    join: [id2]\n",
        "nested: {k: 1, k: 2}\n",
        "foo: 1\n'foo': 2\n",
        "1: a\ntrue: b\n",
        "1: a\n1.0: b\n",
        "null: 1\n~: 2\n",
        "🚀: 1\n🚀: 2\n",
        "k: 1\r\nk: 2\r\n",
        "base: &b\n  x: 1\n  x: 2\nchild:\n  <<: *b\n",
        "base: &b\n  x: 1\nchild:\n  <<: *b\n  x: 2\n  x: 3\n",
        "child:\n  <<: {x: 1, x: 2}\n  y: 3\n",
        "a:\n  b: 1\n  <<: [{x: 1, x: 2}]\n",
    ],
)
def test_duplicate_keys_match_python_loader_without_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    text: str,
) -> None:
    c_res, py_res = _compare_loaders(text)
    assert c_res[0] == "err" and py_res[0] == "err"
    assert c_res[1][0] is DuplicateKeyError
    assert py_res[1][0] is DuplicateKeyError
    assert c_res[1][1] == py_res[1][1]

    seen = _capture_loaders(monkeypatch)
    with pytest.raises(DuplicateKeyError) as exc_info:
        load_yaml_strict(text)
    assert seen == [strict_yaml._StrictCSafeLoader]
    assert str(exc_info.value) == py_res[1][1]

    seen.clear()
    dup_file = tmp_path / "dup.yml"
    dup_file.write_text(text, encoding="utf-8")
    with pytest.raises(DuplicateKeyError) as file_exc:
        load_yaml_strict(dup_file)
    assert seen == [strict_yaml._StrictCSafeLoader]
    assert str(file_exc.value) == f"{dup_file}: {py_res[1][1]}"


@pytest.mark.parametrize(
    "text",
    [
        "base: &b\n  x: 1\n  y: 2\nchild:\n  <<: *b\n  y: 3\n",
        "base: &b\n  x: 1\nchild:\n  x: 2\n  <<: *b\n",
    ],
)
def test_merge_keys_match_python_loader(text: str) -> None:
    c_res, py_res = _compare_loaders(text)
    assert c_res[0] == "ok" and py_res[0] == "ok"
    _assert_equal_with_types(c_res[1], py_res[1])
    _assert_equal_with_types(load_yaml_strict(text), py_res[1])


@pytest.mark.parametrize(
    "text",
    [
        "a: [1, 2\n",
        "a: : b\n",
        ": :\n",
        "  bad: 1\ngood: 2\n",
        'a: "unterminated\n',
        "a: 1\nb: 2\n---\nc: 3\n",
        "a: 1\x00b: 2\n",
        'a: "\\x"\n',
        "[1, 2]: a\n",
        'a: "a\\uD800"\n',
    ],
)
def test_yaml_errors_fall_back_to_python_loader_verbatim(
    monkeypatch: pytest.MonkeyPatch,
    text: str,
) -> None:
    py_err: Exception | None = None
    py_val: Any = None
    try:
        py_val = yaml.load(text, Loader=strict_yaml._StrictSafeLoader)
    except Exception as exc:
        py_err = exc

    seen = _capture_loaders(monkeypatch)
    if py_err is not None:
        with pytest.raises(type(py_err)) as got:
            load_yaml_strict(text)
        assert type(got.value) is type(py_err)
        assert str(got.value) == str(py_err)
    else:
        _assert_equal_with_types(load_yaml_strict(text), py_val)
    assert seen == [strict_yaml._StrictCSafeLoader, strict_yaml._StrictSafeLoader]


@pytest.mark.parametrize(
    "text",
    [
        "a: >#\n",
        "a: |2#\n",
        "\n\ufeffa: 1\n",
        "a: ! \n",
        "a: ! # note\n",
        "[b? c]\n",
        "{a? : 1}\n",
        "{a ?é}\n",
        "%YAML 1.1#\n---\na: 1\n",
    ],
)
def test_text_the_parsers_disagree_on_uses_python_loader(
    monkeypatch: pytest.MonkeyPatch,
    text: str,
) -> None:
    c_res, py_res = _compare_loaders(text)
    assert c_res != py_res, "libyaml now agrees on this text"

    seen = _capture_loaders(monkeypatch)
    if py_res[0] == "ok":
        _assert_equal_with_types(load_yaml_strict(text), py_res[1])
    else:
        with pytest.raises(py_res[1][0]) as got:
            load_yaml_strict(text)
        assert str(got.value) == py_res[1][1]
    assert seen == [strict_yaml._StrictSafeLoader]


def test_python_object_tags_are_rejected() -> None:
    with pytest.raises(yaml.constructor.ConstructorError):
        load_yaml_strict('b: !!python/object:os.system ["echo hi"]\n')


def test_scalars_preserve_values_and_types() -> None:
    text = "\n".join(
        [
            "date_val: 2026-12-21",
            "datetime_val: 2026-12-21T14:18:21Z",
            "datetime_offset: 2026-12-21 14:18:21+03:00",
            "octal_legacy: 0777",
            "octal_modern: 0o777",
            "octal_invalid_str: 08",
            "hex_val: 0x10",
            "yes_val: yes",
            "no_val: no",
            "on_val: on",
            "off_val: off",
            "y_val: y",
            "n_val: n",
            "true_val: true",
            "false_val: false",
            "null_word: null",
            "null_tilde: ~",
            "null_empty:",
            "float_val: 1.5",
            "float_whole: 1.0",
            "float_exp: 1.25e-5",
            "float_inf: .inf",
            "float_ninf: -.inf",
            "float_nan: .nan",
            "int_neg: -42",
            "int_long: 12345678901234567890123456789012345678901234567890",
            "ml_literal: |",
            "  line one",
            "  line two",
            "ml_strip: |-",
            "  alpha",
            "  beta",
            "ml_keep: |+",
            "  keep",
            "",
            "ml_folded: >",
            "  folded",
            "  text",
            "ml_folded_strip: >-",
            "  tight",
            "  fold",
            "unicode_tr: Türkçe İıŞşĞğÜüÖöÇç",
            "unicode_cjk: 日本語テスト",
            "emoji: 🚀👨‍👩‍👧‍👦🎉",
            "",
        ]
    )
    c_res, py_res = _compare_loaders(text)
    assert c_res[0] == "ok" and py_res[0] == "ok"
    _assert_equal_with_types(c_res[1], py_res[1])
    _assert_equal_with_types(load_yaml_strict(text), py_res[1])


def _render_all_yaml_templates() -> list[tuple[str, str]]:
    outputs = [
        (
            "dbt_project.yml.j2",
            render_template(
                "dbt_project.yml.j2",
                project_name="demo_proj",
                profile_name="demo_profile",
                vars={"load_date": "2026-12-21", "flag": True},
            ),
        ),
        (
            "models.yml.j2",
            render_template(
                "models.yml.j2",
                models=[
                    {
                        "name": "fct_orders",
                        "description": "Orders fact 🚀",
                        "contract_enforced": True,
                        "data_tests": [
                            "not_null",
                            {
                                "dbt_utils.unique_combination_of_columns": {
                                    "combination_of_columns": ["id"]
                                }
                            },
                        ],
                        "columns": [
                            {
                                "name": "id",
                                "quote": False,
                                "data_type": "integer",
                                "tests": [
                                    "not_null",
                                    {"accepted_values": {"arguments": {"values": ["a", "b"]}}},
                                ],
                            }
                        ],
                    }
                ],
            ),
        ),
        (
            "offload_manifest.yml.j2",
            render_template(
                "offload_manifest.yml.j2",
                folder_name="SALES",
                mapping_name="MAP_OFF",
                source_sha256="a" * 64,
                task_name="task_offload",
                engine="dlt",
                source_component="SRC_FILE",
                reason="Flat file offload",
                target_schema="raw_sales",
                target_table="orders_raw",
                columns=[{"name": "order_id", "datatype": "NUMBER", "nullable": False}],
            ),
        ),
        (
            "packages.yml.j2[local]",
            render_template("packages.yml.j2", packages_mode="local"),
        ),
        (
            "packages.yml.j2[hub]",
            render_template("packages.yml.j2", packages_mode="hub"),
        ),
        (
            "seeds.yml.j2",
            render_template(
                "seeds.yml.j2",
                seeds=[
                    {
                        "name": "ref_codes",
                        "description": "Code table",
                        "delimiter": ";",
                        "columns": [{"name": "code", "data_type": "varchar"}],
                    }
                ],
            ),
        ),
        (
            "selectors.yml.j2",
            render_template(
                "selectors.yml.j2",
                selectors=[
                    {
                        "name": "sales_sel",
                        "description": "Sales selector",
                        "models": ["marts.sales.fct_orders"],
                    }
                ],
            ),
        ),
        (
            "sources.yml.j2",
            render_template(
                "sources.yml.j2",
                source_schema="raw_sales",
                source_model_label="RAW_SALES",
                tables=[
                    {
                        "name": "orders",
                        "identifier": "ORDERS",
                        "quote_identifier": False,
                        "data_tests": [],
                        "columns": [
                            {"name": "order_id", "data_type": "integer", "quote": False},
                            {"name": "Order", "data_type": "varchar", "quote": True},
                        ],
                    }
                ],
            ),
        ),
    ]
    covered = {name.split("[", 1)[0] for name, _ in outputs}
    actual = {p.name for p in TEMPLATES_DIR.glob("*.yml.j2")}
    assert covered == actual
    return outputs


def test_rendered_yaml_templates_match_across_loaders() -> None:
    for name, rendered in _render_all_yaml_templates():
        c_res, py_res = _compare_loaders(rendered)
        assert c_res[0] == "ok", f"CSafeLoader failed for {name}: {c_res[1]}"
        assert py_res[0] == "ok", f"SafeLoader failed for {name}: {py_res[1]}"
        _assert_equal_with_types(c_res[1], py_res[1], path=name)


def _iter_skill_yaml_fixtures() -> list[Path]:
    roots = [
        SKILL_ROOT / "assets" / "prompts",
        SKILL_ROOT / "evals",
        SKILL_ROOT / "tests" / "unit" / "gateway_cassettes",
        SKILL_ROOT / "vendor" / "dbt_packages",
    ]
    files: list[Path] = []
    for root in roots:
        if root.is_dir():
            files.extend(p for p in root.rglob("*.yml") if p.is_file())
            files.extend(p for p in root.rglob("*.yaml") if p.is_file())
    return sorted(files)


def test_skill_yaml_fixtures_match_across_loaders() -> None:
    fixtures = _iter_skill_yaml_fixtures()
    assert fixtures
    for path in fixtures:
        text = path.read_text(encoding="utf-8")
        c_res, py_res = _compare_loaders(text)
        assert c_res[0] == py_res[0], f"Status mismatch for {path}"
        if c_res[0] == "ok":
            _assert_equal_with_types(c_res[1], py_res[1], path=str(path))
        else:
            assert c_res[1] == py_res[1], f"Error mismatch for {path}"


def test_without_libyaml_uses_python_loader_only(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _capture_loaders(monkeypatch)
    monkeypatch.setattr(yaml, "__with_libyaml__", False)

    assert load_yaml_strict("a: 1\n") == {"a": 1}
    assert seen == [strict_yaml._StrictSafeLoader]

    seen.clear()
    with pytest.raises(
        DuplicateKeyError,
        match=r"^Duplicate YAML key 'a' at line 2, column 1$",
    ):
        load_yaml_strict("a: 1\na: 2\n")
    assert seen == [strict_yaml._StrictSafeLoader]

    spec = importlib.util.spec_from_file_location(
        "_strict_yaml_no_libyaml_test",
        Path(strict_yaml.__file__),
    )
    assert spec is not None and spec.loader is not None
    isolated = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(isolated)

    assert isolated._StrictCSafeLoader is None
    seen.clear()
    assert isolated.load_yaml_strict("x: 42\n") == {"x": 42}
    assert seen == [isolated._StrictSafeLoader]
    with pytest.raises(
        isolated.DuplicateKeyError,
        match=r"^Duplicate YAML key 'x' at line 2, column 1$",
    ):
        isolated.load_yaml_strict("x: 1\nx: 2\n")
