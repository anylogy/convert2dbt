from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest

from inf2dbt.convert.dbt_packages import install_vendored_packages
from inf2dbt.models.diagnostics import EmittedFile, ErrorSeverity
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.validate import dbt_validator, recce_runner
from inf2dbt.validate.dbt_validator import (
    find_dbt_executable,
    parse_dbt_version,
    run_dbt_compile,
    run_offline_duckdb_explain,
)
from inf2dbt.validate.recce_runner import run_recce_checks
from inf2dbt.validate.static_validator import (
    validate_emitted_files,
    validate_project_directory,
)

PROV = "-- Source: folder=F | workflow=wf_x | mapping=m_x\n"


def _port(name: str, datatype: str, precision: int | None = None, scale: int | None = None):
    return PortIR(name=name, datatype=datatype, precision=precision, scale=scale, port_type="INPUT")


def _mapping(ports: list[PortIR]) -> MappingIR:
    target = NodeIR(
        instance_name="DIM_T",
        transformation_name="DIM_T",
        node_type="Target Definition",
        ports=ports,
    )
    return MappingIR.model_construct(mapping_name="m_x", nodes=[target])


def _mart(sql: str) -> EmittedFile:
    return EmittedFile(
        relative_path=Path("models/marts/f/dim_t.sql"), content=PROV + sql, file_kind="sql_model"
    )


def _model_yml(cols: list[tuple[str, str]]) -> EmittedFile:
    body = "".join(f"      - name: {n}\n        data_type: {t}\n" for n, t in cols)
    return EmittedFile(
        relative_path=Path("models/marts/f/_f__models.yml"),
        content=f"version: 2\nmodels:\n  - name: dim_t\n    columns:\n{body}",
        file_kind="schema_yml",
    )


def _msgs(report: Any, code: str) -> list[str]:
    return [d.message for d in report.diagnostics if d.code == code]


CONTRACT = [_port("ID", "integer"), _port("NAME", "string"), _port("AMT", "decimal", 10, 2)]


def test_schema_freeze_passes_exact_ordered_contract() -> None:
    report = validate_emitted_files(
        [
            _mart(
                "select cast(i as integer) as id, n as name, cast(a as numeric(10, 2)) as amt "
                "from t"
            )
        ],
        mappings=[_mapping(CONTRACT)],
    )
    assert report.passed, [d.message for d in report.diagnostics]
    assert report.schema_contracts_checked == 1


def test_schema_freeze_flags_order_difference() -> None:
    report = validate_emitted_files(
        [_mart("select name, id, amt from t")], mappings=[_mapping(CONTRACT)]
    )
    msgs = _msgs(report, "INF-VAL-002")
    assert len(msgs) == 1 and "order differs" in msgs[0] and "position 1" in msgs[0]


def test_schema_freeze_flags_duplicates_missing_extra() -> None:
    report = validate_emitted_files(
        [_mart("select id, id as id, other from t")], mappings=[_mapping(CONTRACT)]
    )
    text = " | ".join(_msgs(report, "INF-VAL-002"))
    assert "duplicate output column(s) ['id']" in text
    assert "missing <TARGETFIELD> column(s) ['name', 'amt']" in text
    assert "extra/renamed column(s) ['other']" in text


def test_schema_freeze_compares_cast_types_with_normalization() -> None:
    ok = validate_emitted_files(
        [_mart("select i::int4 as id, cast(n as text) as name, a::decimal as amt from t")],
        mappings=[_mapping(CONTRACT)],
    )
    assert ok.passed, [d.message for d in ok.diagnostics]
    bad = validate_emitted_files(
        [
            _mart(
                "select cast(i as varchar) as id, n as name, cast(a as numeric(12, 2)) as amt "
                "from t"
            )
        ],
        mappings=[_mapping(CONTRACT)],
    )
    text = " | ".join(_msgs(bad, "INF-VAL-002"))
    assert "'id' is cast to 'VARCHAR'" in text
    assert "'amt' is cast to 'DECIMAL(12, 2)'" in text


def test_schema_freeze_checks_yaml_contract_against_ir() -> None:
    sql = _mart("select id, name, amt from t")
    swapped = validate_emitted_files(
        [sql, _model_yml([("name", "varchar"), ("id", "integer"), ("amt", "numeric(10, 2)")])],
        mappings=[_mapping(CONTRACT)],
    )
    assert any("names and order must match" in m for m in _msgs(swapped, "INF-VAL-002"))
    wrong_type = validate_emitted_files(
        [sql, _model_yml([("id", "bigint"), ("name", "character varying"), ("amt", "numeric")])],
        mappings=[_mapping(CONTRACT)],
    )
    msgs = _msgs(wrong_type, "INF-VAL-002")
    assert len(msgs) == 1 and "'id' as 'bigint'" in msgs[0]


def test_gate3_not_run_without_ir_fails_report() -> None:
    report = validate_emitted_files([_mart("select id, name, amt from t")])
    assert report.gates_not_run == ["gate3_schema_freeze"]
    assert not report.passed
    assert any(m.startswith("NOT_RUN: Gate 3") for m in _msgs(report, "INF-VAL-006"))
    assert validate_emitted_files([_mart("select 1 as id")], schema_freeze=False).passed
    stg = EmittedFile(
        relative_path=Path("models/staging/s.sql"), content="select 1 as a", file_kind="sql_model"
    )
    assert validate_emitted_files([stg]).passed


def test_gate3_warns_for_mart_without_matching_contract() -> None:
    other = _mart("select 1 as a").model_copy(
        update={"relative_path": Path("models/marts/f/unrelated.sql")}
    )
    report = validate_emitted_files([other], mappings=[_mapping(CONTRACT)])
    warn = [d for d in report.diagnostics if d.code == "INF-VAL-006"]
    assert len(warn) == 1 and warn[0].severity == ErrorSeverity.WARNING


def _stg(sql: str, name: str = "m.sql") -> EmittedFile:
    return EmittedFile(
        relative_path=Path(f"models/staging/{name}"), content=sql, file_kind="sql_model"
    )


def test_render_accepts_dbt_context_without_false_errors() -> None:
    macro = EmittedFile(
        relative_path=Path("macros/m.sql"),
        content="{% macro twice(c) %}({{ c }} * 2){% endmacro %}\n"
        "{% macro pick(c) %}{{ return(c) }}{% endmacro %}",
        file_kind="macro",
    )
    sql = (
        "{{ config(materialized='incremental', unique_key='id') }}\n"
        "select id, {{ twice('x') }} as x2, '{{ var(\"tag\", \"d\") }}' as tag,\n"
        "  {{ pick('y') }} as y,\n"
        "  {{ dbt_utils.generate_surrogate_key(['id', 'x']) }} as sk,\n"
        "  cast('{{ run_started_at }}' as timestamp) as loaded_at,\n"
        "  '{{ target.name }}' as tgt\n"
        "from {{ ref('upstream') }}\n"
        "{% if is_incremental() %}where id > (select max(id) from {{ this }}){% endif %}"
    )
    report = validate_emitted_files([macro, _stg(sql)])
    assert report.passed, [d.message for d in report.diagnostics]


def test_render_reports_bare_run_started_at_undefined_macro_and_missing_var() -> None:
    project = EmittedFile(
        relative_path=Path("dbt_project.yml"),
        content="name: p\nvars:\n  known: 1\n",
        file_kind="schema_yml",
    )
    files = [
        project,
        _stg("select {{ run_started_at }} as ts", "a.sql"),
        _stg("select {{ not_a_macro('x') }} as x", "b.sql"),
        _stg("select {{ var('known') }} as k, {{ var('unknown_var') }} as u", "c.sql"),
    ]
    report = validate_emitted_files(files)
    by_path = {str(d.target_path): d.message for d in report.diagnostics}
    assert "SQL syntax error" in by_path["models/staging/a.sql"]
    assert "unknown name 'not_a_macro'" in by_path["models/staging/b.sql"]
    assert "['unknown_var']" in by_path["models/staging/c.sql"]


def test_render_checks_incremental_branch_separately() -> None:
    sql = (
        "select 1 as a {% if is_incremental() %} where a > (select max(a) from {{ this }} "
        "{% endif %}"
    )
    report = validate_emitted_files([_stg(sql)])
    msgs = _msgs(report, "INF-VAL-001")
    assert len(msgs) == 1 and "is_incremental() branch" in msgs[0]


@pytest.mark.parametrize(
    ("sql", "fragment"),
    [
        ("select 1 as a; drop table x", "exactly one SQL statement, found 2"),
        ("select 1 as a; select 2 as b", "exactly one SQL statement, found 2"),
        ("delete from x", "must be a SELECT/WITH query"),
        ("insert into x select 1", "must be a SELECT/WITH query"),
    ],
)
def test_model_must_be_single_select(sql: str, fragment: str) -> None:
    report = validate_emitted_files([_stg(sql)])
    msgs = _msgs(report, "INF-VAL-005")
    assert len(msgs) == 1 and fragment in msgs[0]


def test_single_select_with_trailing_semicolon_and_cte_passes() -> None:
    sql = "with a as (select 1 as x) select x from a union all select 2;"
    assert validate_emitted_files([_stg(sql)]).passed


@pytest.mark.parametrize(
    ("snippet", "label"),
    [
        ("{% set r = run_query('select 1') %}", "run_query"),
        ("{% call statement('s', fetch_result=True) %}select 1{% endcall %}", "statement"),
        ("{% do adapter.execute('drop table x') %}", "adapter.execute"),
        ("{{ config(pre_hook='delete from x') }}", "pre_hook"),
        ("{{ config(post_hook=['grant all']) }}", "post_hook"),
        ("{{ config(sql_header='set role x') }}", "sql_header"),
        ("{% set p = env_var('DB_PASSWORD') %}", "env_var"),
        ("{% set t = modules.datetime.datetime.now() %}", "unknown name 'modules'"),
    ],
)
def test_forbidden_constructs_are_errors(snippet: str, label: str) -> None:
    report = validate_emitted_files([_stg(snippet + "\nselect 1 as a")])
    msgs = _msgs(report, "INF-VAL-005")
    assert len(msgs) == 1 and label in msgs[0]
    assert not report.passed


def test_forbidden_hooks_in_yaml_and_vendor_excluded(tmp_path: Path) -> None:
    root = tmp_path / "dbt"
    (root / "models" / "staging").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        'name: p\non-run-start:\n  - "create table x (a int)"\n'
        'models:\n  p:\n    +post-hook: "grant select on {{ this }} to r"\n'
    )
    (root / "models" / "staging" / "a.sql").write_text("select 1 as a")
    (root / "vendor" / "pkg" / "macros").mkdir(parents=True)
    (root / "vendor" / "pkg" / "macros" / "m.sql").write_text(
        "{% macro m() %}{% do run_query('select 1') %}{% endmacro %}"
    )
    report = validate_project_directory(root)
    msgs = _msgs(report, "INF-VAL-005")
    assert len(msgs) == 1
    assert "on-run-start" in msgs[0] and "models.p.+post-hook" in msgs[0]


@pytest.mark.parametrize(
    ("snippet", "label"),
    [
        ("{% do adapter.drop_relation(this) %}", "adapter.drop_relation"),
        ("{% do adapter.truncate_relation(this) %}", "adapter.truncate_relation"),
        ("{% do adapter.rename_relation(this, this) %}", "adapter.rename_relation"),
        ("{% do adapter.drop_schema(this) %}", "adapter.drop_schema"),
        ("{% do adapter.create_schema(this) %}", "adapter.create_schema"),
        ("{% set r = adapter.drop_relation(this) %}", "adapter.drop_relation"),
        ("{% do dbt.truncate_relation(this) %}", "unknown name 'dbt'"),
        ("{{ dbt.drop_relation_if_exists(this) }}", "unknown name 'dbt'"),
        ("{{ my_unknown_macro() }}", "unknown name 'my_unknown_macro'"),
        ("{{ adapter['drop_relation'](this) }}", "'adapter' used without an allowed attribute"),
        ("{% set a = adapter %}{{ a.drop_relation(this) }}", "'adapter' used"),
        ("{% set f = adapter.drop_relation %}{{ f(this) }}", "adapter.drop_relation"),
        ("{{ adapter | attr('drop_relation') }}", "filter 'attr'"),
        ("{{ adapter.dispatch('drop_relation')(this) }}", "adapter.dispatch"),
        ("{% if false %}{% set run_query = ref %}{% endif %}", "binds dbt name 'run_query'"),
        ("{{ dbt_utils.get_query_results_as_dict('delete from x') }}", "dbt_utils.get_query"),
        ("{% set x %}{{ run_query('delete from x') }}{% endset %}", "{% set %}...{% endset %}"),
        ("{{ config(grants={'select': ['public']}) }}", "config(grants=...)"),
        ("{{ config(schema='finance', alias='gl') }}", "config(schema=...)"),
        ("{{ config(materialized='custom_mat') }}", "config(materialized=...)"),
        ("{{ config(**{'post_hook': 'grant all'}) }}", "config() with positional or **"),
        ("{% macro m() %}select 1{% endmacro %}", "{% macro %}"),
        ("{% materialization t, default %}{% endmaterialization %}", "{% materialization %}"),
        ("{{ this.__class__ }}", "attribute '__class__'"),
        ("{{ log('x') }}", "unknown name 'log'"),
    ],
)
def test_jinja_outside_allowlist_is_error(snippet: str, label: str) -> None:
    report = validate_emitted_files([_stg(snippet + "\nselect 1 as a")])
    msgs = _msgs(report, "INF-VAL-005")
    assert len(msgs) == 1 and label in msgs[0], msgs
    assert not report.passed


def test_allowlist_accepts_generated_jinja_and_project_macros() -> None:
    macro = EmittedFile(
        relative_path=Path("macros/infa_compat/infa_compat.sql"),
        content="{% macro infa_is_spaces(col) %}(trim(coalesce({{ col }}, '')) = ''){% endmacro %}",
        file_kind="macro",
    )
    sql = (
        "{{ config(materialized='incremental', on_schema_change='fail', unique_key=['id'], "
        "incremental_strategy='merge', merge_update_columns=['x'], tags=['inf2dbt']) }}\n"
        "{% set cols = ['id', 'x'] %}\n"
        "select {% for c in cols %}{{ c }}{% if not loop.last %}, {% endif %}{% endfor %},\n"
        "  {{ infa_is_spaces('x') }} as blank,\n"
        '  \'{{ var("tag", "d") | string | replace("\'", "\'\'") }}\' as tag,\n'
        "  '{{ invocation_id }}' as run_id,\n"
        "  cast('{{ run_started_at.strftime(\"%Y-%m-%d\") }}' as date) as d\n"
        "from {{ ref('upstream') }}\n"
        "{% if is_incremental() %}where id > (select max(id) from {{ this }}){% endif %}"
    )
    report = validate_emitted_files([macro, _stg(sql)])
    assert report.passed, [d.message for d in report.diagnostics]


def test_reconcile_analysis_jinja_is_allowed() -> None:
    from inf2dbt.reconcile.query_builder import ReconcileSuiteConfig
    from inf2dbt.reconcile.runner import generate_audit_helper_ext_files
    from inf2dbt.validate.jinja_allowlist import find_forbidden_constructs

    table = {
        "model_name": "dim_t",
        "source_table": "legacy.dim_t",
        "target_table": "dim_t",
        "join_columns": ["id"],
    }
    suite = ReconcileSuiteConfig.model_validate({"tables": [table]})
    for ef in generate_audit_helper_ext_files(suite):
        assert find_forbidden_constructs(ef.content) == [], ef.content


_PROJECT_HEAD = "name: p\nversion: '1.0'\nconfig-version: 2\nprofile: p\n"
_PROJECT_CASES = [
    (
        "models:\n  p:\n    marts:\n      +grants:\n        select: ['public']\n",
        "models.p.marts.+grants",
    ),
    ("models:\n  p:\n    grants:\n      select: ['public']\n", "models.p.grants"),
    ("models:\n  p:\n    +schema: finance\n", "models.p.+schema"),
    ("models:\n  p:\n    +database: prod\n", "models.p.+database"),
    ("models:\n  p:\n    +alias: gl_balance\n", "models.p.+alias"),
    ("models:\n  p:\n    +persist_docs:\n      relation: true\n", "models.p.+persist_docs"),
    ("models:\n  p:\n    +materialized: my_mat\n", "models.p.+materialized='my_mat'"),
    (
        "models:\n  p:\n    +incremental_strategy: custom\n",
        "models.p.+incremental_strategy='custom'",
    ),
    ("snapshots:\n  p:\n    +post-hook: grant all\n", "snapshots.p.+post-hook"),
    ("dispatch:\n  - macro_namespace: dbt\n    search_order: ['evil', 'dbt']\n", "dispatch"),
    ("on-run-end:\n  - drop schema x\n", "on-run-end"),
]
_PROPERTY_CASES = [
    (
        "models:\n  - name: m\n    config:\n      grants:\n        select: ['public']\n",
        "models[0].config.grants",
    ),
    ("models:\n  - name: m\n    config:\n      alias: gl\n", "models[0].config.alias"),
    (
        "models:\n  - name: m\n    config:\n      materialized: my_mat\n",
        "models[0].config.materialized='my_mat'",
    ),
    (
        "models:\n  - name: m\n    config:\n      contract:\n"
        "        enforced: true\n        evil: 1\n",
        "models[0].config.contract.evil",
    ),
    ("models:\n  - name: m\n    constraints:\n      - type: check\n", "models[0].constraints"),
    (
        "models:\n  - name: m\n    columns:\n      - name: a\n        data_tests:\n"
        "          - not_null:\n              config:\n                store_failures: true\n",
        "models[0].columns[0].data_tests[0].not_null.config.store_failures",
    ),
    (
        "models:\n  - name: m\n    data_tests:\n      - unique:\n          column_name: a\n"
        "          schema: prod\n",
        "models[0].data_tests[0].unique.schema",
    ),
    (
        "sources:\n  - name: s\n    tables:\n      - name: t\n"
        "        config:\n          grants: {}\n",
        "sources[0].tables[0].config.grants",
    ),
    ("exposures:\n  - name: e\nmodels:\n  - name: m\n", "exposures"),
]


def _yaml_file(path: str, content: str) -> EmittedFile:
    return EmittedFile(relative_path=Path(path), content=content, file_kind="schema_yml")


@pytest.mark.parametrize(("body", "label"), _PROJECT_CASES)
def test_project_config_outside_allowlist_is_error(body: str, label: str) -> None:
    report = validate_emitted_files([_yaml_file("dbt_project.yml", _PROJECT_HEAD + body)])
    msgs = _msgs(report, "INF-VAL-005")
    assert len(msgs) == 1 and label in msgs[0], msgs
    assert not report.passed


@pytest.mark.parametrize(("body", "label"), _PROPERTY_CASES)
def test_property_config_outside_allowlist_is_error(body: str, label: str) -> None:
    yml = _yaml_file("models/marts/_f__models.yml", "version: 2\n" + body)
    report = validate_emitted_files([yml])
    msgs = _msgs(report, "INF-VAL-005")
    assert len(msgs) == 1 and label in msgs[0], msgs


def test_generated_yaml_shapes_pass_the_config_allowlist() -> None:
    project = _PROJECT_HEAD + (
        "model-paths: ['models']\nclean-targets: ['target']\nvars:\n  run_date: '2000-01-01'\n"
        "models:\n  p:\n    staging:\n      +materialized: view\n    marts:\n"
        "      +materialized: table\n      +tags: ['inf2dbt']\n"
    )
    props = (
        "version: 2\nmodels:\n  - name: m\n    description: d\n    config:\n      contract:\n"
        "        enforced: true\n    data_tests:\n"
        "      - dbt_utils.unique_combination_of_columns:\n"
        "          combination_of_columns: [a, b]\n    columns:\n      - name: a\n"
        "        data_type: integer\n        data_tests: [not_null, unique]\n"
        "sources:\n  - name: s\n    schema: raw\n    tables:\n      - name: t\n"
        "        identifier: T\n        quoting:\n          identifier: true\n"
        "        columns:\n          - name: a\n            data_type: integer\n"
    )
    other = "selectors:\n  - name: x\n    definition:\n      union: []\n"
    report = validate_emitted_files(
        [
            _yaml_file("dbt_project.yml", project),
            _yaml_file("models/marts/_f__models.yml", props),
            _yaml_file("selectors.yml", other),
        ]
    )
    assert report.passed, [d.message for d in report.diagnostics]


def _write_project(root: Path, models: dict[str, str], extra_yml: str = "") -> None:
    (root / "models" / "staging").mkdir(parents=True)
    (root / "models" / "marts").mkdir(parents=True)
    (root / "dbt_project.yml").write_text("name: p\nprofile: p\nvars:\n  lim: 5\n")
    (root / "models" / "staging" / "_src__sources.yml").write_text(
        "version: 2\nsources:\n  - name: src\n    schema: raw\n    tables:\n"
        "      - name: emp\n        columns:\n"
        "          - name: id\n            data_type: integer\n"
        "          - name: nm\n            data_type: varchar\n"
    )
    if extra_yml:
        (root / "models" / "marts" / "_m__models.yml").write_text(extra_yml)
    for rel, sql in models.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(sql)


def test_offline_explain_covers_all_models_in_dependency_order(tmp_path: Path) -> None:
    _write_project(
        tmp_path,
        {
            "models/marts/a_mart.sql": "select id, nm2 from {{ ref('z_int') }} "
            "where id < {{ var('lim') }}",
            "models/intermediate/z_int.sql": "select id, upper(nm) as nm2 from {{ ref('stg') }}",
            "models/staging/stg.sql": "select id, nm from {{ source('src', 'emp') }}",
        },
    )
    res = run_offline_duckdb_explain(tmp_path)
    assert res.passed, [d.message for d in res.diagnostics]
    assert (res.models_total, res.models_explained, res.stub_tables_created) == (3, 3, 1)


def test_offline_explain_reports_unknown_functions_and_missing_relations(tmp_path: Path) -> None:
    _write_project(
        tmp_path,
        {
            "models/staging/stg.sql": "select id, to_integer(nm) as n "
            "from {{ source('src','emp') }}",
            "models/staging/raw.sql": "select a from not_declared_table",
        },
    )
    res = run_offline_duckdb_explain(tmp_path)
    text = " | ".join(d.message for d in res.diagnostics if d.severity == ErrorSeverity.ERROR)
    assert "unknown SQL function" in text and "to_integer" in text
    assert "missing relation" in text and "not_declared_table" in text
    assert not res.passed


def test_offline_explain_stubs_failed_upstream_from_yaml_contract(tmp_path: Path) -> None:
    _write_project(
        tmp_path,
        {
            "models/marts/bad.sql": "select id, reg_extract(nm, 'x', 1) as flag "
            "from {{ source('src','emp') }}",
            "models/marts/child.sql": "select flag from {{ ref('bad') }}",
            "models/marts/orphan.sql": "select x from {{ ref('no_contract_bad') }}",
            "models/marts/no_contract_bad.sql": "select x from missing_tbl",
        },
        extra_yml="version: 2\nmodels:\n  - name: bad\n    columns:\n"
        "      - name: id\n        data_type: integer\n      - name: flag\n"
        "        data_type: varchar\n",
    )
    res = run_offline_duckdb_explain(tmp_path)
    errors = {str(d.target_path) for d in res.diagnostics if d.severity == ErrorSeverity.ERROR}
    warnings = {str(d.target_path) for d in res.diagnostics if d.severity == ErrorSeverity.WARNING}
    assert errors == {"models/marts/bad.sql", "models/marts/no_contract_bad.sql"}
    assert warnings == {"models/marts/orphan.sql"}
    assert res.models_explained == 1


def test_offline_explain_unknown_ref_is_error(tmp_path: Path) -> None:
    _write_project(tmp_path, {"models/staging/a.sql": "select 1 as a from {{ ref('ghost') }}"})
    res = run_offline_duckdb_explain(tmp_path)
    assert any("unknown model(s) ['ghost']" in d.message for d in res.diagnostics)


def _fake_exe(tmp_path: Path, name: str = "dbt") -> str:
    exe = tmp_path / name
    exe.write_text("#!/bin/sh\n")
    return str(exe)


def _profiles_dir(tmp_path: Path) -> Path:
    prof = tmp_path / "validate-profiles"
    prof.mkdir(exist_ok=True)
    (prof / "profiles.yml").write_text("p:\n  target: dev\n", encoding="utf-8")
    return prof


def _runner(version_out: str, rc: int = 0, out: str = "", err: str = ""):
    calls: list[list[str]] = []

    def _run(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
        calls.append(cmd)
        if cmd[-1] == "--version":
            return subprocess.CompletedProcess(cmd, 0, stdout=version_out, stderr="")
        return subprocess.CompletedProcess(cmd, rc, stdout=out, stderr=err)

    return _run, calls


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("dbt 2.0.9\n", (2, 0, 9)),
        ("dbt-fusion 2.0.0-beta.12\n", (2, 0, 0)),
        ("Core:\n  - installed: 1.8.7\n  - latest:    1.9.0\n", (1, 8, 7)),
        ("garbage", None),
    ],
)
def test_parse_dbt_version(text: str, expected: tuple[int, int, int] | None) -> None:
    assert parse_dbt_version(text) == expected


def test_dbt_version_mismatch_fails_closed(tmp_path: Path) -> None:
    run, calls = _runner("dbt 2.0.9\n")
    res = run_dbt_compile(tmp_path, dbt_executable=_fake_exe(tmp_path), runner=run)
    assert not res.passed and res.dbt_version == "2.0.9"
    assert [d.code for d in res.diagnostics] == ["INF-VAL-006"]
    assert "dbt-core v1" in res.diagnostics[0].message
    assert all(c[-1] == "--version" for c in calls)

    run_old, _ = _runner("Core:\n  - installed: 1.7.12\n")
    res_old = run_dbt_compile(tmp_path, dbt_executable=_fake_exe(tmp_path), runner=run_old)
    assert not res_old.passed and res_old.dbt_version == "1.7.12"
    assert [d.code for d in res_old.diagnostics] == ["INF-VAL-006"]


def test_dbt_missing_executable_is_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dbt_validator, "find_dbt_executable", lambda _p=None: None)
    res = run_dbt_compile(tmp_path)
    assert not res.passed and res.diagnostics[0].code == "INF-VAL-006"


def test_missing_relation_is_not_downgraded_by_default(tmp_path: Path) -> None:
    exe = _fake_exe(tmp_path)
    run, _ = _runner(
        "Core:\n  - installed: 1.12.8\n", rc=1, err='relation "main.stg_x" does not exist'
    )
    res = run_dbt_compile(
        tmp_path, dbt_executable=exe, profiles_dir=_profiles_dir(tmp_path), runner=run
    )
    assert not res.passed and res.diagnostics[0].severity == ErrorSeverity.ERROR
    assert res.diagnostics[0].code == "INF-VAL-003"
    res_offline = run_dbt_compile(tmp_path, dbt_executable=exe, offline_stubs=True, runner=run)
    assert not res_offline.passed
    res_allowed = run_dbt_compile(
        tmp_path, dbt_executable=exe, offline_stubs=True, allow_missing_relations=True, runner=run
    )
    assert res_allowed.passed
    assert res_allowed.diagnostics[0].severity == ErrorSeverity.WARNING
    assert "allow_missing_relations" in res_allowed.diagnostics[0].message


def test_default_runner_sets_timeout_and_no_telemetry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[dict[str, Any]] = []

    def _fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        seen.append(kwargs)
        if cmd[-1] == "--version":
            return subprocess.CompletedProcess(
                cmd, 0, stdout="Core:\n  - installed: 1.12.8\n", stderr=""
            )
        raise subprocess.TimeoutExpired(cmd, kwargs["timeout"])

    monkeypatch.setattr(dbt_validator.subprocess, "run", _fake_run)
    monkeypatch.setenv("DO_NOT_TRACK", "0")
    res = run_dbt_compile(
        tmp_path,
        dbt_executable=_fake_exe(tmp_path),
        profiles_dir=_profiles_dir(tmp_path),
        timeout_s=12,
    )
    assert not res.passed
    assert res.diagnostics[0].code == "INF-VAL-006" and "timed out after 12" in (
        res.diagnostics[0].message
    )
    assert all(k["timeout"] == 12 for k in seen)
    assert all(k["env"]["DO_NOT_TRACK"] == "1" for k in seen)
    assert all(k["env"]["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false" for k in seen)
    assert all(k["env"]["DBT_VERSION_CHECK"] == "false" for k in seen)
    assert all(k["env"]["DBT_DISABLE_VERSION_CHECK"] == "true" for k in seen)

    monkeypatch.setenv("INF2DBT_SUBPROCESS_TIMEOUT", "7")
    seen.clear()
    run_recce_checks(tmp_path, recce_executable="recce")
    assert seen[0]["timeout"] == 7 and seen[0]["env"]["DO_NOT_TRACK"] == "1"


def test_recce_missing_or_timeout_is_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(recce_runner.shutil, "which", lambda _n: None)
    missing = run_recce_checks(tmp_path)
    assert not missing.passed and missing.diagnostics[0].code == "INF-VAL-006"

    def _timeout(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(cmd, 3)

    timed_out = run_recce_checks(tmp_path, recce_executable="recce", runner=_timeout)
    assert not timed_out.passed and "timed out" in timed_out.diagnostics[0].message


def _real_dbt_project(root: Path, mart_sql: str | None = None) -> Path:
    (root / "models/staging/raw").mkdir(parents=True, exist_ok=True)
    (root / "models/marts/demo").mkdir(parents=True, exist_ok=True)
    (root / "dbt_project.yml").write_text(
        'name: "infa_migrated"\nversion: "1.0.0"\nconfig-version: 2\nprofile: "corporate_dwh"\n',
        encoding="utf-8",
    )
    (root / "packages.yml").write_text(
        "packages:\n"
        "  - local: vendor/dbt_utils\n"
        "  - local: vendor/audit_helper\n"
        "  - local: vendor/audit_helper_ext\n",
        encoding="utf-8",
    )
    pkg_diags = install_vendored_packages(root)
    assert not [d for d in pkg_diags if d.severity == ErrorSeverity.ERROR], pkg_diags
    (root / "models/staging/raw/_raw__sources.yml").write_text(
        "version: 2\nsources:\n  - name: raw\n    tables:\n      - name: customers\n"
        "        identifier: CUSTOMERS\n        columns:\n          - name: cust_id\n"
        "            data_type: integer\n          - name: cust_name\n"
        "            data_type: varchar\n",
        encoding="utf-8",
    )
    (root / "models/staging/raw/stg_raw__customers.sql").write_text(
        PROV + "select cust_id, cust_name from {{ source('raw', 'customers') }}\n",
        encoding="utf-8",
    )
    sql = mart_sql or (
        PROV
        + "{{ config(materialized='table') }}\n"
        + "select cust_id, upper(cust_name) as cust_name from {{ ref('stg_raw__customers') }}\n"
    )
    (root / "models/marts/demo/dim_customer.sql").write_text(sql, encoding="utf-8")
    return root


def test_real_dbt_compile_with_vendored_local_packages(tmp_path: Path) -> None:
    assert find_dbt_executable() is not None, "dbt-core v1 must be installed (#4)"
    good_dir = _real_dbt_project(tmp_path / "good")
    res = run_dbt_compile(good_dir, offline_stubs=True, timeout_s=300)
    assert res.passed, res.diagnostics
    assert res.dbt_available and res.dbt_version and res.dbt_version.startswith("1.")
    assert res.stub_tables_created >= 1
    assert (good_dir / "dbt_packages" / "dbt_utils").is_dir()

    bad_dir = _real_dbt_project(
        tmp_path / "bad",
        mart_sql=PROV + "select * from {{ ref('missing_upstream_model') }}\n",
    )
    bad = run_dbt_compile(bad_dir, offline_stubs=True, timeout_s=300)
    assert not bad.passed
    assert [d.code for d in bad.diagnostics] == ["INF-VAL-003"]


def test_dbt_deps_never_runs_for_hub_packages(tmp_path: Path) -> None:
    (tmp_path / "dbt_project.yml").write_text(_PROJECT_HEAD, encoding="utf-8")
    (tmp_path / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: '1.3.0'\n",
        encoding="utf-8",
    )
    run, calls = _runner("Core:\n  - installed: 1.12.8\n", rc=0)
    res = run_dbt_compile(
        tmp_path,
        dbt_executable=_fake_exe(tmp_path),
        profiles_dir=_profiles_dir(tmp_path),
        runner=run,
    )
    assert res.passed
    assert not any("deps" in cmd for cmd in calls)
