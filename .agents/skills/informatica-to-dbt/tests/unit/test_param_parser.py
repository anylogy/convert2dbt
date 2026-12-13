from __future__ import annotations

from pathlib import Path

from inf2dbt.ingest.param_parser import ParameterStore, resolve_mapping_params
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml


def test_parameter_scope_precedence(tmp_path: Path) -> None:
    par_file = tmp_path / "workflow.par"
    par_file.write_text(
        """
# Global defaults
[Global]
$$VAR100=GLOBAL_VAL
$DBConnection_SRC=ORA_GLOBAL

[Conversion_From_Infa]
$$VAR100=FOLDER_VAL

[Conversion_From_Infa.WF:wf_m_employees_load]
$$VAR100=WF_VAL

[Conversion_From_Infa.WF:wf_m_employees_load.ST:s_m_employees_load]
$$VAR100=SESSION_VAL
$$VAR200=999
""",
        encoding="utf-8",
    )

    store = ParameterStore()
    store.load_file(par_file)

    assert (
        store.resolve(
            "$$VAR100",
            folder="Conversion_From_Infa",
            workflow="wf_m_employees_load",
            session="s_m_employees_load",
        )
        == "SESSION_VAL"
    )
    assert (
        store.resolve(
            "$$VAR100",
            folder="Conversion_From_Infa",
            workflow="wf_m_employees_load",
        )
        == "WF_VAL"
    )
    assert store.resolve("$$VAR100", folder="Conversion_From_Infa") == "FOLDER_VAL"
    assert store.resolve("$$VAR100") == "GLOBAL_VAL"
    assert (
        store.resolve(
            "$DBConnection_SRC",
            folder="Conversion_From_Infa",
            workflow="wf_m_employees_load",
            session="s_m_employees_load",
        )
        == "ORA_GLOBAL"
    )


def test_resolve_mapping_params_defaults_and_missing_inf_ing_002(
    employees_xml_path: Path,
) -> None:
    bundle = split_powermart_xml(load_powermart_xml(employees_xml_path))
    mapping = bundle.mappings[0]

    resolved, diags = resolve_mapping_params(mapping, None)
    assert resolved["$$VAR100"] == "ABCDE"
    assert resolved["$$VAR200"] == "200"
    assert diags == []

    mapping_with_unbound = mapping.model_copy(
        update={
            "session_overrides": {
                "SQ_Employees": {"connection:Relational": "$DBConnection_HR"}
            }
        }
    )
    resolved2, diags2 = resolve_mapping_params(mapping_with_unbound, ParameterStore())
    assert "$DBConnection_HR" not in resolved2
    assert len(diags2) == 1
    assert diags2[0].code == "INF-ING-002"
