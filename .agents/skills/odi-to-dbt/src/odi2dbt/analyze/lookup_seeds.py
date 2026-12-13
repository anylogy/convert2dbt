"""Fail-closed classifier and scaffold helpers for ODI delimited FILE Lookup seeds."""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from odi2dbt.models.ir import ComponentIR, KnowledgeModuleIR, MappingIR

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_UNICODE_ESC_RE = re.compile(r"^\\u([0-9a-fA-F]{4})$")
_HEX_ESC_RE = re.compile(r"^0x([0-9a-fA-F]{2})$", re.IGNORECASE)
_OCTAL_ESC_RE = re.compile(r"^\\([0-7]{3})$")
_FILE_EXTENSIONS = frozenset({".csv", ".tsv", ".txt", ".dat", ".psv"})
_FIXED_FORMATS = frozenset({"F", "FIXED", "FIXED_WIDTH", "FIXEDWIDTH", "VSAM"})
_DELIMITED_FORMATS = frozenset({"D", "DELIMITED"})
_DISALLOWED_SEED_KM_KEYWORDS = ("SQOOP", "HIVE-HBASE", "SPARK", "TO FILE", "ODBC", "JDBC")


def _slugify(name: str) -> str:
    cleaned = _NON_ALNUM_RE.sub("_", (name or "").strip().lower()).strip("_")
    return cleaned or "unnamed"


def _norm_prop_key(name: str) -> str:
    return re.sub(r"[\s-]+", "_", name.strip().upper())


def is_file_component(comp: ComponentIR) -> bool:
    """True when an ODI component represents a FILE datastore."""
    return comp.comp_type.upper() == "FILE" or (comp.technology or "").upper() == "FILE"


def is_fixed_width_file_component(comp: ComponentIR) -> bool:
    """True when a FILE component explicitly declares fixed-width or VSAM format."""
    if not is_file_component(comp):
        return False
    props = {_norm_prop_key(k): (v or "").strip().upper() for k, v in comp.properties.items()}
    return props.get("FILE_FORMAT", "") in _FIXED_FORMATS


def is_seed_compatible_file_km(km: KnowledgeModuleIR) -> bool:
    """True when a Knowledge Module is a plain SQL/File-load KM safe to replace with a dbt seed."""
    if km.has_non_sql_steps:
        return False
    if km.km_type == "JKM" or km.options.get("JOURNALIZED_DATA_ONLY", "").lower() == "true":
        return False
    km_up = km.name.upper()
    if any(kw in km_up for kw in _DISALLOWED_SEED_KM_KEYWORDS):
        return False
    return km.km_type in ("LKM", "XKM") and (
        "FILE TO " in km_up or "FILE EXTRACT" in km_up or "FILE" in km_up
    )


def decode_delimiter(raw: str | None) -> tuple[str | None, str | None]:
    """Decode ODI SnpTable FileSepField (e.g. ``\\u002c``, ``\\t``, ``|``) to one CSV char."""
    if raw is None or raw == "":
        return ",", None
    if raw == "\\t":
        return "\t", None
    m_uni = _UNICODE_ESC_RE.match(raw)
    if m_uni:
        ch = chr(int(m_uni.group(1), 16))
        if ch in ("\r", "\n", "\x00"):
            return None, f"delimiter {raw!r} decodes to a line-break or NUL character"
        return ch, None
    m_hex = _HEX_ESC_RE.match(raw)
    if m_hex:
        ch = chr(int(m_hex.group(1), 16))
        if ch in ("\r", "\n", "\x00"):
            return None, f"delimiter {raw!r} decodes to a line-break or NUL character"
        return ch, None
    m_oct = _OCTAL_ESC_RE.match(raw)
    if m_oct:
        ch = chr(int(m_oct.group(1), 8))
        if ch in ("\r", "\n", "\x00"):
            return None, f"delimiter {raw!r} decodes to a line-break or NUL character"
        return ch, None
    if len(raw) != 1:
        return None, f"multi-character delimiter {raw!r} is not supported by dbt CSV seeds"
    if raw in ("\r", "\n", "\x00"):
        return None, f"delimiter {raw!r} cannot be a line-break or NUL character"
    return raw, None


def normalize_seed_name(raw_name: str, fallback: str) -> tuple[str | None, str | None]:
    """Return ``lkp_<slug>`` from an ODI FILE table/resource name, or an error."""
    cleaned = raw_name.strip() or fallback.strip()
    if "\x00" in cleaned:
        return None, f"FILE resource name {raw_name!r} contains a NUL byte"
    parts = [p for p in re.split(r"[/\\]+", cleaned) if p]
    if any(p == ".." for p in parts):
        return None, f"FILE resource name {raw_name!r} contains path traversal ('..')"
    leaf = parts[-1] if parts else cleaned
    stem = leaf
    dot_idx = leaf.rfind(".")
    if dot_idx > 0 and leaf[dot_idx:].lower() in _FILE_EXTENSIONS:
        stem = leaf[:dot_idx]
    slug = _slugify(stem)
    if slug in ("unnamed", "lkp"):
        slug = _slugify(fallback)
    seed_name = slug if slug.startswith("lkp_") else f"lkp_{slug}"
    return seed_name, None


def render_seed_csv_header(columns: Sequence[str], *, delimiter: str = ",") -> str:
    """Render a header-only delimited CSV string for dbt seed scaffolding."""
    buf = io.StringIO()
    writer = csv.writer(buf, delimiter=delimiter, lineterminator="\n")
    writer.writerow(list(columns))
    return buf.getvalue()


def _cp_prop(comp: ComponentIR, cp_name: str, key: str) -> str:
    want = _norm_prop_key(key)
    for k, v in (comp.cp_properties.get(cp_name) or {}).items():
        if _norm_prop_key(k) == want:
            return (v or "").strip()
    return ""


def _component_inputs(mapping: MappingIR, comp_name: str) -> list[tuple[str, str]]:
    pairs = {(c.from_comp, c.to_cp) for c in mapping.connections if c.to_comp == comp_name}

    def _key(p: tuple[str, str]) -> tuple[int, str]:
        digits = re.findall(r"\d+", p[1])
        return (int(digits[-1]) if digits else 0, p[1])

    return sorted(pairs, key=_key)


def order_lookup_inputs(
    comp: ComponentIR, ins: list[tuple[str, str]]
) -> tuple[tuple[str, str] | None, tuple[str, str] | None, str | None]:
    """Resolve ``(driver_input, lookup_input)`` from connector-point roles, names, or order."""
    if len(ins) != 2:
        return None, None, f"lookup needs 2 inputs, found {len(ins)}"
    roles: list[tuple[tuple[str, str], str]] = []
    for pair in ins:
        role = (
            _cp_prop(comp, pair[1], "JOIN_INPUT_ROLE")
            or _cp_prop(comp, pair[1], "LOOKUP_INPUT_ROLE")
        ).upper()
        if role:
            if role in ("DRIVER", "LEFT"):
                role = "DRIVER"
            elif role in ("LOOKUP", "RIGHT"):
                role = "LOOKUP"
            else:
                return None, None, f"unknown lookup input role '{role}' on {pair[1]}"
        roles.append((pair, role))

    if any(r for _, r in roles):
        (p0, r0), (p1, r1) = roles
        if r0 == r1:
            return None, None, f"conflicting lookup input role: both {p0[1]} and {p1[1]} are marked {r0}"
        if r0 == "LOOKUP" or r1 == "DRIVER":
            return p1, p0, None
        return p0, p1, None

    drv = next((p for p in ins if "DRIVER" in p[1].upper()), None)
    lkp = next((p for p in ins if "LOOKUP" in p[1].upper()), None)
    if drv is not None and lkp is not None and drv != lkp:
        return drv, lkp, None
    return ins[0], ins[1], None


@dataclass(frozen=True)
class FileLookupSeedSpec:
    """Resolved dbt seed target for an eligible ODI delimited FILE lookup datastore."""

    comp_name: str
    seed_name: str
    folder_slug: str
    seed_rel_path: Path
    seeds_yml_rel_path: Path
    source_filename: str
    delimiter: str


@dataclass(frozen=True)
class FileLookupAssessment:
    """Classification result for an ODI FILE component."""

    is_file: bool
    eligible_for_seed: bool
    spec: FileLookupSeedSpec | None = None
    reasons: tuple[str, ...] = ()


def assess_file_lookup_component(mapping: MappingIR, comp: ComponentIR) -> FileLookupAssessment:
    """Classify an ODI FILE component as an eligible lookup dbt seed or fail-closed OFFLOAD_ETL."""
    if not is_file_component(comp):
        return FileLookupAssessment(is_file=False, eligible_for_seed=False)

    reasons: list[str] = []
    if comp.role != "SOURCE":
        reasons.append(f"FILE component '{comp.name}' has role {comp.role}; only SOURCE lookup files can be seeds")
        return FileLookupAssessment(is_file=True, eligible_for_seed=False, reasons=tuple(reasons))

    out_conns = [c for c in mapping.connections if c.from_comp == comp.name]
    if not out_conns:
        reasons.append(f"FILE datastore '{comp.name}' has no outgoing connection to a LOOKUP component")
    else:
        comps_by_name = {c.name: c for c in mapping.components}
        for conn in out_conns:
            dst = comps_by_name.get(conn.to_comp)
            if dst is None or dst.comp_type.upper() != "LOOKUP":
                reasons.append(
                    f"FILE datastore '{comp.name}' feeds non-LOOKUP component '{conn.to_comp}'; "
                    "non-lookup FILE sources remain routed to OFFLOAD_ETL"
                )
                continue
            ins = _component_inputs(mapping, dst.name)
            _drv, lkp, role_err = order_lookup_inputs(dst, ins)
            if role_err or lkp is None or lkp != (comp.name, conn.to_cp):
                reasons.append(
                    f"FILE datastore '{comp.name}' does not feed the lookup input of LOOKUP '{dst.name}'"
                )

    for km in comp.knowledge_modules:
        if not is_seed_compatible_file_km(km):
            reasons.append(
                f"FILE datastore '{comp.name}' uses incompatible Knowledge Module '{km.name}' "
                f"(type={km.km_type}, non_sql={km.has_non_sql_steps})"
            )

    props = {_norm_prop_key(k): (v or "").strip() for k, v in comp.properties.items()}
    fmt = props.get("FILE_FORMAT", "").upper()
    if fmt in _FIXED_FORMATS:
        reasons.append(
            f"fixed-width/VSAM FILE datastore '{comp.name}' (FILE_FORMAT={fmt!r}) "
            "cannot be scaffolded as a dbt seed; route to OFFLOAD_ETL"
        )
    elif fmt not in _DELIMITED_FORMATS:
        reasons.append(
            f"FILE datastore '{comp.name}' lacks delimited FILE_FORMAT ('D'/'DELIMITED'); "
            "fail closed to OFFLOAD_ETL"
        )

    delimiter = ","
    if fmt in _DELIMITED_FORMATS:
        raw_sep = props.get("FILE_SEP_FIELD")
        parsed_delim, delim_err = decode_delimiter(raw_sep)
        if delim_err or parsed_delim is None:
            reasons.append(delim_err or "invalid FILE_SEP_FIELD delimiter")
        else:
            delimiter = parsed_delim
        dec_sep = props.get("FILE_DEC_SEP", "")
        if dec_sep and dec_sep != ".":
            reasons.append(
                f"FILE datastore '{comp.name}' uses non-dot decimal separator {dec_sep!r}"
            )
        enc_field = props.get("FILE_ENC_FIELD", "")
        if enc_field and enc_field != '"':
            reasons.append(
                f"FILE datastore '{comp.name}' uses non-double-quote text enclosure {enc_field!r}"
            )
        first_row = props.get("FILE_FIRST_ROW", "")
        if first_row:
            try:
                first_row_n = int(first_row)
            except ValueError:
                reasons.append(
                    f"FILE datastore '{comp.name}' has non-integer FILE_FIRST_ROW={first_row!r}"
                )
            else:
                if first_row_n < 0 or first_row_n > 1:
                    reasons.append(
                        f"FILE datastore '{comp.name}' skips {first_row_n} heading rows "
                        "(FILE_FIRST_ROW > 1); dbt CSV seeds expect a single header row"
                    )
        null_val = props.get("FILE_NULL_VALUE", "")
        if null_val:
            reasons.append(
                f"FILE datastore '{comp.name}' sets custom FILE_NULL_VALUE={null_val!r}"
            )

    if not comp.attributes:
        reasons.append(
            f"FILE datastore '{comp.name}' has no attributes to build a seed CSV header or column_types"
        )

    raw_name = (comp.table_name or comp.name).strip()
    seed_name, name_err = normalize_seed_name(raw_name, comp.name)
    if name_err or seed_name is None:
        reasons.append(name_err or "could not derive a valid dbt seed name")

    if reasons:
        return FileLookupAssessment(is_file=True, eligible_for_seed=False, reasons=tuple(reasons))

    assert seed_name is not None
    folder_slug = _slugify(mapping.folder_name or mapping.project_name or "default")
    spec = FileLookupSeedSpec(
        comp_name=comp.name,
        seed_name=seed_name,
        folder_slug=folder_slug,
        seed_rel_path=Path("seeds") / folder_slug / f"{seed_name}.csv",
        seeds_yml_rel_path=Path("seeds") / folder_slug / "_seeds.yml",
        source_filename=raw_name,
        delimiter=delimiter,
    )
    return FileLookupAssessment(is_file=True, eligible_for_seed=True, spec=spec)


def mapping_lookup_seeds(mapping: MappingIR) -> dict[str, FileLookupSeedSpec]:
    """Return ``{component_name: FileLookupSeedSpec}`` for eligible FILE lookup seeds in ``mapping``."""
    out: dict[str, FileLookupSeedSpec] = {}
    for comp in mapping.components:
        res = assess_file_lookup_component(mapping, comp)
        if res.eligible_for_seed and res.spec is not None:
            out[comp.name] = res.spec
    return out


def lookup_components_reading_seed_files(
    mapping: MappingIR, seed_comp_names: frozenset[str]
) -> frozenset[str]:
    """Return LOOKUP component names whose lookup input is one of ``seed_comp_names``."""
    if not seed_comp_names:
        return frozenset()
    out: set[str] = set()
    for comp in mapping.components:
        if comp.comp_type.upper() != "LOOKUP":
            continue
        ins = _component_inputs(mapping, comp.name)
        _drv, lkp, err = order_lookup_inputs(comp, ins)
        if not err and lkp is not None and lkp[0] in seed_comp_names:
            out.add(comp.name)
    return frozenset(out)
