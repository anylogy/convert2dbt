"""Fail-closed classifier and scaffold helpers for delimited flat-file Lookup seeds."""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from inf2dbt.ingest.session_overrides import (
    get_attr_ci,
    merged_node_attrs,
    substitute_override_params,
)
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_UNICODE_ESC_RE = re.compile(r"^\\u([0-9a-fA-F]{4})$")
_HEX_ESC_RE = re.compile(r"^0x([0-9a-fA-F]{2})$", re.IGNORECASE)
_OCTAL_ESC_RE = re.compile(r"^\\([0-7]{3})$")
_FLATFILE_EXTENSIONS = frozenset({".csv", ".tsv", ".txt", ".dat", ".psv"})
_ALLOWED_QUOTE_MODES = frozenset({"", "DOUBLE", "NONE"})


def _slugify(name: str) -> str:
    cleaned = _NON_ALNUM_RE.sub("_", (name or "").strip().lower()).strip("_")
    return cleaned or "unnamed"


def is_lookup_table_port(port: PortIR) -> bool:
    """True when a Lookup Procedure port represents a column on the lookup table itself."""
    raw = (port.raw_port_type or "").upper()
    if "LOOKUP" in raw or "RETURN" in raw:
        return True
    return port.port_type in ("LOOKUP", "RETURN", "OUTPUT")


def decode_delimiter(raw: str | None) -> tuple[str | None, str | None]:
    """Decode a PowerCenter flat-file delimiter into a single CSV character, or return error."""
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
        return None, (
            f"multi-character delimiter {raw!r} is not supported by dbt CSV seeds; "
            "route to OFFLOAD_ETL"
        )
    if raw in ("\r", "\n", "\x00"):
        return None, f"delimiter {raw!r} cannot be a line-break or NUL character"
    return raw, None


def normalize_seed_name(raw_name: str, fallback: str) -> tuple[str | None, str | None]:
    """Return ``lkp_<slug>`` from a flat-file lookup filename/table name, or an error."""
    cleaned = raw_name.strip()
    if not cleaned:
        cleaned = fallback.strip()
    if "\x00" in cleaned:
        return None, f"lookup filename {raw_name!r} contains a NUL byte"
    parts = [p for p in re.split(r"[/\\]+", cleaned) if p]
    if any(p == ".." for p in parts):
        return None, f"lookup filename {raw_name!r} contains path traversal ('..')"
    leaf = parts[-1] if parts else cleaned
    stem = leaf
    dot_idx = leaf.rfind(".")
    if dot_idx > 0 and leaf[dot_idx:].lower() in _FLATFILE_EXTENSIONS:
        stem = leaf[:dot_idx]
    slug = _slugify(stem)
    if slug == "unnamed":
        slug = _slugify(fallback)
    if slug == "lkp":
        slug = _slugify(fallback)
    seed_name = slug if slug.startswith("lkp_") else f"lkp_{slug}"
    return seed_name, None


def render_seed_csv_header(columns: Sequence[str], *, delimiter: str = ",") -> str:
    """Render a header-only delimited CSV string for dbt seed scaffolding."""
    buf = io.StringIO()
    writer = csv.writer(buf, delimiter=delimiter, lineterminator="\n")
    writer.writerow(list(columns))
    return buf.getvalue()


@dataclass(frozen=True)
class FlatFileLookupAssessment:
    """Classification result for a PowerCenter Lookup Procedure node."""

    is_flat_file: bool
    eligible_for_seed: bool
    seed_name: str | None = None
    folder_slug: str | None = None
    seed_rel_path: Path | None = None
    seeds_yml_rel_path: Path | None = None
    source_filename: str = ""
    delimiter: str = ","
    offload_trigger: str | None = None
    block_reasons: tuple[str, ...] = ()


def assess_flatfile_lookup(
    mapping: MappingIR | None,
    node: NodeIR,
    *,
    folder_name: str | None = None,
) -> FlatFileLookupAssessment:
    """Classify a Lookup Procedure node as relational, delimited seed, or fail-closed offload."""
    if node.node_type != "Lookup Procedure":
        return FlatFileLookupAssessment(is_flat_file=False, eligible_for_seed=False)

    attrs = merged_node_attrs(mapping, node) if mapping is not None else dict(node.attributes)
    src_type = get_attr_ci(attrs, "Source Type").strip().lower()
    if src_type not in ("flat file", "flatfile"):
        return FlatFileLookupAssessment(is_flat_file=False, eligible_for_seed=False)

    reasons: list[str] = []
    offload_trigger: str | None = None

    def _set_offload(trigger: str) -> None:
        nonlocal offload_trigger
        if offload_trigger != "FIXED_WIDTH_FLAT_FILE":
            offload_trigger = trigger

    if get_attr_ci(attrs, "Lookup Sql Override"):
        reasons.append(
            "flat-file lookup defines a Lookup Sql Override; only delimited flat-file lookups "
            "without SQL overrides can be scaffolded as dbt seeds"
        )
        _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")

    db_type = attrs.get("database_type", "").strip().upper()
    if db_type == "VSAM":
        reasons.append(
            "VSAM flat-file lookup cannot be scaffolded as a dbt seed; route to OFFLOAD_ETL"
        )
        _set_offload("FIXED_WIDTH_FLAT_FILE")

    delimited = attrs.get("flatfile_delimited", "").strip().upper()
    if delimited == "NO":
        reasons.append(
            "fixed-width flat-file lookup (DELIMITED=NO) cannot be scaffolded as a dbt seed; "
            "route to OFFLOAD_ETL"
        )
        _set_offload("FIXED_WIDTH_FLAT_FILE")
    elif delimited != "YES":
        reasons.append(
            "flat-file lookup is missing <FLATFILE DELIMITED=\"YES\"> metadata (cannot prove "
            "the file is delimited rather than fixed-width); route to OFFLOAD_ETL"
        )
        _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")

    filetype = get_attr_ci(attrs, "Lookup source filetype").strip().lower()
    if filetype and filetype != "direct":
        reasons.append(
            f"flat-file lookup uses Lookup source filetype={filetype!r} (indirect file list "
            "is not a single static CSV); route to OFFLOAD_ETL"
        )
        _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")

    if (get_attr_ci(attrs, "Dynamic Lookup Cache") or "NO").upper() == "YES":
        reasons.append(
            "dynamic flat-file lookup modifies cache rows at runtime and cannot be a static seed"
        )

    delimiter = ","
    if delimited == "YES":
        if attrs.get("flatfile_consecdelimitersasone", "").strip().upper() == "YES":
            reasons.append(
                "flat-file lookup sets CONSECDELIMITERSASONE=YES, which dbt CSV seeds do not "
                "reproduce; route to OFFLOAD_ETL"
            )
            _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")
        if attrs.get("flatfile_multidelimitersasand", "").strip().upper() == "YES":
            reasons.append(
                "flat-file lookup sets MULTIDELIMITERSASAND=YES, which dbt CSV seeds do not "
                "reproduce; route to OFFLOAD_ETL"
            )
            _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")
        quote_char = attrs.get("flatfile_quote_character", "").strip().upper()
        if quote_char not in _ALLOWED_QUOTE_MODES:
            reasons.append(
                f"flat-file lookup sets unsupported QUOTE_CHARACTER={quote_char!r}; "
                "dbt CSV seeds support only standard double-quote or unquoted CSV"
            )
            _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")
        skip_raw = attrs.get("flatfile_skiprows", "").strip()
        if skip_raw:
            try:
                skip_n = int(skip_raw)
            except ValueError:
                reasons.append(f"flat-file lookup has non-integer SKIPROWS={skip_raw!r}")
                _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")
            else:
                if skip_n < 0 or skip_n > 1:
                    reasons.append(
                        f"flat-file lookup skips {skip_n} preamble rows (SKIPROWS={skip_raw}); "
                        "dbt CSV seeds expect a single header row"
                    )
                    _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")
        raw_delim = attrs.get("flatfile_delimiters")
        parsed_delim, delim_err = decode_delimiter(raw_delim)
        if delim_err or parsed_delim is None:
            reasons.append(delim_err or "invalid flat-file delimiter")
            _set_offload("FLAT_FILE_LOOKUP_OFFLOAD")
        else:
            delimiter = parsed_delim

    raw_file = (
        get_attr_ci(attrs, "Lookup source filename")
        or get_attr_ci(attrs, "Lookup table name")
        or node.transformation_name
        or node.instance_name
    )
    eff_file = raw_file
    if mapping is not None and "$" in raw_file:
        sub, unres, dyn = substitute_override_params(raw_file, mapping)
        if dyn:
            reasons.append(
                f"flat-file lookup filename {raw_file!r} references persisted mapping variable(s) "
                f"{dyn}; dynamic filenames cannot be frozen as a static dbt seed"
            )
        elif unres:
            reasons.append(
                f"flat-file lookup filename {raw_file!r} has unresolved parameter(s) {unres}; "
                "bind them in a .par/.prm file before converting"
            )
        else:
            eff_file = sub
    elif "$" in raw_file:
        reasons.append(
            f"flat-file lookup filename {raw_file!r} has unresolved parameter token(s)"
        )

    seed_name, name_err = normalize_seed_name(
        eff_file, node.transformation_name or node.instance_name
    )
    if name_err or seed_name is None:
        reasons.append(name_err or "could not derive a valid dbt seed name")

    lkp_ports = [p for p in node.ports if is_lookup_table_port(p)]
    if not lkp_ports:
        reasons.append(
            "flat-file lookup has no lookup-table ports to build a seed CSV header or column_types"
        )

    if reasons:
        return FlatFileLookupAssessment(
            is_flat_file=True,
            eligible_for_seed=False,
            source_filename=eff_file,
            offload_trigger=offload_trigger,
            block_reasons=tuple(reasons),
        )

    assert seed_name is not None
    eff_folder = folder_name or (mapping.folder_name if mapping is not None else "default")
    folder_slug = _slugify(eff_folder)
    return FlatFileLookupAssessment(
        is_flat_file=True,
        eligible_for_seed=True,
        seed_name=seed_name,
        folder_slug=folder_slug,
        seed_rel_path=Path("seeds") / folder_slug / f"{seed_name}.csv",
        seeds_yml_rel_path=Path("seeds") / folder_slug / "_seeds.yml",
        source_filename=eff_file,
        delimiter=delimiter,
    )
