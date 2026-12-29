"""Split mappings that read a fixed-width file: Oracle reads the file, dbt keeps the logic.

``assess`` routes such a mapping to OFFLOAD_ETL as a whole. When a reviewer lists the source in
``overrides.yml`` ``fixed_width_sources``, this module rewrites the mapping before planning and
conversion: the source becomes a relation that holds every field as text (an Oracle external
table, whose DDL ``external_table_ddl`` writes), and an Expression decodes the fields the way the
PowerCenter file reader does. A COBOL (VSAM) source is read by a Normalizer; without OCCURS that
Normalizer only passes the fields on, so the decoding Expression takes its place.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass

from inf2dbt.ingest.session_overrides import merged_node_attrs, sanitize_sql_comment
from inf2dbt.models.config import OverridesConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR

LAYOUT_ATTR = "flatfile_layout"
LANDED_ATTR = "flatfile_landed_as_text"

_IDENT_RE = re.compile(r"[A-Za-z][A-Za-z0-9_$#]{0,127}")
_ALLOWED_USAGE = frozenset({"", "SIGNED", "SEPARATE_SIGN", "TRAILING_SIGN"})
_TEXT_PICTURE_RE = re.compile(r"(?:X(?:\(\d+\))?)+")
_NUMBER_PICTURE_RE = re.compile(r"([S+-]?)((?:9(?:\(\d+\))?)+)(?:V((?:9(?:\(\d+\))?)*))?")
_PICTURE_TOKEN_RE = re.compile(r"[X9](?:\((\d+)\))?")
_CHARSETS = {
    "MS1252": "WE8MSWIN1252",
    "LATIN1": "WE8ISO8859P1",
    "ISO-8859-1": "WE8ISO8859P1",
    "US-ASCII": "US7ASCII",
    "UTF-8": "AL32UTF8",
}
# The last digit of a signed number without a separate sign: plain or {, A-I is positive,
# } and J-R (or p-y from Micro Focus ASCII files) is negative. Position modulo 10 is the digit.
_POSITIVE_DIGITS = "0123456789{ABCDEFGHI"
_NEGATIVE_DIGITS = "}JKLMNOPQRpqrstuvwxy"


class LayoutError(ValueError):
    """The record layout cannot be read as an Oracle external table."""


@dataclass(frozen=True)
class FixedField:
    name: str
    offset: int
    length: int
    digits: int
    scale: int
    sign: str  # "" unsigned, "leading" separate first character, "last_digit" overpunched

    @property
    def is_number(self) -> bool:
        return self.digits > 0


@dataclass(frozen=True)
class RecordLayout:
    fields: tuple[FixedField, ...]
    charset: str
    newline_delimited: bool
    record_bytes: int
    skip_rows: int
    null_char: str
    null_repeats: bool
    strip_trailing: bool
    legacy_file: str
    legacy_command: str


def is_fixed_width_node(node: NodeIR) -> bool:
    """True for a VSAM or non-delimited flat-file source or target that is not landed."""
    if node.node_type not in ("Source Definition", "Target Definition"):
        return False
    if node.attributes.get(LANDED_ATTR):
        return False
    if node.attributes.get("database_type", "").strip().upper() == "VSAM":
        return True
    return node.attributes.get("flatfile_delimited", "").strip().upper() == "NO"


def source_key(mapping: MappingIR, node: NodeIR) -> str:
    """Return the ``overrides.yml`` ``fixed_width_sources`` entry of a source."""
    return f"{mapping.folder_name}/{node.transformation_name}"


def _picture_length(picture: str) -> int:
    return sum(int(m.group(1) or 1) for m in _PICTURE_TOKEN_RE.finditer(picture))


def _parse_field(raw: dict[str, str]) -> FixedField:
    name = raw.get("name", "")
    if not _IDENT_RE.fullmatch(name):
        raise LayoutError(f"field name {name!r} is not a plain SQL identifier")
    if raw.get("occurs", "0") not in ("", "0", "1"):
        raise LayoutError(f"field {name} repeats (OCCURS)")
    usage = {u.strip().upper() for u in raw.get("usage", "").split(",")}
    if not usage <= _ALLOWED_USAGE:
        raise LayoutError(f"field {name} is stored as {raw['usage']}, not as text")
    try:
        offset, length = int(raw["offset"]), int(raw["length"])
    except (KeyError, ValueError):
        raise LayoutError(f"field {name} has no position in the export") from None
    datatype = raw.get("datatype", "").strip().lower()
    picture = raw.get("picture", "").replace(" ", "").upper()
    if length <= 0 or length > 4000:
        raise LayoutError(f"field {name} is {length} bytes long")
    if datatype in ("string", "nstring") and (
        not picture or (_TEXT_PICTURE_RE.fullmatch(picture) and _picture_length(picture) == length)
    ):
        return FixedField(name, offset, length, 0, 0, "")
    m = _NUMBER_PICTURE_RE.fullmatch(picture)
    if datatype != "number" or m is None:
        raise LayoutError(f"field {name} has type {datatype!r} with picture {picture!r}")
    digits, scale = _picture_length(m.group(2)), _picture_length(m.group(3) or "")
    separate = "SEPARATE_SIGN" in usage
    if m.group(1) in ("+", "-"):
        sign = "leading"
        consistent = separate and "TRAILING_SIGN" not in usage
    elif m.group(1) == "S":
        sign = "last_digit"
        consistent = not separate and "TRAILING_SIGN" in usage
    else:
        sign = ""
        consistent = "SIGNED" not in usage and not separate
    if not consistent or length != digits + scale + (sign == "leading"):
        raise LayoutError(f"field {name}: picture {picture!r} does not fit {length} bytes")
    if digits + scale > 38:
        raise LayoutError(f"field {name} has more than 38 digits")
    return FixedField(name, offset, length, digits + scale, scale, sign)


def parse_layout(mapping: MappingIR, node: NodeIR) -> RecordLayout:
    """Read the record layout of a fixed-width source, or raise LayoutError."""
    attrs = merged_node_attrs(mapping, node)

    def _attr(name: str, default: str = "") -> str:
        return attrs.get(f"flatfile_{name}", default).strip()

    if LAYOUT_ATTR not in attrs:
        raise LayoutError("the IR has no record layout; run ingest again")
    stored = json.loads(attrs[LAYOUT_ATTR])
    fields = [_parse_field(raw) for raw in stored["fields"]]
    names = _lower_names(f.name for f in fields)
    if not fields or len(names) != len(fields):
        raise LayoutError("field names are missing or not unique")
    codepage = _attr("codepage").upper()
    if codepage not in _CHARSETS:
        raise LayoutError(f"code page {codepage or '(none)'} has no known Oracle character set")
    if _attr("nullchartype", "ASCII").upper() != "ASCII":
        raise LayoutError("the null character is binary")
    if _attr("reader_command_type").lower() == "command generating data":
        raise LayoutError("the session reads the output of a command, not a file")
    try:
        skip_rows = int(_attr("skiprows", "0") or 0)
        pad = int(_attr("padbytes", "0") or 0)
    except ValueError:
        raise LayoutError("rows to skip or pad bytes is not a number") from None
    # The null character may be a space, so it is read without strip().
    null_char = attrs.get("flatfile_null_character", "")[:1]
    end = max(int(stored["record_length"]), *(f.offset + f.length for f in fields))
    return RecordLayout(
        fields=tuple(fields),
        charset=_CHARSETS[codepage],
        newline_delimited=_attr("linesequential").upper() == "YES",
        record_bytes=end + pad,
        skip_rows=skip_rows,
        null_char=null_char,
        null_repeats=_attr("repeatable").upper() == "YES",
        strip_trailing=_attr("striptrailingblanks").upper() == "YES",
        legacy_file=attrs.get("Source filename", ""),
        legacy_command=_attr("reader_command"),
    )


def _lower_names(names: Iterable[str]) -> set[str]:
    return {n.lower() for n in names if n}


def _quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def decode_expression(field: FixedField, raw: str, layout: RecordLayout) -> str:
    """Return the Informatica expression that decodes the text of one field.

    A number that does not match its picture gives NULL: a file with several record types holds
    other data at the same position, and the mapping filters those records later.
    """
    if field.is_number:
        n = field.length
        if field.sign == "leading":
            pattern, digits = f"[+-][0-9]{{{field.digits}}}", f"SUBSTR({raw}, 2)"
            value = f"TO_DECIMAL({digits}, 0) * IIF(SUBSTR({raw}, 1, 1) = '-', -1, 1)"
        elif field.sign == "last_digit":
            last = f"[{_POSITIVE_DIGITS}{_NEGATIVE_DIGITS}]"
            pattern = f"[0-9]{{{n - 1}}}{last}" if n > 1 else last
            place = f"INSTR('{_POSITIVE_DIGITS}{_NEGATIVE_DIGITS}', SUBSTR({raw}, {n}, 1))"
            head = f"TO_DECIMAL(SUBSTR({raw}, 1, {n - 1}), 0) * 10 + " if n > 1 else ""
            value = f"({head}MOD({place} - 1, 10)) * IIF({place} > 20, -1, 1)"
        else:
            pattern, value = f"[0-9]{{{n}}}", f"TO_DECIMAL({raw}, 0)"
        if field.scale:
            value = f"({value}) * 0.{'0' * (field.scale - 1)}1"
        return f"IIF(REG_MATCH({raw}, '{pattern}'), {value}, NULL)"
    value = f"RTRIM({raw})" if layout.strip_trailing else raw
    if not layout.null_char:
        return value
    char = _quote(layout.null_char)
    if layout.null_repeats:
        trimmed = f"LTRIM({raw}, {char})"
        return f"IIF(ISNULL({trimmed}) OR {trimmed} = '', NULL, {value})"
    return f"IIF(SUBSTR({raw}, 1, 1) = {char}, NULL, {value})"


def _only_file_into(mapping: MappingIR, source: NodeIR) -> NodeIR:
    """Return the Source Qualifier or Normalizer that reads this source and nothing else."""
    readers = {c.to_instance for c in mapping.connectors if c.from_instance == source.instance_name}
    if len(readers) != 1:
        raise LayoutError("the source is not read by exactly one transformation")
    reader = next(n for n in mapping.nodes if n.instance_name in readers)
    feeds = {c.from_instance for c in mapping.connectors if c.to_instance == reader.instance_name}
    if feeds != {source.instance_name} or reader.node_type not in (
        "Source Qualifier",
        "Normalizer",
    ):
        raise LayoutError(f"'{reader.instance_name}' does not simply read this source")
    if any(
        merged_node_attrs(mapping, reader).get(key, "").strip()
        for key in ("Sql Query", "Source Filter", "User Defined Join")
    ):
        raise LayoutError(f"'{reader.instance_name}' has a SQL override or filter")
    return reader


def _split_source(mapping: MappingIR, source: NodeIR) -> MappingIR:
    layout = parse_layout(mapping, source)
    reader = _only_file_into(mapping, source)
    fields = {f.name.lower(): f for f in layout.fields}
    # Reader port -> file field, by connector.
    wired = {
        c.to_field: fields.get(c.from_field.lower())
        for c in mapping.connectors
        if c.to_instance == reader.instance_name
    }
    outgoing = [c for c in mapping.connectors if c.from_instance == reader.instance_name]
    missing = sorted({c.from_field for c in outgoing if wired.get(c.from_field) is None})
    if missing:
        raise LayoutError(
            f"'{reader.instance_name}' ports {', '.join(missing)} are not fields of the file"
        )
    used = list(dict.fromkeys(c.from_field for c in outgoing))
    ports_by_name = {p.name: p for p in reader.ports}

    def _text(name: str, port_type: str, field: FixedField) -> PortIR:
        return PortIR(
            name=name,
            datatype="string",
            precision=field.length,
            scale=0,
            port_type=port_type,  # type: ignore[arg-type]
        )

    new_source = source.model_copy(
        update={
            "ports": [_text(f.name, "OUTPUT", f) for f in layout.fields],
            "attributes": {**source.attributes, LANDED_ATTR: "YES"},
        }
    )
    taken = {n.instance_name.lower() for n in mapping.nodes}
    # The Expression keeps the reader's name, so later connectors stay as they are.
    qualifier = f"{reader.instance_name}_text"
    if qualifier.lower() in taken:
        raise LayoutError(f"the mapping already has an instance named {qualifier}")
    new_nodes = [
        NodeIR(
            instance_name=qualifier,
            transformation_name=qualifier,
            node_type="Source Qualifier",
            ports=[_text(f.name, "INPUT/OUTPUT", f) for f in layout.fields],
            associated_sources=[source.instance_name],
        ),
        NodeIR(
            instance_name=reader.instance_name,
            transformation_name=reader.transformation_name,
            node_type="Expression",
            ports=[
                port
                for name in used
                if (field := wired[name]) is not None
                for port in (
                    _text(f"{name}_text", "INPUT", field),
                    ports_by_name[name].model_copy(
                        update={
                            "port_type": "OUTPUT",
                            "expression": decode_expression(field, f"{name}_text", layout),
                            "default_value": None,
                        }
                    ),
                )
            ],
        ),
    ]
    if len({p.name.lower() for p in new_nodes[1].ports}) != 2 * len(used):
        raise LayoutError("port names end in _text and collide")
    kept = [c for c in mapping.connectors if c.to_instance != reader.instance_name]
    wires = [
        ConnectorIR(
            from_instance=source.instance_name,
            from_field=f.name,
            to_instance=qualifier,
            to_field=f.name,
        )
        for f in layout.fields
    ] + [
        ConnectorIR(
            from_instance=qualifier,
            from_field=field.name,
            to_instance=reader.instance_name,
            to_field=f"{name}_text",
        )
        for name in used
        if (field := wired[name]) is not None
    ]
    nodes: list[NodeIR] = []
    for n in mapping.nodes:
        if n is source:
            nodes.append(new_source)
        elif n is reader:
            nodes += new_nodes
        else:
            nodes.append(n)
    return mapping.model_copy(update={"nodes": nodes, "connectors": [*wires, *kept]})


def split_fixed_width_sources(
    mappings: Sequence[MappingIR], overrides: OverridesConfig | None
) -> list[MappingIR]:
    """Apply ``fixed_width_sources``. A mapping with a fixed-width target stays as it is."""
    wanted = set(overrides.fixed_width_sources) if overrides is not None else set()
    if not wanted:
        return list(mappings)
    out: list[MappingIR] = []
    split: set[str] = set()
    problems: dict[str, str] = {
        key: "matched no fixed-width source (<FOLDER>/<source>)" for key in wanted
    }
    failed: set[str] = set()
    for mapping in mappings:
        result = mapping
        has_target = any(
            n.node_type == "Target Definition" and is_fixed_width_node(n) for n in mapping.nodes
        )
        for node in mapping.nodes:
            key = source_key(mapping, node)
            if (
                key not in wanted
                or node.node_type != "Source Definition"
                or not is_fixed_width_node(node)
            ):
                continue
            if has_target:
                if key not in split and key not in failed:
                    problems[key] = "is only read by mappings that also write a fixed-width file"
                continue
            try:
                result = _split_source(result, node)
                split.add(key)
            except LayoutError as exc:
                failed.add(key)
                problems[key] = f"cannot be split in {mapping.mapping_name}: {exc}"
        out.append(result)
    errors = [
        f"overrides.fixed_width_sources entry {key!r} {problems[key]}."
        for key in sorted(wanted)
        if key in failed or key not in split
    ]
    if errors:
        raise ValueError("Unusable entries in overrides.yml:\n- " + "\n- ".join(errors))
    return out


def landed_sources(mapping: MappingIR) -> list[NodeIR]:
    """Return the sources that split_fixed_width_sources turned into relations."""
    return [n for n in mapping.nodes if n.attributes.get(LANDED_ATTR)]


def external_table_ddl(
    mapping: MappingIR,
    node: NodeIR,
    *,
    schema: str,
    table: str,
    column_ref: Callable[[str], str] = str,
) -> str:
    """Return the CREATE TABLE statement that lets Oracle read the file as text.

    A person runs it once. It has SQL*Plus variables where the site decides: the directory
    object and the file name.
    """
    for name in (schema, table):
        if not _IDENT_RE.fullmatch(name):
            raise LayoutError(f"{name!r} is not a plain SQL identifier")
    layout = parse_layout(mapping, node)

    def _comment(text: str) -> str:
        # SQL*Plus would ask for a value at every ampersand.
        return sanitize_sql_comment(text).replace("&", "(and)")

    legacy = _comment(layout.legacy_file) or "not in the export"
    lines = [
        f"-- Reads the fixed-width file of PowerCenter source {node.transformation_name}.",
        f"-- Legacy file name: {legacy}",
    ]
    if layout.legacy_command:
        lines += [
            "-- The legacy session read every file that this command listed, in that order:",
            f"--   {_comment(layout.legacy_command)}",
            "-- List the same files in LOCATION, in the same order, before each run.",
        ]
    records = (
        "records delimited by newline"
        if layout.newline_delimited
        else f"records fixed {layout.record_bytes}"
    )
    columns = ",\n".join(
        f"    {column_ref(f.name)} varchar2({f.length} byte)" for f in layout.fields
    )
    positions = ",\n".join(
        f"            {column_ref(f.name)} "
        f"position({f.offset + 1}:{f.offset + f.length}) char({f.length})"
        for f in layout.fields
    )
    lines += [
        f"create table {schema}.{table} (",
        columns,
        ")",
        "organization external (",
        "    type oracle_loader",
        "    default directory &file_directory",
        "    access parameters (",
        f"        {records}",
        f"        characterset {layout.charset}",
        "        string sizes are in bytes",
    ]
    if layout.skip_rows:
        lines.append(f"        skip {layout.skip_rows}")
    lines += [
        "        fields notrim",
        "        missing field values are null (",
        positions,
        "        )",
        "    )",
        "    location ('&file_name')",
        ")",
        "reject limit 0;",
    ]
    return "\n".join(lines) + "\n"
