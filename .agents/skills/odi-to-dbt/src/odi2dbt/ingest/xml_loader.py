"""Encoding-safe, hardened ODI 12c <SunopsisExport> XML loader and flat-object indexer.

Rules (fail closed):
- A DOCTYPE is never accepted (no DTD, no entities of any kind).
- The file size is capped (default 512 MB, see DEFAULT_MAX_XML_BYTES).
- Java charset names in the prolog (ISO8859_9, Cp1254, UTF8, ...) are mapped to IANA names.
  An unknown encoding, or bytes that do not decode with the declared encoding, reject the file.
- A UTF-8 BOM wins over a different prolog encoding when the bytes are valid UTF-8 (WARNING).
- C1 control characters after a single-byte decode give a WARNING (likely Windows-125x bytes
  labeled as ISO-8859-x).
- <Field> text: a bare `null` (no CDATA) is a missing value. `<![CDATA[null]]>` is a missing
  value for non-string field types (com.sunopsis.sql.DbInt, ...), and the literal text "null"
  for java.lang.String fields (for example an expression whose text is NULL).
- A <Field> with child nodes (elements, comments, processing instructions) rejects the file.
"""

from __future__ import annotations

import codecs
import hashlib
import re
from dataclasses import dataclass, field
from pathlib import Path

from lxml import etree

from odi2dbt.models.diagnostics import ConversionDiagnostic

DEFAULT_MAX_XML_BYTES = 512 * 1024 * 1024

_XML_PROLOG_ENCODING_RE = re.compile(
    rb'^(\s*<\?xml\b[^>]*?\bencoding\s*=\s*["\'])([^"\']+)(["\'][^>]*\?>)',
    re.IGNORECASE,
)

_UTF8_BOM = b"\xef\xbb\xbf"
_UTF16_BOMS = (b"\xff\xfe", b"\xfe\xff")

_ISO8859_RE = re.compile(r"^iso[-_ ]?8859[-_ ]?(\d{1,2})$")
_WINDOWS_RE = re.compile(r"^(?:cp|ms|windows[-_]?)(\d{3,4})$")
_UTF_RE = re.compile(r"^utf[-_]?(8|16|16le|16be)$")

_SINGLE_BYTE_C1_CHECK = re.compile("[\x80-\x9f]")

_STRING_FIELD_TYPE = "java.lang.String"


class OdiXmlLoadError(ValueError):
    """An ODI XML file cannot be loaded safely; the file is rejected."""


@dataclass
class OdiRawDocument:
    """Flat indexed representation of a single ODI 12c <SunopsisExport> XML file."""

    source_file: Path
    sha256: str
    encoding: str
    repository_version: str | None = None
    objects_by_class: dict[str, list[dict[str, str]]] = field(default_factory=dict)
    fk_xrefs_by_refkey: dict[str, dict[str, str]] = field(default_factory=dict)
    fk_xrefs_by_guid: dict[str, dict[str, str]] = field(default_factory=dict)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    duplicate_keys: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    _index_cache: dict[tuple[str, str], dict[str, dict[str, str]]] = field(
        default_factory=dict, repr=False
    )

    def get_objects(self, short_class: str) -> list[dict[str, str]]:
        return self.objects_by_class.get(short_class, [])

    def index_by(self, short_class: str, key_field: str) -> dict[str, dict[str, str]]:
        """Index objects by one field. Duplicate keys keep the first object and are recorded."""
        cache_key = (short_class, key_field)
        cached = self._index_cache.get(cache_key)
        if cached is not None:
            return cached
        idx: dict[str, dict[str, str]] = {}
        for row in self.get_objects(short_class):
            val = row.get(key_field)
            if val is None:
                continue
            if val in idx:
                if row != idx[val]:
                    self.duplicate_keys.setdefault(cache_key, set()).add(val)
                continue
            idx[val] = row
        self._index_cache[cache_key] = idx
        return idx

    def group_by(self, short_class: str, key_field: str) -> dict[str, list[dict[str, str]]]:
        grouped: dict[str, list[dict[str, str]]] = {}
        for row in self.get_objects(short_class):
            val = row.get(key_field)
            if val is not None:
                grouped.setdefault(val, []).append(row)
        return grouped

    def duplicate_key_diagnostics(self) -> list[ConversionDiagnostic]:
        """One ODI-ING-011 per (class, key field) with conflicting duplicate keys."""
        out: list[ConversionDiagnostic] = []
        for (cls, key_field), values in sorted(self.duplicate_keys.items()):
            sample = ", ".join(sorted(values)[:5])
            out.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-011",
                    source_artifact=self.source_file.name,
                    message=(
                        f"{len(values)} duplicate {cls}.{key_field} value(s) with different content "
                        f"({sample}); the first object is kept."
                    ),
                )
            )
        return out


def canonical_encoding(raw_enc: str) -> str | None:
    """Map a Java or IANA charset name to a Python-known IANA name. None when unknown."""
    name = raw_enc.strip().lower()
    canonical: str | None = None
    m = _ISO8859_RE.match(name)
    if m:
        canonical = f"ISO-8859-{int(m.group(1))}"
    elif (m := _WINDOWS_RE.match(name)) is not None:
        num = m.group(1)
        canonical = f"windows-{num}" if num.startswith("125") else f"cp{num}"
    elif (m := _UTF_RE.match(name)) is not None:
        canonical = f"UTF-{m.group(1).upper()}"
    elif name in ("latin1", "latin-1", "iso_8859_1", "l1"):
        canonical = "ISO-8859-1"
    elif name in ("ascii", "us-ascii", "us_ascii"):
        canonical = "US-ASCII"
    else:
        canonical = raw_enc.strip()
    try:
        codecs.lookup(canonical)
    except LookupError:
        return None
    return canonical


def _is_single_byte(encoding: str) -> bool:
    name = codecs.lookup(encoding).name
    return name.startswith(("iso8859", "latin", "cp125", "windows-125"))


def normalize_xml_prolog(
    raw_bytes: bytes, source_artifact: str
) -> tuple[bytes, str, list[ConversionDiagnostic]]:
    """Validate and normalize the XML encoding. Raises OdiXmlLoadError when not safe.

    Returns (bytes for lxml, IANA encoding name, diagnostics).
    """
    diags: list[ConversionDiagnostic] = []
    data = raw_bytes
    had_utf8_bom = data.startswith(_UTF8_BOM)
    if had_utf8_bom:
        data = data[len(_UTF8_BOM) :]
    if data.startswith(_UTF16_BOMS):
        raise OdiXmlLoadError(
            "UTF-16 encoded ODI export is not supported; re-export as UTF-8 or ISO-8859-x."
        )

    match = _XML_PROLOG_ENCODING_RE.match(data)
    declared = match.group(2).decode("ascii", errors="replace").strip() if match else None
    if declared is None:
        encoding = "UTF-8"
    else:
        canonical = canonical_encoding(declared)
        if canonical is None:
            raise OdiXmlLoadError(f"Unknown XML prolog encoding '{declared}'.")
        encoding = canonical

    if had_utf8_bom and codecs.lookup(encoding).name != "utf-8":
        try:
            data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise OdiXmlLoadError(
                f"UTF-8 BOM present but prolog declares '{declared}' and the bytes are not UTF-8."
            ) from exc
        diags.append(
            ConversionDiagnostic.from_code(
                "ODI-ING-009",
                source_artifact=source_artifact,
                message=f"UTF-8 BOM present but prolog declares '{declared}'; the file is read as UTF-8.",
            )
        )
        encoding = "UTF-8"

    try:
        text = data.decode(encoding)
    except UnicodeDecodeError as exc:
        raise OdiXmlLoadError(
            f"Bytes do not decode as '{encoding}' (declared '{declared or 'none, UTF-8 default'}'): {exc}."
        ) from exc

    if _is_single_byte(encoding):
        c1 = _SINGLE_BYTE_C1_CHECK.findall(text)
        if c1:
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-009",
                    source_artifact=source_artifact,
                    message=(
                        f"{len(c1)} C1 control character(s) after decoding as {encoding}; the export "
                        "is likely Windows-125x text labeled as ISO-8859-x (for example the euro sign "
                        "or smart quotes). Check the source encoding."
                    ),
                )
            )

    if match is not None:
        if (declared or "").upper() != encoding.upper():
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-001",
                    source_artifact=source_artifact,
                    message=f"Normalized non-IANA XML prolog encoding '{declared}' -> '{encoding}'.",
                )
            )
        data = match.group(1) + encoding.encode("ascii") + match.group(3) + data[match.end() :]
    return data, encoding, diags


def _has_doctype(data: bytes, encoding: str) -> bool:
    head = data[: 64 * 1024].decode(encoding, errors="replace")
    root_pos = re.search(r"<[A-Za-z_]", head)
    prolog = head[: root_pos.start()] if root_pos else head
    return "<!DOCTYPE" in prolog.upper()


def _field_value(fld: etree._Element) -> str | None:
    if len(fld):
        raise OdiXmlLoadError(
            f"<Field name='{fld.get('name')}'> has child nodes; expected text only."
        )
    text = fld.text
    if text is None:
        return None
    if text != "null":
        return text
    if (fld.get("type") or "") != _STRING_FIELD_TYPE:
        return None  # DbInt / Timestamp / ... null markers (CDATA or bare)
    # String field with text "null": CDATA keeps the literal, bare text is the null marker.
    raw = etree.tostring(fld)
    return "null" if b"<![CDATA[null]]>" in raw else None


def load_odi_xml(path: Path, *, max_bytes: int = DEFAULT_MAX_XML_BYTES) -> OdiRawDocument:
    """Parse an ODI 12c <SunopsisExport> XML file safely into flat indexed object tables.

    Raises OdiXmlLoadError (a ValueError) when the file must be rejected.
    """
    resolved = path.expanduser().resolve()
    size = resolved.stat().st_size
    if size > max_bytes:
        raise OdiXmlLoadError(
            f"File size {size} bytes exceeds the cap of {max_bytes} bytes (raise --max-xml-mb to allow)."
        )
    raw_bytes = resolved.read_bytes()
    sha256 = hashlib.sha256(raw_bytes).hexdigest()

    patched_bytes, encoding, diags = normalize_xml_prolog(raw_bytes, resolved.name)
    if _has_doctype(patched_bytes, encoding):
        raise OdiXmlLoadError("DOCTYPE declarations are not accepted in ODI exports.")

    parser = etree.XMLParser(
        resolve_entities=False,
        no_network=True,
        load_dtd=False,
        dtd_validation=False,
        huge_tree=False,
        strip_cdata=False,
        remove_comments=False,
    )
    try:
        root = etree.fromstring(patched_bytes, parser=parser)
    except etree.XMLSyntaxError as exc:
        raise OdiXmlLoadError(f"Malformed XML: {exc}") from exc
    if root.getroottree().docinfo.doctype:
        raise OdiXmlLoadError("DOCTYPE declarations are not accepted in ODI exports.")

    if root.tag != "SunopsisExport":
        raise OdiXmlLoadError(
            f"Expected <SunopsisExport> root element in ODI XML '{resolved.name}', got <{root.tag}>."
        )

    admin_el = root.find("./Admin")
    repo_ver = admin_el.get("RepositoryVersion") if admin_el is not None else None

    doc = OdiRawDocument(
        source_file=resolved,
        sha256=sha256,
        encoding=encoding,
        repository_version=repo_ver,
        diagnostics=diags,
    )

    for obj in root.iter("Object"):
        full_cls = obj.get("class") or ""
        short_cls = full_cls.rsplit(".", 1)[-1]
        if not short_cls:
            continue
        row: dict[str, str] = {}
        for fld in obj.findall("./Field"):
            name = fld.get("name")
            if not name:
                continue
            value = _field_value(fld)
            if value is not None:
                row[name] = value
        doc.objects_by_class.setdefault(short_cls, []).append(row)

        if short_cls == "SnpFKXRef":
            ref_key = row.get("RefKey")
            ref_guid = row.get("RefObjGlobalId")
            if ref_key:
                doc.fk_xrefs_by_refkey.setdefault(ref_key, row)
            if ref_guid:
                doc.fk_xrefs_by_guid.setdefault(ref_guid, row)

    return doc


def discover_odi_xml_files(paths: list[Path]) -> list[Path]:
    """Discover ODI XML files from a list of files and/or directories."""
    found: list[Path] = []
    seen: set[Path] = set()
    for raw in paths:
        p = raw.expanduser().resolve()
        if not p.exists():
            raise FileNotFoundError(f"Input path does not exist: {raw}")
        if p.is_file():
            if p.suffix.lower() == ".xml" and p not in seen:
                seen.add(p)
                found.append(p)
        elif p.is_dir():
            for child in sorted(p.rglob("*")):
                if child.is_file() and child.suffix.lower() == ".xml" and child not in seen:
                    seen.add(child)
                    found.append(child)
    return found
