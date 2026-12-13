"""Encoding-safe, DTD-safe Informatica PowerCenter XML ingestion using lxml."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from pathlib import Path

from lxml import etree

from inf2dbt.models.diagnostics import ConversionDiagnostic

DEFAULT_MAX_XML_MB = 512
DEFAULT_MAX_XML_BYTES = DEFAULT_MAX_XML_MB * 1024 * 1024

_XML_ENCODING_ATTR_RE = re.compile(
    rb'encoding[ \t\r\n]*=[ \t\r\n]*["\']([^"\']+)["\']',
    re.IGNORECASE,
)
_XML_PROLOG_RE = re.compile(r"^\s*<\?xml[^>]*\?>", re.IGNORECASE)
_FALLBACK_ENCODINGS: tuple[str, ...] = ("cp1252", "latin-1")
_UTF8_BOM = "\ufeff"
_CP1252_BOM_MOJIBAKE = "\u00ef\u00bb\u00bf"


class XmlLoadError(Exception):
    """Raised when an Informatica XML file cannot be parsed safely."""


@dataclass
class LoadedXml:
    path: Path
    sha256: str
    detected_encoding: str
    fallback_used: bool
    root: etree._Element
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def strip_embedded_bom(value: str) -> str:
    """Remove embedded UTF-8 BOM (U+FEFF) and cp1252 BOM mojibake sequences."""
    if _UTF8_BOM not in value and _CP1252_BOM_MOJIBAKE not in value:
        return value
    return value.replace(_UTF8_BOM, "").replace(_CP1252_BOM_MOJIBAKE, "")


def normalize_text(value: str | None) -> str:
    """Normalize XML attribute/expression line endings to Unix LF and strip embedded BOMs."""
    if not value:
        return ""
    return strip_embedded_bom(value).replace("\r\n", "\n").replace("\r", "\n")


def strip_xml_attribute_boms(
    root: etree._Element,
    *,
    source_artifact: str,
) -> list[ConversionDiagnostic]:
    """Strip embedded BOM sequences from all XML attributes in place.

    Returns a single INF-ING-020 WARNING diagnostic if any attribute value was modified.
    Idempotent: calling again on an already-sanitized tree returns an empty list.
    """
    stripped_count = 0
    samples: list[str] = []
    for elem in root.iter():
        if not isinstance(elem.tag, str):
            continue
        attrib = elem.attrib
        if not attrib:
            continue
        for key, raw_val in list(attrib.items()):
            if _UTF8_BOM in raw_val or _CP1252_BOM_MOJIBAKE in raw_val:
                attrib[key] = strip_embedded_bom(raw_val)
                stripped_count += 1
                if len(samples) < 5:
                    samples.append(f"{elem.tag}.{key}")
    if not stripped_count:
        return []
    sample_list = ", ".join(samples)
    extra = f" (+{stripped_count - len(samples)} more)" if stripped_count > len(samples) else ""
    return [
        ConversionDiagnostic.from_code(
            "INF-ING-020",
            source_artifact=source_artifact,
            message=(
                f"Stripped embedded UTF-8/cp1252 BOM from {stripped_count} XML attribute "
                f"value(s) ({sample_list}{extra})."
            ),
        )
    ]


def _build_safe_parser(*, huge_tree: bool = False) -> etree.XMLParser:
    """Create a hardened lxml parser blocking XXE, network access, and external DTDs."""
    return etree.XMLParser(
        resolve_entities=False,
        no_network=True,
        load_dtd=False,
        recover=False,
        huge_tree=huge_tree,
    )


def _sniff_prolog_encoding(raw_bytes: bytes) -> str | None:
    head = raw_bytes[:512]
    start = head.lower().find(b"<?xml")
    if start == -1:
        return None
    end = head.find(b"?>", start + 5)
    if end == -1:
        return None
    prolog = head[start + 5 : end]
    if b">" in prolog:
        return None
    match = _XML_ENCODING_ATTR_RE.search(prolog)
    if match:
        return match.group(1).decode("ascii", errors="ignore").strip()
    return None


def discover_xml_files(inputs: list[Path]) -> list[Path]:
    """Expand files and directories into a deterministically sorted list of XML files."""
    discovered: list[Path] = []
    seen: set[Path] = set()
    for raw_path in inputs:
        path = raw_path.expanduser().resolve()
        if not path.exists():
            raise FileNotFoundError(f"Input path does not exist: {raw_path}")
        if path.is_file():
            if path not in seen:
                discovered.append(path)
                seen.add(path)
        elif path.is_dir():
            for child in sorted(path.rglob("*")):
                if child.is_file() and child.suffix.lower() == ".xml":
                    resolved = child.resolve()
                    if resolved not in seen:
                        discovered.append(resolved)
                        seen.add(resolved)
    return discovered


def load_powermart_xml(
    xml_path: Path,
    *,
    max_bytes: int = DEFAULT_MAX_XML_BYTES,
    huge_tree: bool = False,
) -> LoadedXml:
    """Load an Informatica PowerCenter XML export from raw bytes without assuming UTF-8.

    Enforces an explicit byte-size cap before reading the file and disables lxml's huge_tree mode
    by default so deeply nested or oversized XML trees fail closed.
    Honors XML prolog encoding (Windows-1252, ISO-8859-1, UTF-8, etc.) directly through lxml.
    If the XML omits or misdeclares its encoding, falls back to cp1252 then latin-1 and emits
    diagnostic INF-ING-001.
    """
    if max_bytes <= 0:
        raise ValueError(f"max_bytes must be positive, got {max_bytes}.")
    path = xml_path.expanduser().resolve()
    size = path.stat().st_size
    if size > max_bytes:
        raise XmlLoadError(
            f"PowerCenter XML '{path.name}' size {size} bytes exceeds the cap of "
            f"{max_bytes} bytes."
        )
    raw_bytes = path.read_bytes()
    sha256 = hashlib.sha256(raw_bytes).hexdigest()
    prolog_encoding = _sniff_prolog_encoding(raw_bytes)

    parser = _build_safe_parser(huge_tree=huge_tree)
    try:
        root = etree.fromstring(raw_bytes, parser=parser)
        doc_encoding = root.getroottree().docinfo.encoding or prolog_encoding or "UTF-8"
        bom_diags = strip_xml_attribute_boms(root, source_artifact=str(path))
        return LoadedXml(
            path=path,
            sha256=sha256,
            detected_encoding=doc_encoding,
            fallback_used=False,
            root=root,
            diagnostics=bom_diags,
        )
    except etree.XMLSyntaxError as primary_err:
        if "XML_PARSE_HUGE" in str(primary_err):
            raise XmlLoadError(
                f"Failed to parse PowerCenter XML '{path}': {primary_err}"
            ) from primary_err
        last_err: Exception = primary_err
        for fallback_enc in _FALLBACK_ENCODINGS:
            try:
                decoded = raw_bytes.decode(fallback_enc)
                if decoded.startswith(_CP1252_BOM_MOJIBAKE):
                    decoded = decoded[len(_CP1252_BOM_MOJIBAKE) :]
                elif decoded.startswith(_UTF8_BOM):
                    decoded = decoded[len(_UTF8_BOM) :]
                if _XML_PROLOG_RE.match(decoded):
                    rewritten = _XML_PROLOG_RE.sub(
                        '<?xml version="1.0" encoding="UTF-8"?>',
                        decoded,
                        count=1,
                    )
                else:
                    rewritten = f'<?xml version="1.0" encoding="UTF-8"?>\n{decoded}'
                root = etree.fromstring(
                    rewritten.encode("utf-8"),
                    parser=_build_safe_parser(huge_tree=huge_tree),
                )
                diag = ConversionDiagnostic.from_code(
                    "INF-ING-001",
                    source_artifact=str(path),
                    message=(
                        f"XML encoding fallback applied for '{path.name}': "
                        f"declared={prolog_encoding or 'unspecified'}, recovered={fallback_enc}"
                    ),
                )
                bom_diags = strip_xml_attribute_boms(root, source_artifact=str(path))
                return LoadedXml(
                    path=path,
                    sha256=sha256,
                    detected_encoding=fallback_enc,
                    fallback_used=True,
                    root=root,
                    diagnostics=[diag, *bom_diags],
                )
            except (UnicodeDecodeError, etree.XMLSyntaxError) as fallback_err:
                last_err = fallback_err

        raise XmlLoadError(
            f"Failed to parse PowerCenter XML '{path}': {last_err}"
        ) from primary_err
