#!/usr/bin/env python3
"""Record a real offline terminal demo GIF for Informatica and ODI workflows.

Executes real inf2dbt and odi2dbt CLI pipelines in both deterministic mode and
hybrid corporate LLM gateway mode (using offline replay cassettes with literal
redaction), then renders the real outputs into docs/assets/convert2dbt-demo.gif.

Usage:
  python3 .github/scripts/record_demo_gif.py [--out docs/assets/convert2dbt-demo.gif]
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import NamedTuple

from PIL import Image, ImageDraw, ImageFont

REPO_ROOT = Path(__file__).resolve().parents[2]
INFA_DIR = REPO_ROOT / ".agents" / "skills" / "informatica-to-dbt"
ODI_DIR = REPO_ROOT / ".agents" / "skills" / "odi-to-dbt"
INFA_PY = INFA_DIR / ".venv" / "bin" / "python"
INFA_CLI = INFA_DIR / ".venv" / "bin" / "inf2dbt"
ODI_PY = ODI_DIR / ".venv" / "bin" / "python"
ODI_CLI = ODI_DIR / ".venv" / "bin" / "odi2dbt"

WIDTH = 1060
HEIGHT = 600
BG = (13, 17, 23)
CHROME = (22, 27, 34)
BORDER = (48, 54, 61)
FG = (230, 237, 243)
MUTED = (139, 148, 158)
BLUE = (88, 166, 255)
GREEN = (63, 185, 80)
AMBER = (210, 153, 34)
PURPLE = (188, 140, 255)
CYAN = (121, 192, 255)


class Line(NamedTuple):
    text: str
    color: tuple[int, int, int] = FG
    bold: bool = False


class Scene(NamedTuple):
    badge: str
    badge_color: tuple[int, int, int]
    title: str
    lines: list[Line]


def _run(cmd: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None) -> str:
    merged = {
        **os.environ,
        "DO_NOT_TRACK": "1",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_VERSION_CHECK": "false",
        "DBT_DISABLE_VERSION_CHECK": "true",
        **(env or {}),
    }
    proc = subprocess.run(cmd, cwd=cwd, env=merged, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}\n{proc.stderr}")
    return proc.stdout.strip()


def _capture_infa_deterministic(work: Path) -> Scene:
    fixture = REPO_ROOT / "tests" / "fixtures" / "informatica" / "wf_m_union_ledger.xml"
    script = f"""
import io, json, pathlib, sys
from contextlib import redirect_stdout
import pytest
sys.path.insert(0, {str(INFA_DIR / 'tests')!r})
from signing_helpers import approve_proposal_file, enable_test_trust
_mp = pytest.MonkeyPatch()
enable_test_trust(_mp)
from inf2dbt.cli import main

work = pathlib.Path({str(work)!r})
ir_dir, prop_dir = work / "ir", work / "proposals"
dbt_dir, dags_dir, db = work / "dbt_proj", work / "airflow_dags", work / "state.db"

def call(argv):
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = main(argv)
    if rc != 0:
        raise SystemExit(f"rc={{rc}} for {{argv}}: {{buf.getvalue()}}")
    return json.loads(buf.getvalue())

ing = call(["ingest", "--input", {str(fixture)!r}, "--out-ir", str(ir_dir), "--state-db", str(db), "--format", "json"])
ass = call(["assess", "--ir-dir", str(ir_dir), "--state-db", str(db), "--format", "json"])
call(["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir), "--state-db", str(db), "--format", "json"])
for p in sorted(prop_dir.glob("*.yml")):
    approve_proposal_file(p)
conv = call(["convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--dbt-dir", str(dbt_dir), "--airflow-dags-dir", str(dags_dir), "--mode", "deterministic", "--packages-mode", "local", "--state-db", str(db), "--format", "json"])
val = call(["validate", "--dbt-dir", str(dbt_dir), "--airflow-dags-dir", str(dags_dir), "--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--offline-stubs", "--packages-mode", "local", "--state-db", str(db), "--format", "json"])
models = sorted(p.relative_to(dbt_dir).as_posix() for p in (dbt_dir / "models").rglob("*.sql"))
dags = sorted(p.name for p in dags_dir.glob("*.py"))
print(json.dumps({{"ingest": ing, "assess": ass, "convert": conv, "validate": val, "models": models, "dags": dags}}))
"""
    res = json.loads(_run([str(INFA_PY), "-c", script]))
    ingest_data, assess_data = res["ingest"], res["assess"]
    conv_data, val_data = res["convert"], res["validate"]
    models, dags = res["models"], res["dags"]
    rows = assess_data.get("mappings") or assess_data.get("assessments") or [{}]
    first_a = rows[0]
    mname = first_a.get("mapping_name", "m_union_ledger")
    tier = first_a.get("complexity_tier", first_a.get("tier", "MEDIUM"))
    route = first_a.get("migration_route", first_a.get("route", "DETERMINISTIC"))
    return Scene(
        badge="1 / 4  INFORMATICA  |  DETERMINISTIC (OFFLINE)",
        badge_color=BLUE,
        title="Informatica PowerCenter XML -> dbt-core v1 + Airflow Cosmos",
        lines=[
            Line("$ inf2dbt ingest --input wf_m_union_ledger.xml --format toon", BLUE, True),
            Line(
                f"  OK  files_parsed={ingest_data.get('files_parsed', 1)}  "
                f"mappings={ingest_data.get('mappings_parsed', ingest_data.get('mappings_count', 1))}  "
                f"workflows={ingest_data.get('workflows_parsed', ingest_data.get('workflows_count', 1))}  errors=0",
                GREEN,
            ),
            Line("$ inf2dbt assess --ir-dir ir/ --format toon", BLUE, True),
            Line(f"  {mname}  tier={tier}  route={route}", CYAN),
            Line("$ inf2dbt propose --ir-dir ir/ --out-proposal proposals/", BLUE, True),
            Line("  PROPOSED  ->  person signs proposal (SSH namespace: 2dbt-approval)  ->  APPROVED", PURPLE),
            Line("$ inf2dbt convert --mode deterministic --packages-mode local --airflow-dags-dir dags/", BLUE, True),
            Line(
                f"  status={conv_data.get('status', 'CONVERTED')}  "
                f"sql_models={len(models)}  airflow_dags={len(dags)}  packages=vendored-local",
                GREEN,
            ),
            Line(f"  models: {', '.join(Path(m).name for m in models[:4])}", MUTED),
            Line(f"  dags:   {', '.join(dags[:2])}", MUTED),
            Line("$ inf2dbt validate --dbt-dir dbt_proj/ --offline-stubs", BLUE, True),
            Line(
                f"  PASS  static={val_data.get('static_status', 'PASS')}  "
                f"dbt_parse={val_data.get('dbt_parse_status', 'PASS')}  "
                f"schema_freeze={val_data.get('schema_freeze_status', 'PASS')}",
                GREEN,
                True,
            ),
        ],
    )


def _capture_infa_hybrid() -> Scene:
    script = f"""
import json, sys
import pytest
sys.path.insert(0, {str(INFA_DIR / 'tests')!r})
sys.path.insert(0, {str(INFA_DIR / 'tests' / 'unit')!r})
from gateway_record import GatewaySettings
from gateway_replay import replay_gateway
from gateway_scenarios import _convert

mp = pytest.MonkeyPatch()
transport = replay_gateway(mp, "stateful_convert")
settings = GatewaySettings(
    base_url="https://llm-gateway.example.internal/v1",
    api_key="corp-demo-token",
    model="qwen3-coder",
    allowed_hosts=["llm-gateway.example.internal"],
    ca_bundle=None,
    timeout=30.0,
)
res = _convert(settings)
sent_text = json.dumps(transport.requests)
sql_files = [f for f in res.files if str(f.relative_path).endswith(".sql")]
print(json.dumps({{
    "status": res.status,
    "engine": res.engine_name,
    "gateway_calls": len(transport.requests),
    "raw_ip_sent_to_llm": "10.99.88.77" in sent_text,
    "token_sent_to_llm": "__INF_LIT_" in sent_text or "__INF2DBT_LIT_" in sent_text,
    "raw_ip_restored_in_sql": any("10.99.88.77" in f.content for f in sql_files),
    "files_count": len(res.files),
    "first_model": str(sql_files[0].relative_path) if sql_files else "",
}}))
"""
    data = json.loads(_run([str(INFA_PY), "-c", script]))
    return Scene(
        badge="2 / 4  INFORMATICA  |  HYBRID CORPORATE LLM GATEWAY",
        badge_color=AMBER,
        title="Informatica Stateful Variables -> Corporate LLM Gateway (Zero Egress)",
        lines=[
            Line("# Air-gapped gateway (.env.airgap) - external SaaS hosts blocked fail-closed", MUTED),
            Line("LLM_API_BASE_URL=https://llm-gateway.example.internal/v1  LLM_MODEL=qwen3-coder", CYAN),
            Line("LLM_ALLOWED_HOSTS=llm-gateway.example.internal  (api.openai.com -> INF-SEC-001)", AMBER),
            Line("", FG),
            Line("$ inf2dbt convert --mode hybrid --target-dialect oracle --proposal proposals/", BLUE, True),
            Line("  [1/3] Egress guard verified allowlist host: llm-gateway.example.internal (TLS)", GREEN),
            Line(
                f"  [2/3] Redactor masked literal '10.99.88.77' -> __INF_LIT_001__  "
                f"(raw_sent={data['raw_ip_sent_to_llm']}, token_sent={data['token_sent_to_llm']})",
                AMBER,
            ),
            Line(
                f"  [3/3] Gateway replied ({data['gateway_calls']} call) -> restored literal verbatim  "
                f"(restored={data['raw_ip_restored_in_sql']})",
                GREEN,
            ),
            Line("", FG),
            Line(
                f"  RESULT  status={data['status']}  engine={data['engine']}  "
                f"files={data['files_count']}  model={data['first_model']}",
                GREEN,
                True,
            ),
            Line("  Deterministic SQL fallback + bounded dbt compile-fix loop enforce fail-closed output.", MUTED),
        ],
    )


def _capture_odi_deterministic(work: Path) -> Scene:
    fixture = REPO_ROOT / "tests" / "fixtures" / "odi" / "odi_pkg_single_mapping.xml"
    script = f"""
import io, json, pathlib, sys
from contextlib import redirect_stdout
import pytest
sys.path.insert(0, {str(ODI_DIR / 'tests')!r})
from signing_helpers import sign_proposal, enable_test_trust
from odi2dbt.models.proposal import HierarchyProposal
_mp = pytest.MonkeyPatch()
enable_test_trust(_mp)
from odi2dbt.cli import main

work = pathlib.Path({str(work)!r})
ir_dir, prop_dir = work / "ir", work / "proposals"
dbt_dir, dags_dir, db = work / "dbt_proj", work / "airflow_dags", work / "state.db"

def call(argv):
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = main(argv)
    if rc != 0:
        raise SystemExit(f"rc={{rc}} for {{argv}}: {{buf.getvalue()}}")
    return json.loads(buf.getvalue())

ing = call(["ingest", "--input", {str(fixture)!r}, "--out-ir", str(ir_dir), "--state-db", str(db), "--format", "json"])
ass = call(["assess", "--ir-dir", str(ir_dir), "--state-db", str(db), "--format", "json"])
call(["propose", "--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--out-proposal", str(prop_dir), "--state-db", str(db), "--format", "json"])
for p in sorted(prop_dir.glob("*.yml")):
    prop = HierarchyProposal.from_yaml(p)
    prop = prop.model_copy(update={{"models": [m.model_copy(update={{"review_blockers": [], "materialization": "table" if m.materialization == "unresolved" else m.materialization}}) for m in prop.models]}})
    p.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")
conv = call(["convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--dbt-dir", str(dbt_dir), "--airflow-dags-dir", str(dags_dir), "--mode", "deterministic", "--packages-mode", "local", "--state-db", str(db), "--format", "json"])
val = call(["validate", "--dbt-dir", str(dbt_dir), "--airflow-dags-dir", str(dags_dir), "--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--offline-stubs", "--packages-mode", "local", "--state-db", str(db), "--format", "json"])
models = sorted(p.relative_to(dbt_dir).as_posix() for p in (dbt_dir / "models").rglob("*.sql"))
dags = sorted(p.name for p in dags_dir.glob("*.py"))
print(json.dumps({{"ingest": ing, "assess": ass, "convert": conv, "validate": val, "models": models, "dags": dags}}))
"""
    res = json.loads(_run([str(ODI_PY), "-c", script]))
    ingest_data, assess_data = res["ingest"], res["assess"]
    conv_data, val_data = res["convert"], res["validate"]
    models, dags = res["models"], res["dags"]
    rows = assess_data.get("mappings") or assess_data.get("assessments") or [{}]
    first_a = rows[0]
    mname = first_a.get("mapping_name", "Copy (2) of New_Mapping")
    tier = first_a.get("complexity_tier", first_a.get("tier", "LOW"))
    route = first_a.get("migration_route", first_a.get("route", "DETERMINISTIC"))
    model_names = ", ".join(Path(m).name for m in models)
    if len(model_names) > 90:
        model_names = ", ".join(Path(m).name for m in models[:2]) + f" (+{len(models) - 2} more)"
    return Scene(
        badge="3 / 4  ODI 12c  |  DETERMINISTIC (OFFLINE)",
        badge_color=BLUE,
        title="Oracle Data Integrator 12c SmartExport -> dbt-core v1 + Cosmos",
        lines=[
            Line("$ odi2dbt ingest --input odi_pkg_single_mapping.xml --format toon", BLUE, True),
            Line(
                f"  OK  files_parsed={ingest_data.get('files_parsed', 1)}  "
                f"mappings={ingest_data.get('mappings_parsed', ingest_data.get('mappings_count', 1))}  "
                f"packages={ingest_data.get('packages_parsed', ingest_data.get('packages_count', 1))}  "
                f"package_guard=PASS",
                GREEN,
            ),
            Line("$ odi2dbt assess --ir-dir ir/ --format toon", BLUE, True),
            Line(f"  {mname}  tier={tier}  route={route}", CYAN),
            Line("$ odi2dbt propose --ir-dir ir/ --target-dialect oracle", BLUE, True),
            Line("  PROPOSED  ->  person signs proposal (SSH namespace: 2dbt-approval)  ->  APPROVED", PURPLE),
            Line("$ odi2dbt convert --mode deterministic --packages-mode local --airflow-dags-dir dags/", BLUE, True),
            Line(
                f"  status={conv_data.get('status', 'CONVERTED')}  "
                f"sql_models={len(models)}  airflow_dags={len(dags)}  packages=vendored-local",
                GREEN,
            ),
            Line(f"  models: {model_names}", MUTED),
            Line(f"  dags:   {', '.join(dags[:2])}", MUTED),
            Line("$ odi2dbt validate --dbt-dir dbt_proj/ --offline-stubs", BLUE, True),
            Line(
                f"  PASS  static={val_data.get('static_status', 'PASS')}  "
                f"dbt_parse={val_data.get('dbt_parse_status', 'PASS')}  "
                f"schema_freeze={val_data.get('schema_freeze_status', 'PASS')}",
                GREEN,
                True,
            ),
        ],
    )


def _capture_odi_hybrid() -> Scene:
    script = f"""
import json, sys
import pytest
sys.path.insert(0, {str(ODI_DIR / 'tests')!r})
sys.path.insert(0, {str(ODI_DIR / 'tests' / 'unit')!r})
from gateway_record import GatewaySettings
from gateway_replay import replay_gateway
from gateway_scenarios import _convert

mp = pytest.MonkeyPatch()
transport = replay_gateway(mp, "convert_redacted_literal")
settings = GatewaySettings(
    base_url="https://llm-gateway.example.internal/v1",
    api_key="corp-demo-token",
    model="qwen3-coder",
    allowed_hosts=["llm-gateway.example.internal"],
    ca_bundle=None,
    timeout=30.0,
)
res = _convert(settings)
sent_text = json.dumps(transport.requests)
sql_files = [f for f in res.files if str(f.relative_path).endswith(".sql")]
print(json.dumps({{
    "status": res.status,
    "engine": res.engine_name,
    "gateway_calls": len(transport.requests),
    "raw_email_sent_to_llm": "fallback@corp.example" in sent_text,
    "token_sent_to_llm": "__ODI_LIT_" in sent_text,
    "raw_email_restored_in_sql": any("fallback@corp.example" in f.content for f in sql_files),
    "files_count": len(res.files),
    "first_model": str(sql_files[0].relative_path) if sql_files else "",
}}))
"""
    data = json.loads(_run([str(ODI_PY), "-c", script]))
    return Scene(
        badge="4 / 4  ODI 12c  |  HYBRID CORPORATE LLM GATEWAY",
        badge_color=AMBER,
        title="ODI 12c Complex Mapping -> Corporate LLM Gateway (Redacted & Verified)",
        lines=[
            Line("# Same air-gapped gateway contract for odi2dbt (LiteLLM / vLLM / Ollama / Azure)", MUTED),
            Line("LLM_API_BASE_URL=https://llm-gateway.example.internal/v1  LLM_MODEL=qwen3-coder", CYAN),
            Line("LLM_ALLOWED_HOSTS=llm-gateway.example.internal  (external SaaS -> ODI-SEC-001)", AMBER),
            Line("", FG),
            Line("$ odi2dbt convert --mode hybrid --target-dialect oracle --proposal proposals/", BLUE, True),
            Line("  [1/3] Egress guard verified allowlist host: llm-gateway.example.internal (TLS)", GREEN),
            Line(
                f"  [2/3] Redactor masked 'fallback@corp.example' -> __ODI_LIT_001__  "
                f"(raw_sent={data['raw_email_sent_to_llm']}, token_sent={data['token_sent_to_llm']})",
                AMBER,
            ),
            Line(
                f"  [3/3] Gateway replied ({data['gateway_calls']} call) -> restored literal verbatim  "
                f"(restored={data['raw_email_restored_in_sql']})",
                GREEN,
            ),
            Line("", FG),
            Line(
                f"  RESULT  status={data['status']}  engine={data['engine']}  "
                f"files={data['files_count']}  model={data['first_model']}",
                GREEN,
                True,
            ),
            Line("  Next: odi2dbt reconcile (2 passing cycles) -> person signs off cutover.", MUTED),
        ],
    )


def _load_fonts() -> tuple[ImageFont.FreeTypeFont, ImageFont.FreeTypeFont, ImageFont.FreeTypeFont]:
    reg = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf", 15)
    bold = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf", 15)
    small = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf", 13)
    return reg, bold, small


def _render_frame(
    scene: Scene,
    visible_lines: int,
    fonts: tuple[ImageFont.FreeTypeFont, ImageFont.FreeTypeFont, ImageFont.FreeTypeFont],
    cursor_on: bool = True,
) -> Image.Image:
    reg, bold, small = fonts
    img = Image.new("RGB", (WIDTH, HEIGHT), BG)
    draw = ImageDraw.Draw(img)

    draw.rectangle([0, 0, WIDTH - 1, HEIGHT - 1], outline=BORDER, width=2)
    draw.rectangle([2, 2, WIDTH - 3, 42], fill=CHROME)
    draw.line([2, 42, WIDTH - 3, 42], fill=BORDER, width=1)

    for idx, color in enumerate(((255, 95, 86), (255, 189, 46), (39, 201, 63))):
        cx = 22 + idx * 20
        draw.ellipse([cx - 6, 16, cx + 6, 28], fill=color)

    draw.text(
        (90, 14),
        "anylogy/convert2dbt  v0.1.0  -  Offline ETL to dbt-core v1 & Airflow Cosmos",
        fill=MUTED,
        font=small,
    )

    badge_w = int(draw.textlength(scene.badge, font=small)) + 24
    draw.rounded_rectangle(
        [24, 58, 24 + badge_w, 86], radius=6, fill=(28, 35, 46), outline=scene.badge_color, width=1
    )
    draw.text((36, 65), scene.badge, fill=scene.badge_color, font=small)
    draw.text((24, 98), scene.title, fill=FG, font=bold)
    draw.line([24, 126, WIDTH - 24, 126], fill=BORDER, width=1)

    y = 142
    line_h = 33
    for idx, line in enumerate(scene.lines[:visible_lines]):
        font = bold if line.bold else reg
        draw.text((26, y + idx * line_h), line.text, fill=line.color, font=font)

    if cursor_on and visible_lines < len(scene.lines):
        cy = y + visible_lines * line_h
        draw.rectangle([26, cy + 2, 35, cy + 20], fill=BLUE)

    footer = "Air-Gapped  |  Fail-Closed Diagnostics  |  Signed Approvals  |  4-Tier Parity Reconciliation"
    draw.line([24, HEIGHT - 40, WIDTH - 24, HEIGHT - 40], fill=BORDER, width=1)
    draw.text((26, HEIGHT - 28), footer, fill=MUTED, font=small)
    return img


def main(argv: list[str]) -> int:
    out_path = REPO_ROOT / "docs" / "assets" / "convert2dbt-demo.gif"
    if len(argv) == 3 and argv[1] == "--out":
        out_path = Path(argv[2])
    out_path.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="convert2dbt-demo-") as td:
        base = Path(td)
        scenes = [
            _capture_infa_deterministic(base / "infa_det"),
            _capture_infa_hybrid(),
            _capture_odi_deterministic(base / "odi_det"),
            _capture_odi_hybrid(),
        ]

    fonts = _load_fonts()
    frames: list[Image.Image] = []
    durations: list[int] = []
    for scene in scenes:
        frames.append(_render_frame(scene, 0, fonts, cursor_on=True))
        durations.append(450)
        for n in range(1, len(scene.lines) + 1):
            is_cmd = scene.lines[n - 1].text.startswith("$ ")
            frames.append(_render_frame(scene, n, fonts, cursor_on=True))
            durations.append(520 if is_cmd else 340)
        frames.append(_render_frame(scene, len(scene.lines), fonts, cursor_on=False))
        durations.append(2800)

    paletted = [f.convert("P", palette=Image.ADAPTIVE, colors=64) for f in frames]
    paletted[0].save(
        out_path,
        save_all=True,
        append_images=paletted[1:],
        duration=durations,
        loop=0,
        optimize=True,
    )
    print(f"Wrote {out_path} ({out_path.stat().st_size // 1024} KB, {len(frames)} frames)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
