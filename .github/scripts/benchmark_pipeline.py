#!/usr/bin/env python3
"""Repeatable offline pipeline benchmark for inf2dbt and odi2dbt.

Times ingest, assess, propose, approve, convert, and validate through each skill's CLI
``main()`` entry point. Each stage runs in a fresh Python process, so its time includes the
interpreter and import time that a user waits for. Python bytecode is cached in a temporary
folder and warmed up first, as in an installed skill that has run once. CLI startup time is also
reported on its own, as the median of three processes that only import ``<pkg>.cli``.

dbt itself is not timed or executed. Validate runs without ``--dbt-compile``, and
``find_dbt_executable`` is replaced in every stage so no ``dbt --version`` probe runs
even if dbt is installed on the machine.

Usage:
    benchmark_pipeline.py --skill infa|odi [--estate N] [--repeat R] [--only SUBSTR]
                          [--out DIR] [--json FILE]
    benchmark_pipeline.py --compare DIR_A DIR_B
"""

from __future__ import annotations

import argparse
import importlib
import importlib.util
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILLS_DIR = REPO_ROOT / ".agents" / "skills"
STAGES: tuple[str, ...] = ("ingest", "assess", "propose", "approve", "convert", "validate")
CLI_START_SAMPLES = 3
CHILD_CRASHED = 70
# Import every module of the package once, so that no timed stage compiles source.
WARM_UP = """
import importlib, pkgutil, sys
package = importlib.import_module(sys.argv[1])
for module in pkgutil.walk_packages(package.__path__, package.__name__ + "."):
    if not module.name.endswith("__main__"):
        importlib.import_module(module.name)
"""

_EXCLUDED_SUFFIXES = (
    ".db",
    ".db-wal",
    ".db-shm",
    ".db-journal",
    ".sqlite",
    ".sqlite3",
    ".lock",
    ".log",
)
_ISO_TIMESTAMP_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?"
)
_RUN_ID_RE = re.compile(r"\brun_[0-9a-fA-F]+\b")
_LATENCY_JSON_RE = re.compile(
    r'("(?:latency|elapsed|duration)_(?:ms|s|sec|seconds)"\s*:\s*)\d+(?:\.\d+)?'
)
_LATENCY_YAML_RE = re.compile(
    r"(\b(?:latency|elapsed|duration)_(?:ms|s|sec|seconds)\s*:\s*)\d+(?:\.\d+)?"
)


@dataclass(frozen=True)
class SkillSpec:
    alias: str
    dir_name: str
    package: str
    fixture_dir_name: str

    @property
    def skill_dir(self) -> Path:
        return SKILLS_DIR / self.dir_name

    @property
    def fixtures_dir(self) -> Path:
        return REPO_ROOT / "tests" / "fixtures" / self.fixture_dir_name

    @property
    def needs_propose_dialect(self) -> bool:
        return self.alias == "odi"


SKILL_SPECS: dict[str, SkillSpec] = {
    "infa": SkillSpec("infa", "informatica-to-dbt", "inf2dbt", "informatica"),
    "odi": SkillSpec("odi", "odi-to-dbt", "odi2dbt", "odi"),
}


@dataclass(frozen=True)
class ChildResult:
    elapsed_s: float
    exit_code: int
    output: str


@dataclass
class StageRecord:
    samples_s: list[float]
    exit_code: int
    error: str = ""

    @property
    def best_s(self) -> float:
        return min(self.samples_s)


def run_child(package: str, argv: list[str]) -> int:
    """Run one CLI stage in this process, with test trust and without a dbt lookup."""
    cli = importlib.import_module(f"{package}.cli")
    trust = importlib.import_module(f"{package}.core.human_signature")
    trust.check_protected = lambda path: None  # the parent's trust folder is a temp folder
    # Every command looks up dbt for the ledger. Older versions have no dbt_executable module.
    lookup_modules = [cli]
    if importlib.util.find_spec(f"{package}.validate.dbt_executable"):
        lookup_modules.append(importlib.import_module(f"{package}.validate.dbt_executable"))
    if argv[0] == "validate" or len(lookup_modules) == 1:
        lookup_modules.append(importlib.import_module(f"{package}.validate.dbt_validator"))
    for module in lookup_modules:
        module.find_dbt_executable = lambda *_args, **_kwargs: None
    try:
        rc = cli.main(argv)
    except Exception:
        traceback.print_exc()
        return CHILD_CRASHED
    return int(rc or 0)


def measure_cli_start(package: str, samples: int = CLI_START_SAMPLES) -> tuple[float, list[float]]:
    """Return median and raw durations of fresh processes importing ``<package>.cli``."""
    raw: list[float] = []
    cmd = [sys.executable, "-c", f"import {package}.cli"]
    for _ in range(samples):
        t0 = time.perf_counter()
        proc = subprocess.run(cmd, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        dt = time.perf_counter() - t0
        if proc.returncode != 0:
            stderr = proc.stderr.decode(errors="replace").strip()
            raise RuntimeError(f"CLI import probe failed (exit {proc.returncode}): {stderr}")
        raw.append(round(dt, 4))
    return round(statistics.median(raw), 4), raw


def run_stage(package: str, stage: str, name: str, argv: list[str]) -> ChildResult:
    """Time one CLI command in a fresh process."""
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", package, *argv]
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, check=False, capture_output=True, text=True)
    elapsed = time.perf_counter() - t0
    output = (proc.stderr + proc.stdout)[-1000:]
    if proc.returncode == CHILD_CRASHED or proc.returncode < 0:
        raise RuntimeError(f"{name}/{stage} raised an exception:\n{output.strip()}")
    return ChildResult(elapsed_s=elapsed, exit_code=proc.returncode, output=output)


def _ir_has_manifest(ir_dir: Path) -> bool:
    return (ir_dir / "manifest.json").is_file() and (ir_dir / "mappings").is_dir()


def _ir_has_mappings(ir_dir: Path) -> bool:
    manifest_path = ir_dir / "manifest.json"
    if not manifest_path.is_file():
        return False
    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    mappings = data.get("mappings")
    return isinstance(mappings, list) and len(mappings) > 0


def _record_stage(
    results: dict[str, StageRecord],
    stage: str,
    res: ChildResult,
) -> None:
    elapsed = round(res.elapsed_s, 4)
    existing = results.get(stage)
    if existing is None:
        results[stage] = StageRecord(
            samples_s=[elapsed],
            exit_code=res.exit_code,
            error=res.output.strip() if res.exit_code != 0 else "",
        )
        return
    existing.samples_s.append(elapsed)
    existing.exit_code = res.exit_code
    if res.exit_code != 0:
        existing.error = res.output.strip()


def run_input(
    spec: SkillSpec,
    signing_helpers: Any,
    out_dir: Path,
    name: str,
    *,
    repeat: int,
    source_xml: Path | None = None,
    prebuilt_ir: Path | None = None,
) -> dict[str, StageRecord]:
    """Run and time pipeline stages for one fixture XML or pre-built estate IR."""
    work_dir = out_dir / name
    results: dict[str, StageRecord] = {}
    for _ in range(repeat):
        shutil.rmtree(work_dir, ignore_errors=True)
        work_dir.mkdir(parents=True)
        ir_dir = prebuilt_ir if prebuilt_ir is not None else work_dir / "ir"
        prop_dir = work_dir / "prop"
        dbt_dir = work_dir / "dbt"
        db_args = ["--state-db", str(work_dir / "state.db"), "--format", "json"]
        dialect_args = ["--target-dialect", "duckdb"]
        propose_dialect = dialect_args if spec.needs_propose_dialect else []

        ingest_rc = 0
        if source_xml is not None:
            res = run_stage(
                spec.package,
                "ingest",
                name,
                ["ingest", "--input", str(source_xml), "--out-ir", str(ir_dir), *db_args],
            )
            _record_stage(results, "ingest", res)
            ingest_rc = res.exit_code
            if ingest_rc != 0 and not _ir_has_manifest(ir_dir):
                continue

        res = run_stage(spec.package, "assess", name, ["assess", "--ir-dir", str(ir_dir), *db_args])
        _record_stage(results, "assess", res)

        if ingest_rc != 0 or not _ir_has_mappings(ir_dir):
            continue

        res = run_stage(
            spec.package,
            "propose",
            name,
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_dir),
                *propose_dialect,
                *db_args,
            ],
        )
        _record_stage(results, "propose", res)
        if not list(prop_dir.glob("*.yml")):
            continue

        approve_argv = ["approve", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir), *db_args]
        req_res = run_stage(spec.package, "approve-request", name, approve_argv)
        if req_res.exit_code not in (0, 1):
            detail = req_res.output.strip() or f"exit {req_res.exit_code}"
            raise RuntimeError(f"{name}/approve request failed:\n{detail}")
        signing_helpers.sign_approval_requests(prop_dir)

        res = run_stage(spec.package, "approve", name, approve_argv)
        _record_stage(results, "approve", res)

        res = run_stage(
            spec.package,
            "convert",
            name,
            [
                "convert",
                "--proposal",
                str(prop_dir),
                "--ir-dir",
                str(ir_dir),
                *dialect_args,
                "--dbt-dir",
                str(dbt_dir),
                "--mode",
                "deterministic",
                "--schema-freeze",
                "true",
                "--packages-mode",
                "local",
                *db_args,
            ],
        )
        _record_stage(results, "convert", res)

        res = run_stage(
            spec.package,
            "validate",
            name,
            [
                "validate",
                "--dbt-dir",
                str(dbt_dir),
                "--ir-dir",
                str(ir_dir),
                *dialect_args,
                "--packages-mode",
                "local",
                *db_args,
            ],
        )
        _record_stage(results, "validate", res)

    return results


def _format_cell(record: StageRecord | None) -> str:
    if record is None:
        return "-"
    text = f"{record.best_s:.3f}s"
    if record.exit_code == 1:
        return f"{text}*"
    if record.exit_code != 0:
        return f"{text} (rc={record.exit_code})"
    return text


def compute_totals(
    all_results: dict[str, dict[str, StageRecord]],
) -> tuple[dict[str, float], float]:
    stage_totals = {stage: 0.0 for stage in STAGES}
    for stages in all_results.values():
        for stage in STAGES:
            rec = stages.get(stage)
            if rec is not None:
                stage_totals[stage] += rec.best_s
    stage_totals = {stage: round(val, 4) for stage, val in stage_totals.items()}
    return stage_totals, round(sum(stage_totals.values()), 4)


def format_markdown_table(
    package: str,
    cli_start_s: float,
    repeat: int,
    all_results: dict[str, dict[str, StageRecord]],
) -> str:
    lines = [
        f"CLI start (median of {CLI_START_SAMPLES} imports of {package}.cli): {cli_start_s:.3f}s"
        f". Stages: fresh process each, best of {repeat} repeat(s), dbt disabled",
        "",
        "| Input | " + " | ".join(STAGES) + " | total |",
        "| --- | " + " | ".join("---:" for _ in (*STAGES, "total")) + " |",
    ]
    saw_exit_one = False
    for name, stages in all_results.items():
        row_total = sum(rec.best_s for rec in stages.values())
        cells: list[str] = []
        for stage in STAGES:
            rec = stages.get(stage)
            if rec is not None and rec.exit_code == 1:
                saw_exit_one = True
            cells.append(_format_cell(rec))
        lines.append(f"| {name} | " + " | ".join(cells) + f" | {row_total:.3f}s |")

    stage_totals, grand_total = compute_totals(all_results)
    total_cells = [f"{stage_totals[stage]:.3f}s" for stage in STAGES]
    lines.append("| **Total** | " + " | ".join(total_cells) + f" | **{grand_total:.3f}s** |")
    if saw_exit_one:
        lines.append("")
        lines.append("* exit code 1 (expected on fixtures with rejected or blocked mappings)")
    return "\n".join(lines)


def _is_compared_file(rel: Path) -> bool:
    parts = rel.parts
    if not any(part in {"dbt", "ir"} for part in parts[:-1]):
        return False
    name = rel.name.lower()
    if name.endswith(_EXCLUDED_SUFFIXES) or name == ".lock":
        return False
    if name.endswith(".jsonl") and "runs" in parts:
        return False
    return True


def _collect_compared_files(root: Path) -> dict[Path, Path]:
    files: dict[Path, Path] = {}
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        if _is_compared_file(rel):
            files[rel] = path
    return files


def _normalize_bytes(data: bytes, roots: list[str]) -> bytes | str:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return data
    for root in sorted({r for r in roots if r}, key=len, reverse=True):
        text = text.replace(root, "<ROOT>")
    text = _ISO_TIMESTAMP_RE.sub("<TIMESTAMP>", text)
    text = _RUN_ID_RE.sub("<RUN_ID>", text)
    text = _LATENCY_JSON_RE.sub(r"\1<LATENCY>", text)
    text = _LATENCY_YAML_RE.sub(r"\1<LATENCY>", text)
    return text


def compare_outputs(dir_a: Path, dir_b: Path) -> int:
    """Compare normalized dbt/ and ir/ outputs across two ``--out`` directories."""
    if not dir_a.is_dir() or not dir_b.is_dir():
        print(f"error: both paths must be directories: {dir_a}, {dir_b}", file=sys.stderr)
        return 1
    files_a = _collect_compared_files(dir_a)
    files_b = _collect_compared_files(dir_b)
    all_rels = sorted(set(files_a) | set(files_b))
    if not all_rels:
        print("error: zero files compared under dbt/ or ir/", file=sys.stderr)
        return 1

    roots_a = [str(dir_a.resolve()), str(dir_a).rstrip(os.sep)]
    roots_b = [str(dir_b.resolve()), str(dir_b).rstrip(os.sep)]
    diffs = 0
    for rel in all_rels:
        rel_str = rel.as_posix()
        if rel not in files_a:
            print(f"only in {dir_b}: {rel_str}")
            diffs += 1
        elif rel not in files_b:
            print(f"only in {dir_a}: {rel_str}")
            diffs += 1
        else:
            norm_a = _normalize_bytes(files_a[rel].read_bytes(), roots_a)
            norm_b = _normalize_bytes(files_b[rel].read_bytes(), roots_b)
            if norm_a != norm_b:
                print(f"differs: {rel_str}")
                diffs += 1

    print(f"Compared {len(all_rels)} file(s): {diffs} differing.")
    return 1 if diffs else 0


def _build_json_payload(
    spec: SkillSpec,
    repeat: int,
    estate: int,
    cli_start_s: float,
    cli_samples_s: list[float],
    all_results: dict[str, dict[str, StageRecord]],
) -> dict[str, Any]:
    stage_totals, grand_total = compute_totals(all_results)
    inputs: dict[str, dict[str, dict[str, Any]]] = {}
    for name, stages in all_results.items():
        inputs[name] = {}
        for stage, rec in stages.items():
            entry: dict[str, Any] = {
                "best_s": rec.best_s,
                "samples_s": rec.samples_s,
                "exit_code": rec.exit_code,
            }
            if rec.error:
                entry["error"] = rec.error
            inputs[name][stage] = entry
    return {
        "skill": spec.alias,
        "package": spec.package,
        "repeat": repeat,
        "estate": estate,
        "cli_start_s": cli_start_s,
        "cli_start_samples_s": cli_samples_s,
        "inputs": inputs,
        "totals": {**stage_totals, "total": grand_total},
    }


def _run_benchmark(args: argparse.Namespace) -> int:
    if args.repeat < 1:
        print("error: --repeat must be >= 1", file=sys.stderr)
        return 2
    if args.estate < 0:
        print("error: --estate must be >= 0", file=sys.stderr)
        return 2

    spec = SKILL_SPECS[args.skill]
    sys.path[:0] = [str(spec.skill_dir / "tests"), str(spec.skill_dir / "tests" / "integration")]

    import pytest
    import signing_helpers

    monkeypatch = pytest.MonkeyPatch()
    bytecode_dir = tempfile.TemporaryDirectory(prefix=f"{spec.package}-bench-pyc-")
    monkeypatch.setenv("PYTHONPYCACHEPREFIX", bytecode_dir.name)
    monkeypatch.delenv("PYTHONDONTWRITEBYTECODE", raising=False)
    subprocess.run(
        [sys.executable, "-c", WARM_UP, spec.package], check=True, stdout=subprocess.DEVNULL
    )
    cli_start_s, cli_samples_s = measure_cli_start(spec.package)
    signing_helpers.enable_test_trust(monkeypatch)

    tmp_ctx: tempfile.TemporaryDirectory[str] | None = None
    if args.out is not None:
        out_dir = Path(args.out)
        out_dir.mkdir(parents=True, exist_ok=True)
    else:
        tmp_ctx = tempfile.TemporaryDirectory(prefix=f"{spec.package}-bench-")
        out_dir = Path(tmp_ctx.name)

    try:
        all_results: dict[str, dict[str, StageRecord]] = {}
        fixtures = sorted(
            p
            for p in spec.fixtures_dir.iterdir()
            if p.is_file() and p.suffix.lower() == ".xml" and args.only in p.name
        )
        for xml_path in fixtures:
            all_results[xml_path.stem] = run_input(
                spec,
                signing_helpers,
                out_dir,
                xml_path.stem,
                repeat=args.repeat,
                source_xml=xml_path,
            )

        if args.estate > 0:
            import dag_scale_estate

            estate_dir = out_dir / f"estate_ir_{args.estate}"
            shutil.rmtree(estate_dir, ignore_errors=True)
            estate_dir.mkdir(parents=True)
            sources = max(1, args.estate // 4)
            ir_dir = Path(dag_scale_estate.write_estate_ir(estate_dir, args.estate, sources))
            estate_name = f"estate{args.estate}"
            all_results[estate_name] = run_input(
                spec,
                signing_helpers,
                out_dir,
                estate_name,
                repeat=args.repeat,
                prebuilt_ir=ir_dir,
            )

        if not all_results:
            raise RuntimeError("nothing to time: no fixture matches --only and --estate is 0")
        print(format_markdown_table(spec.package, cli_start_s, args.repeat, all_results))

        if args.json is not None:
            json_path = Path(args.json)
            json_path.parent.mkdir(parents=True, exist_ok=True)
            payload = _build_json_payload(
                spec, args.repeat, args.estate, cli_start_s, cli_samples_s, all_results
            )
            json_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        return 0
    finally:
        monkeypatch.undo()
        bytecode_dir.cleanup()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Benchmark inf2dbt or odi2dbt pipeline stages.")
    parser.add_argument("--skill", choices=tuple(SKILL_SPECS), help="Skill to benchmark.")
    parser.add_argument(
        "--estate",
        type=int,
        default=100,
        help="Synthetic estate mapping count (0 turns it off; default: 100).",
    )
    parser.add_argument(
        "--repeat",
        type=int,
        default=3,
        help="Repetitions per input; keeps best time of each stage (default: 3).",
    )
    parser.add_argument("--only", default="", help="Filter fixture XML filenames by substring.")
    parser.add_argument("--out", help="Keep work directories under this path.")
    parser.add_argument("--json", help="Write structured results as JSON to this file.")
    parser.add_argument(
        "--compare",
        nargs=2,
        metavar=("DIR_A", "DIR_B"),
        help="Compare normalized dbt/ and ir/ outputs of two --out directories.",
    )
    args = parser.parse_args(argv)
    if args.compare is None and args.skill is None:
        parser.error("--skill is required unless --compare is used")
    if args.compare is not None and args.skill is not None:
        parser.error("--compare cannot be combined with --skill")
    return args


def main(argv: list[str] | None = None) -> int:
    raw = sys.argv[1:] if argv is None else argv
    if raw[:1] == ["--child"]:
        return run_child(raw[1], raw[2:])
    args = _parse_args(raw)
    if args.compare is not None:
        return compare_outputs(Path(args.compare[0]), Path(args.compare[1]))
    try:
        return _run_benchmark(args)
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
