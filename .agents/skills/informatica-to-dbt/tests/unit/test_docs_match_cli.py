from __future__ import annotations

import argparse
import contextlib
import io
import os
import re
import shlex
import shutil
import subprocess
from pathlib import Path, PurePosixPath

import pytest

from inf2dbt.cli import build_parser

CLI_NAME = "inf2dbt"
SKILL_ROOT = Path(__file__).resolve().parents[2]
DOCS_TO_CHECK = [SKILL_ROOT / "SKILL.md", *sorted((SKILL_ROOT / "references").glob("*.md"))]

_EXTERNAL_TOOL_FLAGS = frozenset(
    {
        "--offline",
        "--no-sync",
        "--directory",
        "--exclude",
        "--no-index",
        "--find-links",
        "--require-hashes",
        "--base-url",
        "--allowed-hosts",
        "--model",
        "--profiles-dir",
        "--project-dir",
        "--empty",
    }
)

_CMD_LINE_RE = re.compile(r"(?:^|[`\s])(?:\.venv/bin/)?inf2dbt\s+([a-z][a-z0-9_-]*)(.*)")
_FLAG_RE = re.compile(r"(?<![A-Za-z0-9_-])--[a-z][a-z0-9-]*")
_INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")
_REF_LINK_RE = re.compile(r"\((references/[A-Za-z0-9_.-]+\.md)\)")
_NON_CLI_SPAN_PREFIXES = ("uv ", "pip ", "tar ", "dbt ", "python ", "pytest ", "ruff ", "scripts/")


def _cli_subcommand_flags() -> dict[str, set[str]]:
    parser = build_parser()
    subcommands: dict[str, set[str]] = {}
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, subparser in action.choices.items():
                flags = {
                    opt
                    for sub_act in subparser._actions
                    for opt in sub_act.option_strings
                    if opt.startswith("--")
                }
                subcommands[name] = flags
    return subcommands


def _extract_cli_invocations(text: str) -> list[tuple[int, str, str]]:
    lines = text.splitlines()
    invocations: list[tuple[int, str, str]] = []
    i = 0
    while i < len(lines):
        line = lines[i]
        m = _CMD_LINE_RE.search(line)
        if m:
            subcmd = m.group(1)
            if subcmd in ("<command>", "...") or subcmd.startswith("-"):
                i += 1
                continue
            rest_parts = [m.group(2)]
            start_line = i + 1
            while rest_parts[-1].rstrip().endswith("\\") and i + 1 < len(lines):
                i += 1
                rest_parts.append(lines[i])
            full_rest = " ".join(p.rstrip().rstrip("\\") for p in rest_parts)
            if "`" in line[: m.start() + 1] and "`" in full_rest:
                full_rest = full_rest.split("`", 1)[0]
            invocations.append((start_line, subcmd, full_rest))
        i += 1
    return invocations


def test_every_documented_cli_command_and_flag_exists_in_parser() -> None:
    subcommands = _cli_subcommand_flags()
    all_flags = set().union(*subcommands.values())
    errors: list[str] = []

    for doc_path in DOCS_TO_CHECK:
        rel = doc_path.relative_to(SKILL_ROOT)
        text = doc_path.read_text(encoding="utf-8")

        for line_no, subcmd, rest in _extract_cli_invocations(text):
            if subcmd not in subcommands:
                errors.append(f"{rel}:{line_no}: unknown subcommand 'inf2dbt {subcmd}'")
                continue
            allowed = subcommands[subcmd]
            for flag in _FLAG_RE.findall(rest):
                if flag not in allowed:
                    errors.append(
                        f"{rel}:{line_no}: flag '{flag}' does not exist on 'inf2dbt {subcmd}'"
                    )

        for match in _INLINE_CODE_RE.finditer(text):
            span = match.group(1).strip()
            if span.startswith(_NON_CLI_SPAN_PREFIXES) or span.startswith("-- "):
                continue
            for flag in _FLAG_RE.findall(span):
                if flag in _EXTERNAL_TOOL_FLAGS:
                    continue
                if flag not in all_flags:
                    line_no = text.count("\n", 0, match.start()) + 1
                    errors.append(
                        f"{rel}:{line_no}: inline flag '{flag}' in `{span}` not found in inf2dbt"
                    )

    assert errors == [], "\n".join(errors)


_SHELL_FENCE_LANGS = frozenset({"bash", "sh", "shell"})
_FENCE_RE = re.compile(r"^\s*```(\S*)\s*$")
_PLACEHOLDER_RE = re.compile(r"<([^<>\n]+)>")
_SENTINEL_RE = re.compile(r"__PH(\d+)__")
_OPTIONAL_GROUP_RE = re.compile(r"\[(-[^\[\]]*)\]")
_GROUP_ALTERNATIVE_RE = re.compile(r"\s\|\s")
_ENV_ASSIGNMENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
_COMMAND_SEPARATORS = frozenset({"&&", "||", ";", "|", "&"})
_REDIRECTIONS = frozenset({">", ">>", "<", ">&", "&>"})
_SAMPLE_VALUES = ("1", "x", "/x", "/x/profiles.yml", "2026-01-01..2026-01-02")
_LEADING_DIR_SENTINEL_RE = re.compile(r"^__PH\d+__(?=/)")

# uv 0.12 grammar for the forms the docs use. A global option may come before or after the
# subcommand; a `run` option must come after `run` and before the command it runs.
_UV_GLOBAL_FLAGS = frozenset({"--offline", "--no-cache", "-n", "--quiet", "-q", "--verbose", "-v"})
_UV_GLOBAL_VALUED = frozenset({"--directory", "--project", "--cache-dir"})
_UV_RUN_FLAGS = frozenset({"--no-sync", "--frozen", "--locked", "--no-dev", "--isolated"})
_UV_RUN_VALUED = frozenset({"--with", "--python", "--group", "--env-file"})


def _shell_fences(text: str) -> list[tuple[str, int, str]]:
    out: list[tuple[str, int, str]] = []
    lines = text.splitlines()
    lang: str | None = None
    i = 0
    while i < len(lines):
        fence = _FENCE_RE.match(lines[i])
        if fence:
            lang = None if lang is not None else fence.group(1)
            i += 1
            continue
        if lang is not None:
            start, parts = i + 1, [lines[i].strip()]
            while parts[-1].endswith("\\") and i + 1 < len(lines):
                parts[-1] = parts[-1][:-1]
                i += 1
                parts.append(lines[i].strip())
            logical = " ".join(parts).strip()
            if logical and not logical.startswith("#"):
                out.append((lang, start, logical))
        i += 1
    return out


def _expand_optional_groups(line: str) -> tuple[list[str], list[str]]:
    groups = list(_OPTIONAL_GROUP_RE.finditer(line))
    problems = [
        f"'[{g.group(1)}]': write value alternatives as <a|b>; a bare | is a shell pipe"
        for g in groups
        if "|" in _GROUP_ALTERNATIVE_RE.sub(" ", g.group(1))
    ]
    alternatives = [[a.strip() for a in _GROUP_ALTERNATIVE_RE.split(g.group(1))] for g in groups]

    def render(chosen: list[str]) -> str:
        out, pos = [], 0
        for group, text in zip(groups, chosen, strict=True):
            out += [line[pos : group.start()], text]
            pos = group.end()
        return "".join([*out, line[pos:]])

    variants = [render([""] * len(groups))]
    for idx, options in enumerate(alternatives):
        for option in options:
            variants.append(
                render([option if j == idx else alts[0] for j, alts in enumerate(alternatives)])
            )
    return list(dict.fromkeys(variants)), problems


def _commands(line: str) -> list[list[str]]:
    lexer = shlex.shlex(line, posix=True, punctuation_chars=";&|<>")
    lexer.whitespace_split = True
    lexer.commenters = "#"
    commands: list[list[str]] = [[]]
    skip_next = False
    for token in lexer:
        if skip_next:
            skip_next = False
        elif token in _COMMAND_SEPARATORS:
            commands.append([])
        elif token in _REDIRECTIONS:
            skip_next = True
        else:
            commands[-1].append(token)
    return [c for c in commands if c]


def _accepts(action: argparse.Action, value: str) -> bool:
    try:
        converted = action.type(value) if callable(action.type) else value
    except (argparse.ArgumentTypeError, TypeError, ValueError):
        return False
    return action.choices is None or converted in action.choices


def _concrete_argv(
    argv: list[str], placeholders: list[str], actions: dict[str, argparse.Action]
) -> tuple[list[str], list[str]]:
    out: list[str] = []
    problems: list[str] = []
    for idx, token in enumerate(argv):
        if not _SENTINEL_RE.search(token):
            out.append(token)
            continue
        whole = _SENTINEL_RE.fullmatch(token)
        action = actions.get(argv[idx - 1]) if idx else None
        if whole is None or action is None or action.nargs == 0:
            out.append(_SENTINEL_RE.sub("x", _LEADING_DIR_SENTINEL_RE.sub("/x", token)))
            continue
        text = placeholders[int(whole.group(1))]
        if "|" in text:
            alternatives = [a.strip() for a in text.split("|")]
            rejected = [a for a in alternatives if not _accepts(action, a)]
            if rejected:
                problems.append(f"{argv[idx - 1]} does not accept {rejected} from <{text}>")
            out.append(alternatives[0])
            continue
        samples = [*(action.choices or ()), *_SAMPLE_VALUES]
        value = next((s for s in samples if _accepts(action, str(s))), None)
        if value is None:
            problems.append(f"no sample value fits {argv[idx - 1]} <{text}>")
            value = "x"
        out.append(str(value))
    return out, problems


def _subcommand_actions() -> dict[str, dict[str, argparse.Action]]:
    parser = build_parser()
    sub = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    return {
        name: {opt: act for act in sp._actions for opt in act.option_strings}
        for name, sp in sub.choices.items()
    }


def _parse_cli(argv: list[str], placeholders: list[str]) -> list[str]:
    if not argv or argv[0] == "..." or _SENTINEL_RE.fullmatch(argv[0]):
        return []
    if "..." in argv:
        return [f"incomplete command (...): {CLI_NAME} {' '.join(argv)}"]
    actions = _subcommand_actions().get(argv[0], {})
    concrete, problems = _concrete_argv(argv, placeholders, actions)
    if argv[0] == "validate" and not {"--offline-stubs", "--profiles-dir"} & set(argv):
        problems.append(
            "validate without --offline-stubs or --profiles-dir runs no dbt gate (NOT_RUN)"
        )
    stderr = io.StringIO()
    try:
        with contextlib.redirect_stderr(stderr):
            build_parser().parse_args(concrete)
    except SystemExit as exc:
        if exc.code:
            last = stderr.getvalue().strip().splitlines()[-1:] or [f"exit {exc.code}"]
            problems.append(f"argparse rejects '{CLI_NAME} {' '.join(concrete)}': {last[0]}")
    return problems


def _split_uv(args: list[str]) -> tuple[list[str], list[str], list[str]]:
    def take_options(i: int, flags: frozenset[str], valued: frozenset[str], where: str) -> int:
        while i < len(args) and args[i].startswith("-"):
            name, has_inline_value, _ = args[i].partition("=")
            if name in flags:
                i += 1
            elif name in valued:
                i += 1 if has_inline_value else 2
            else:
                raise ValueError(f"'{name}' is not a uv option {where} (uv 0.12 order)")
        return i

    try:
        i = take_options(0, _UV_GLOBAL_FLAGS, _UV_GLOBAL_VALUED, "before the subcommand")
        if i >= len(args) or args[i] != "run":
            return args, [], [f"only `uv run` is modelled, got: uv {' '.join(args)}"]
        i = take_options(
            i + 1,
            _UV_GLOBAL_FLAGS | _UV_RUN_FLAGS,
            _UV_GLOBAL_VALUED | _UV_RUN_VALUED,
            "of `uv run`",
        )
    except ValueError as exc:
        return args, [], [str(exc)]
    if i >= len(args):
        return args, [], ["`uv run` names no command"]
    return args[:i], args[i:], []


def _uv_binary() -> str | None:
    return os.environ.get("UV") or shutil.which("uv")


def _real_uv_rejects(uv_args: list[str]) -> str | None:
    uv = _uv_binary()
    if uv is None:
        return None
    argv = [_SENTINEL_RE.sub("x", a) for a in uv_args]
    proc = subprocess.run(
        [uv, *argv, "--help"], capture_output=True, text=True, check=False, timeout=60
    )
    if proc.returncode == 0:
        return None
    return f"uv rejects 'uv {' '.join(argv)}': {(proc.stderr.strip().splitlines() or ['?'])[0]}"


def _check_command(argv: list[str], placeholders: list[str]) -> list[str]:
    while argv and _ENV_ASSIGNMENT_RE.match(argv[0]):
        argv = argv[1:]
    if not argv:
        return []
    program = PurePosixPath(_SENTINEL_RE.sub("x", argv[0]))
    if program.name == CLI_NAME:
        return _parse_cli(argv[1:], placeholders)
    if program.name == "uv":
        uv_args, target, problems = _split_uv(argv[1:])
        if problems:
            return problems
        rejected = _real_uv_rejects(uv_args)
        return ([rejected] if rejected else []) + _check_command(target, placeholders)
    if program.name == "python" and len(argv) > 1 and argv[1].startswith("scripts/"):
        program = PurePosixPath(argv[1])
    if program.parts and program.parts[0] in ("scripts", ".") and "scripts" in program.parts:
        script = SKILL_ROOT.joinpath(*program.parts[program.parts.index("scripts") :])
        return [] if script.is_file() else [f"script {program} does not exist in the skill"]
    return []


def _doc_command_problems(text: str) -> list[tuple[int, str]]:
    problems: list[tuple[int, str]] = []
    for lang, line_no, logical in _shell_fences(text):
        placeholders: list[str] = []

        def sentinel(match: re.Match[str], _ph: list[str] = placeholders) -> str:
            _ph.append(match.group(1))
            return f"__PH{len(_ph) - 1}__"

        line = _PLACEHOLDER_RE.sub(sentinel, logical)
        variants, group_problems = _expand_optional_groups(line)
        found = list(group_problems)
        for variant in variants:
            for argv in _commands(variant):
                if lang not in _SHELL_FENCE_LANGS:
                    name = PurePosixPath(_SENTINEL_RE.sub("x", argv[0])).name
                    if name in (CLI_NAME, "uv"):
                        found.append(f"command in a ```{lang} fence; use ```bash")
                    continue
                found += _check_command(argv, placeholders)
        problems += [(line_no, p) for p in dict.fromkeys(found)]
    return problems


def _inline_uv_problems(text: str) -> list[tuple[int, str]]:
    problems: list[tuple[int, str]] = []
    for match in _INLINE_CODE_RE.finditer(text):
        span = match.group(1).strip()
        if span.startswith("uv ") and " run " in span:
            line_no = text.count("\n", 0, match.start()) + 1
            problems += [(line_no, p) for _, p in _doc_command_problems(f"```bash\n{span}\n```\n")]
    return problems


def test_every_fenced_shell_command_parses_with_the_real_cli_and_uv() -> None:
    errors = [
        f"{doc.relative_to(SKILL_ROOT)}:{line_no}: {problem}"
        for doc in DOCS_TO_CHECK
        for check in (_doc_command_problems, _inline_uv_problems)
        for line_no, problem in check(doc.read_text(encoding="utf-8"))
    ]
    assert errors == [], "\n".join(errors)


_BAD_DOC_COMMANDS = [
    pytest.param(
        "uv --offline --no-sync --directory .agents/skills/informatica-to-dbt run inf2dbt status",
        "--no-sync",
        id="uv-run-option-before-run",
    ),
    pytest.param(
        "inf2dbt validate --dbt-dir d --offline-stubs", "--target-dialect", id="missing-required"
    ),
    pytest.param(
        ".venv/bin/inf2dbt validate --dbt-dir d --target-dialect oracle --dbt-compile",
        "runs no dbt gate",
        id="validate-without-profile",
    ),
    pytest.param(
        "inf2dbt validate --dbt-dir d --target-dialect oracle --offline-stubs --dbt-compiles",
        "--dbt-compiles",
        id="bad-flag",
    ),
    pytest.param(
        "inf2dbt status --format <toon|yaml>", "'yaml'", id="placeholder-alternative-not-a-choice"
    ),
    pytest.param(
        "inf2dbt validate --dbt-dir d --target-dialect oracle "
        "--offline-stubs [--profiles-dir <dir>]",
        "not allowed with argument",
        id="optional-group-conflicts",
    ),
    pytest.param(
        "inf2dbt approve --proposal p --by r [--status APPROVED|MODIFIED]", "bare |", id="bare-pipe"
    ),
    pytest.param("./scripts/no_such_script.sh", "does not exist", id="missing-script"),
]


@pytest.mark.parametrize(("command", "expected"), _BAD_DOC_COMMANDS)
def test_doc_command_check_catches_wrong_commands(command: str, expected: str) -> None:
    problems = _doc_command_problems(f"```bash\n{command}\n```\n")
    assert any(expected in p for _, p in problems), problems


def test_doc_command_check_accepts_both_uv_orders_for_run_options() -> None:
    for command in (
        "uv --directory .agents/skills/informatica-to-dbt run --offline --no-sync inf2dbt status",
        "uv --offline --directory .agents/skills/informatica-to-dbt run --no-sync inf2dbt status",
    ):
        assert _doc_command_problems(f"```bash\n{command}\n```\n") == [], command


_FORBIDDEN_BRANDING_RE = re.compile(
    r"\b[a-z0-9-]+\.com\.tr\b|\b[a-z0-9-]+\.corp\.local\b",
    re.IGNORECASE,
)
_TEXT_SUFFIXES = frozenset({".py", ".sh", ".md", ".yml", ".yaml", ".example", ".txt", ".j2"})


def test_no_client_specific_branding_remains() -> None:
    roots = [
        SKILL_ROOT / "SKILL.md",
        SKILL_ROOT / "src",
        SKILL_ROOT / "scripts",
        SKILL_ROOT / "assets",
        SKILL_ROOT / "references",
        SKILL_ROOT / "evals",
    ]
    hits: list[str] = []
    for root in roots:
        if not root.exists():
            continue
        files = [root] if root.is_file() else sorted(p for p in root.rglob("*") if p.is_file())
        for path in files:
            if "__pycache__" in path.parts or path.suffix.lower() not in _TEXT_SUFFIXES:
                continue
            text = path.read_text(encoding="utf-8", errors="replace")
            for idx, line in enumerate(text.splitlines(), start=1):
                match = _FORBIDDEN_BRANDING_RE.search(line)
                if match:
                    rel = path.relative_to(SKILL_ROOT)
                    hits.append(f"{rel}:{idx}: matched '{match.group(0)}'")
    assert hits == [], "\n".join(hits)


def test_skill_md_reference_links_and_key_cli_contracts() -> None:
    skill_text = (SKILL_ROOT / "SKILL.md").read_text(encoding="utf-8")
    for ref_rel in _REF_LINK_RE.findall(skill_text):
        assert (SKILL_ROOT / ref_rel).is_file(), f"Broken link in SKILL.md: {ref_rel}"
    assert "references/reconcile-config.md" in skill_text
    assert "--include-diagnostics" in skill_text

    parser = build_parser()
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            conv = action.choices["convert"]
            for sub_act in conv._actions:
                help_text = sub_act.help or ""
                assert not _FORBIDDEN_BRANDING_RE.search(help_text), (
                    f"Client-specific string in help for {sub_act.option_strings}: {help_text}"
                )
                if "--allowed-api-hosts" in sub_act.option_strings:
                    assert "hostnames/wildcards" not in help_text.lower()
                    assert "exact" in help_text.lower()
