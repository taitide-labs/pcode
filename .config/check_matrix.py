#!/usr/bin/env python3
"""Verify every case ID in **/spec.matrix.yaml is bound inside an actual test body via bind_matrix_case(s)."""

from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

TEST_ATTR_RE = re.compile(r"^\s*#\[(?:tokio::)?test(?:\s*\([^)]*\))?\]")
PROPTEST_MACRO_RE = re.compile(r"^\s*proptest!\s*\{")
BIND_SINGLE_RE = re.compile(r'\bbind_matrix_case\s*\(\s*"([A-Za-z0-9_.:-]+)"\s*\)')
BIND_MULTI_RE = re.compile(r"\bbind_matrix_cases\s*\(\s*&\[(.*?)\]\s*\)", re.DOTALL)
STR_RE = re.compile(r'"([A-Za-z0-9_.:-]+)"')


def extract_matrix_ids(matrix_file: pathlib.Path) -> list[str]:
    ids: list[str] = []
    in_cases = False
    for raw_line in matrix_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line == "cases:":
            in_cases = True
            continue
        if in_cases and not raw_line.startswith((" ", "\t", "-")):
            in_cases = False
        if in_cases:
            m = re.match(r"^-?\s*id:\s*([A-Za-z0-9_.:-]+)\s*$", line)
            if m:
                ids.append(m.group(1))
    return ids


def extract_test_blocks(source: str) -> list[str]:
    lines = source.splitlines()
    blocks: list[str] = []
    i = 0
    n = len(lines)
    while i < n:
        line = lines[i]
        is_test = bool(TEST_ATTR_RE.match(line))
        is_prop = bool(PROPTEST_MACRO_RE.match(line))
        if not is_test and not is_prop:
            i += 1
            continue
        start = i
        brace_depth = 0
        opened = False
        while i < n:
            cur = lines[i]
            for ch in cur:
                if ch == "{":
                    brace_depth += 1
                    opened = True
                elif ch == "}":
                    brace_depth -= 1
            i += 1
            if opened and brace_depth <= 0:
                break
        blocks.append("\n".join(lines[start:i]))
    return blocks


def collect_bound_ids(search_root: pathlib.Path) -> tuple[set[str], list[tuple[pathlib.Path, str]]]:
    bound: set[str] = set()
    outside: list[tuple[pathlib.Path, str]] = []
    for rs_file in sorted(search_root.rglob("*.rs")):
        if "tests" not in rs_file.parts:
            continue
        content = rs_file.read_text(encoding="utf-8")
        if "bind_matrix_case" not in content:
            continue

        file_all_ids: set[str] = set()
        file_all_ids.update(BIND_SINGLE_RE.findall(content))
        for block in BIND_MULTI_RE.findall(content):
            file_all_ids.update(STR_RE.findall(block))

        in_test_ids: set[str] = set()
        for test_block in extract_test_blocks(content):
            in_test_ids.update(BIND_SINGLE_RE.findall(test_block))
            for block in BIND_MULTI_RE.findall(test_block):
                in_test_ids.update(STR_RE.findall(block))

        for cid in sorted(file_all_ids - in_test_ids):
            outside.append((rs_file, cid))
        bound.update(in_test_ids)
    return bound, outside


def main() -> int:
    matrix_files = sorted(ROOT.rglob("spec.matrix.yaml"))
    if not matrix_files:
        return 0

    all_bound, outside_calls = collect_bound_ids(ROOT)
    if outside_calls:
        for path, cid in outside_calls:
            print(
                f"error: matrix binding `{cid}` in {path.relative_to(ROOT)} must be called inside a #[test]/#[tokio::test]/proptest! body",
                file=sys.stderr,
            )
        return 1

    missing: list[tuple[pathlib.Path, str]] = []
    seen_global: set[str] = set()
    duplicates: list[tuple[pathlib.Path, str]] = []

    for mf in matrix_files:
        ids = extract_matrix_ids(mf)
        if not ids:
            print(f"error: {mf.relative_to(ROOT)} declares no case IDs under `cases:`", file=sys.stderr)
            return 1
        for cid in ids:
            if cid in seen_global:
                duplicates.append((mf, cid))
            seen_global.add(cid)
            if cid not in all_bound:
                missing.append((mf, cid))

    if duplicates:
        for mf, cid in duplicates:
            print(f"error: duplicate matrix case id `{cid}` in {mf.relative_to(ROOT)}", file=sys.stderr)
        return 1

    unknown = sorted(all_bound - seen_global)
    if unknown:
        for cid in unknown:
            print(
                f"error: test binds unknown matrix case id `{cid}` not declared in any spec.matrix.yaml",
                file=sys.stderr,
            )
        return 1

    if missing:
        for mf, cid in missing:
            print(
                f"error: unbound matrix case `{cid}` declared in {mf.relative_to(ROOT)} "
                "(call `bind_matrix_case(\"ID\")` inside a test function under `tests/`)",
                file=sys.stderr,
            )
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
