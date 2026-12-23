#!/usr/bin/env python3
"""Verify every case ID declared in **/spec.matrix.yaml is bound in const MATRIX_CASES in tests."""

from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent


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


def collect_bound_ids(search_root: pathlib.Path) -> set[str]:
    bound: set[str] = set()
    const_pattern = re.compile(
        r"const\s+MATRIX_CASES\s*:\s*&\[&str\]\s*=\s*&\[(.*?)\];",
        re.DOTALL,
    )
    str_pattern = re.compile(r'"([A-Za-z0-9_.:-]+)"')
    for rs_file in search_root.rglob("*.rs"):
        if "tests" not in rs_file.parts:
            continue
        content = rs_file.read_text(encoding="utf-8")
        for block in const_pattern.findall(content):
            bound.update(str_pattern.findall(block))
    return bound


def main() -> int:
    matrix_files = sorted(ROOT.rglob("spec.matrix.yaml"))
    if not matrix_files:
        return 0

    all_bound = collect_bound_ids(ROOT)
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

    if missing:
        for mf, cid in missing:
            print(
                f"error: unbound matrix case `{cid}` declared in {mf.relative_to(ROOT)} "
                "(bind in `const MATRIX_CASES: &[&str]` under crate `tests/`)",
                file=sys.stderr,
            )
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
