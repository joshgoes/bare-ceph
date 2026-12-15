#!/usr/bin/env python3
"""Static invariant guard for bare-ceph.

Reads .bare-ceph/purge-manifest.yml and verifies that:
  1. No tracked file matches any permanently purged path pattern.
  2. No tracked kept code/build file (outside static_guard_allowlist)
     reintroduces forbidden mgr/cephadm headers, CMake flags, or symbols.

Exits 0 on clean pass, 1 on any violation.
"""

from __future__ import annotations

import argparse
import fnmatch
import pathlib
import re
import subprocess
import sys
from typing import Iterable

import yaml


TEXT_SUFFIXES = {
    ".c", ".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp", ".hxx",
    ".py", ".pyx", ".pxd", ".sh", ".in", ".cmake", ".txt", ".yml", ".yaml",
    ".spec", ".service", ".target", ".fc", ".te", ".if",
}
TEXT_BASENAMES = {
    "CMakeLists.txt", "Makefile", "control", "rules",
}


def git_tracked_files(repo_root: pathlib.Path, paths: list[str] | None = None) -> list[str]:
    cmd = ["git", "-C", str(repo_root), "ls-files", "-z"]
    if paths:
        cmd.append("--")
        cmd.extend(paths)
    out = subprocess.check_output(cmd)
    return [p for p in out.decode("utf-8", errors="surrogateescape").split("\0") if p]


def match_glob(path: str, pattern: str) -> bool:
    """Match a git-relative path against a manifest glob pattern (supports /**)."""
    if pattern.endswith("/**"):
        prefix = pattern[:-3]
        return path == prefix or path.startswith(prefix + "/")
    return fnmatch.fnmatchcase(path, pattern)


def matches_any(path: str, patterns: Iterable[str]) -> str | None:
    for pat in patterns:
        if match_glob(path, pat):
            return pat
    return None


def is_scannable_code_file(path: str) -> bool:
    # Only scan code, build, packaging, systemd, and SELinux files for symbol/header leaks
    if path.startswith(("doc/", "qa/")):
        return False
    p = pathlib.PurePosixPath(path)
    return p.name in TEXT_BASENAMES or p.suffix in TEXT_SUFFIXES


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify bare-ceph purge invariants")
    parser.add_argument(
        "--repo",
        default=".",
        help="Path to git repository root (default: .)",
    )
    parser.add_argument(
        "--manifest",
        default=".bare-ceph/purge-manifest.yml",
        help="Path to purge-manifest.yml relative to repo root",
    )
    parser.add_argument(
        "paths",
        nargs="*",
        help="Optional subset of repo-relative paths to check (defaults to all tracked files)",
    )
    args = parser.parse_args()

    repo_root = pathlib.Path(args.repo).resolve()
    manifest_path = repo_root / args.manifest
    with manifest_path.open("r", encoding="utf-8") as fh:
        manifest = yaml.safe_load(fh)

    purged_paths: list[str] = manifest.get("purged_paths", [])
    allowlist: list[str] = manifest.get("static_guard_allowlist", [])
    forbidden_groups: dict[str, list[str]] = manifest.get("forbidden_patterns", {})
    compiled: list[tuple[str, str, re.Pattern[str]]] = [
        (group, raw, re.compile(raw))
        for group, pats in forbidden_groups.items()
        for raw in pats
    ]
    combined = (
        re.compile("|".join(f"(?:{raw})" for _, raw, _ in compiled))
        if compiled
        else None
    )

    tracked = git_tracked_files(repo_root, args.paths or None)
    path_violations: list[str] = []
    pattern_violations: list[str] = []

    for rel in tracked:
        hit = matches_any(rel, purged_paths)
        if hit:
            path_violations.append(f"PURGED PATH PRESENT: {rel} (matched {hit})")
            continue

        if not combined or not is_scannable_code_file(rel):
            continue
        if matches_any(rel, allowlist):
            continue

        abs_path = repo_root / rel
        if not abs_path.is_file():
            continue
        try:
            content = abs_path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue

        if not combined.search(content):
            continue

        for lineno, line in enumerate(content.splitlines(), start=1):
            for group, raw, regex in compiled:
                if regex.search(line):
                    pattern_violations.append(
                        f"FORBIDDEN {group.upper()}: {rel}:{lineno}: matched /{raw}/ -> {line.strip()[:120]}"
                    )

    if path_violations or pattern_violations:
        print(
            f"bare-ceph static guard FAILED: "
            f"{len(path_violations)} purged path(s), {len(pattern_violations)} forbidden pattern(s).",
            file=sys.stderr,
        )
        for v in path_violations[:100]:
            print(f"  {v}", file=sys.stderr)
        for v in pattern_violations[:100]:
            print(f"  {v}", file=sys.stderr)
        if len(path_violations) + len(pattern_violations) > 200:
            print("  ... (output truncated)", file=sys.stderr)
        return 1

    print(f"bare-ceph static guard PASSED ({len(tracked)} tracked files checked).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
