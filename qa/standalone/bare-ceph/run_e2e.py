#!/usr/bin/env python3
"""bare-ceph 4-Tier Opaque-Box E2E Test Runner."""

from __future__ import annotations

import argparse
import json
import py_compile
import re
import subprocess
import sys
import tempfile
import time
import traceback
from collections import Counter
from pathlib import Path
from typing import Any

SUITE_DIR = Path(__file__).resolve().parent
if str(SUITE_DIR) not in sys.path:
    sys.path.insert(0, str(SUITE_DIR))

from lib.assertions import (  # noqa: E402
    CmdResult,
    TestCase,
    assert_cmd_fails,
    assert_cmd_ok,
    assert_eq,
    assert_in,
    assert_json_has_keys,
    assert_json_lacks_keys,
    assert_not_in,
    assert_true,
    unwrap_pgmap_json,
)
from lib.cluster import TestContext  # noqa: E402
from tiers import (  # noqa: E402
    tier1_features,
    tier2_boundaries,
    tier3_combinations,
    tier4_scenarios,
)


def detect_repo_dir() -> Path:
    # qa/standalone/bare-ceph/run_e2e.py -> parents[3] is repo root
    return SUITE_DIR.parents[2]


def discover_all_tests() -> list[TestCase]:
    return (
        tier1_features.get_tests()
        + tier2_boundaries.get_tests()
        + tier3_combinations.get_tests()
        + tier4_scenarios.get_tests()
    )


def filter_tests(
    tests: list[TestCase],
    tier: str,
    regex: str | None,
) -> list[TestCase]:
    selected = tests
    if tier != "all":
        tier_num = int(tier)
        selected = [t for t in selected if t.tier == tier_num]
    if regex:
        try:
            pat = re.compile(regex)
        except re.error as exc:
            print(f"ERROR: invalid --filter regex {regex!r}: {exc}", file=sys.stderr)
            raise SystemExit(2) from exc
        selected = [t for t in selected if pat.search(t.test_id)]
    return selected


def print_test_list(tests: list[TestCase]) -> None:
    for t in tests:
        print(f"T{t.tier}  {t.area:<22}  {t.test_id:<56}  {t.description}")
    print(f"\nTotal: {len(tests)} test(s)")


def write_json_report(
    report_path: Path,
    results: list[dict[str, Any]],
    total_duration: float,
    tier: str,
    repo_dir: Path,
    build_dir: Path,
) -> None:
    passed = sum(1 for r in results if r["status"] == "PASS")
    failed = sum(1 for r in results if r["status"] == "FAIL")
    payload = {
        "tier": tier,
        "repo_dir": str(repo_dir),
        "build_dir": str(build_dir),
        "summary": {
            "total": len(results),
            "passed": passed,
            "failed": failed,
            "duration_s": round(total_duration, 3),
        },
        "results": results,
    }
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


def run_self_test(repo_dir: Path) -> int:
    """Verify runner, syntax, test discovery, filtering, fail-loudly behavior, JSON report, and assertions."""
    checks_passed = 0

    def _ok(name: str) -> None:
        nonlocal checks_passed
        checks_passed += 1
        print(f"[SELF-TEST PASS] {name}")

    # 1. Compile all .py files and check bash -n on run_e2e.sh
    py_files = sorted(SUITE_DIR.rglob("*.py"))
    assert_true(len(py_files) >= 8, f"expected >= 8 .py files, found {len(py_files)}")
    for pf in py_files:
        py_compile.compile(str(pf), doraise=True)
    sh_path = SUITE_DIR / "run_e2e.sh"
    bash_res = subprocess.run(["bash", "-n", str(sh_path)], capture_output=True, text=True)
    assert_eq(bash_res.returncode, 0, f"bash -n run_e2e.sh failed: {bash_res.stderr}")
    _ok(f"syntax check ({len(py_files)} .py files + run_e2e.sh)")

    # 2. Verify test inventory, unique IDs, and coverage thresholds per tier/area
    all_tests = discover_all_tests()
    ids = [t.test_id for t in all_tests]
    assert_eq(len(ids), len(set(ids)), "duplicate test IDs found")
    by_tier = Counter(t.tier for t in all_tests)
    assert_eq(set(by_tier.keys()), {1, 2, 3, 4}, f"expected tiers 1..4, got {set(by_tier.keys())}")
    for tier_num in (1, 2):
        areas = Counter(t.area for t in all_tests if t.tier == tier_num)
        assert_true(len(areas) == 7, f"tier {tier_num} expected 7 feature areas, got {len(areas)}")
        for area, cnt in areas.items():
            assert_true(cnt >= 5, f"tier {tier_num} area {area} has {cnt} < 5 tests")
    assert_true(by_tier[3] >= 7, f"tier 3 expected >= 7 tests, got {by_tier[3]}")
    assert_true(by_tier[4] >= 5, f"tier 4 expected >= 5 workloads, got {by_tier[4]}")
    _ok(
        f"test discovery & thresholds (T1={by_tier[1]}, T2={by_tier[2]}, "
        f"T3={by_tier[3]}, T4={by_tier[4]}, total={len(all_tests)})"
    )

    # 3. Verify --list with --tier and --filter via subprocess
    for t_arg in ("1", "2", "3", "4", "all"):
        proc = subprocess.run(
            [sys.executable, str(SUITE_DIR / "run_e2e.py"), "--tier", t_arg, "--list"],
            capture_output=True,
            text=True,
        )
        assert_eq(proc.returncode, 0, f"--tier {t_arg} --list failed: {proc.stderr}")
        expected_total = len(all_tests) if t_arg == "all" else by_tier[int(t_arg)]
        assert_in(f"Total: {expected_total} test(s)", proc.stdout, f"--tier {t_arg} count")

    proc_filt = subprocess.run(
        [sys.executable, str(SUITE_DIR / "run_e2e.py"), "--list", "--filter", "^t4_"],
        capture_output=True,
        text=True,
    )
    assert_eq(proc_filt.returncode, 0, "--filter ^t4_ --list failed")
    assert_in(f"Total: {by_tier[4]} test(s)", proc_filt.stdout, "--filter ^t4_ count")
    _ok("--list, --tier (1|2|3|4|all), and --filter regex")

    # 4. Verify invalid --tier and unknown CLI args exit with code 2
    for bad_args in (["--tier", "99"], ["--no-such-flag-xyz"], ["--filter", "[unclosed"]):
        proc_bad = subprocess.run(
            [sys.executable, str(SUITE_DIR / "run_e2e.py")] + bad_args,
            capture_output=True,
            text=True,
        )
        assert_eq(proc_bad.returncode, 2, f"expected rc=2 for {bad_args}, got {proc_bad.returncode}")
    _ok("invalid CLI arguments exit with code 2")

    # 5 & 6. Verify running binary-dependent test against empty build-dir FAILS loudly (rc=1)
    #        AND --json-report writes valid structured JSON
    with tempfile.TemporaryDirectory(prefix="bare-ceph-selftest-") as td:
        empty_build = Path(td) / "empty_build"
        empty_build.mkdir()
        report_file = Path(td) / "report.json"
        proc_fail = subprocess.run(
            [
                sys.executable,
                str(SUITE_DIR / "run_e2e.py"),
                "--tier",
                "1",
                "--filter",
                "^t1_bin_mon_osd_present$",
                "--build-dir",
                str(empty_build),
                "--repo-dir",
                str(repo_dir),
                "--json-report",
                str(report_file),
            ],
            capture_output=True,
            text=True,
        )
        assert_eq(
            proc_fail.returncode,
            1,
            f"missing binary must fail loudly with rc=1, got rc={proc_fail.returncode}\n{proc_fail.stdout}\n{proc_fail.stderr}",
        )
        assert_true(report_file.is_file(), "JSON report file must be created")
        rep = json.loads(report_file.read_text(encoding="utf-8"))
        assert_json_has_keys(rep, ["tier", "repo_dir", "build_dir", "summary", "results"], "json report")
        assert_eq(rep["summary"]["total"], 1, "json report total")
        assert_eq(rep["summary"]["failed"], 1, "json report failed")
        assert_eq(rep["summary"]["passed"], 0, "json report passed")
        assert_eq(rep["results"][0]["test_id"], "t1_bin_mon_osd_present")
        assert_eq(rep["results"][0]["status"], "FAIL")
        assert_true(bool(rep["results"][0]["error"]), "failed test must record error message")

        # Also verify absent-binary test (t1_bin_mgr_absent) fails loudly against empty build-dir
        proc_mgr_absent = subprocess.run(
            [
                sys.executable,
                str(SUITE_DIR / "run_e2e.py"),
                "--tier",
                "1",
                "--filter",
                "^t1_bin_mgr_absent$",
                "--build-dir",
                str(empty_build),
                "--repo-dir",
                str(repo_dir),
            ],
            capture_output=True,
            text=True,
        )
        assert_eq(
            proc_mgr_absent.returncode,
            1,
            f"t1_bin_mgr_absent must fail loudly with rc=1 against empty build-dir, got rc={proc_mgr_absent.returncode}\n"
            f"{proc_mgr_absent.stdout}\n{proc_mgr_absent.stderr}",
        )
    _ok("missing-binary fail-loudly (rc=1, incl. t1_bin_mgr_absent) & --json-report schema")

    # 7. Verify lib/assertions.py helpers pass on match and raise AssertionError on mismatch
    assert_eq(1, 1)
    assert_true(True)
    assert_in("a", "abc")
    assert_not_in("z", "abc")
    assert_json_has_keys({"a": 1, "b": 2}, ["a"])
    assert_json_lacks_keys({"a": 1}, ["b"])
    assert_eq(unwrap_pgmap_json({"pg_map": {"pg_stats": []}}), {"pg_stats": []})
    assert_eq(unwrap_pgmap_json({"pg_stats": []}), {"pg_stats": []})
    ok_res = CmdResult(["true"], 0, "ok", "", 0.01)
    fail_res = CmdResult(["false"], 1, "", "err", 0.01)
    assert_cmd_ok(ok_res)
    assert_cmd_fails(fail_res, expected_rc=1)

    for bad_fn in (
        lambda: assert_eq(1, 2),
        lambda: assert_true(False),
        lambda: assert_in("z", "abc"),
        lambda: assert_not_in("a", "abc"),
        lambda: assert_json_has_keys({"a": 1}, ["missing"]),
        lambda: assert_json_lacks_keys({"a": 1}, ["a"]),
        lambda: assert_cmd_ok(fail_res),
        lambda: assert_cmd_fails(ok_res),
    ):
        raised = False
        try:
            bad_fn()
        except AssertionError:
            raised = True
        assert_true(raised, "assertion helper failed to raise AssertionError on mismatch")
    _ok("lib/assertions.py positive & negative behavior")

    print(f"\nSELF-TEST PASSED ({checks_passed}/{checks_passed} checks)")
    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run_e2e.py",
        description="bare-ceph 4-Tier Opaque-Box E2E Test Suite Runner",
    )
    parser.add_argument(
        "--tier",
        choices=["1", "2", "3", "4", "all"],
        default="all",
        help="Run a specific tier (1|2|3|4) or all tiers sequentially (default: all).",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List all matching tests without executing them.",
    )
    parser.add_argument(
        "--build-dir",
        type=Path,
        default=None,
        help="Path to CMake build directory containing bin/ and lib/ (default: <repo>/build).",
    )
    parser.add_argument(
        "--repo-dir",
        type=Path,
        default=None,
        help="Path to bare-ceph repository root (default: auto-detected).",
    )
    parser.add_argument(
        "--filter",
        type=str,
        default=None,
        help="Regex filter matched against test IDs.",
    )
    parser.add_argument(
        "--keep-tmp",
        action="store_true",
        help="Preserve temporary cluster directories on test failure.",
    )
    parser.add_argument(
        "--json-report",
        type=Path,
        default=None,
        help="Write structured per-test pass/fail/duration JSON report to path.",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run runner & harness self-tests (no compiled Ceph binaries required).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    repo_dir = (args.repo_dir or detect_repo_dir()).resolve()
    build_dir = (args.build_dir or (repo_dir / "build")).resolve()

    if args.self_test:
        return run_self_test(repo_dir)

    all_tests = discover_all_tests()
    selected = filter_tests(all_tests, args.tier, args.filter)

    if args.list:
        print_test_list(selected)
        return 0

    if not selected:
        print("ERROR: no tests matched selection.", file=sys.stderr)
        return 1

    ctx = TestContext(repo_dir=repo_dir, build_dir=build_dir, keep_tmp=args.keep_tmp)
    results: list[dict[str, Any]] = []
    t_suite_start = time.monotonic()
    last_tier: int | None = None
    tier_failed = False

    try:
        for idx, tc in enumerate(selected, start=1):
            # Clean up shared clusters when crossing tier boundaries to guarantee isolation.
            if last_tier is not None and tc.tier != last_tier:
                ctx.cleanup_shared_clusters(failed=tier_failed)
                tier_failed = False
            last_tier = tc.tier

            t0 = time.monotonic()
            print(f"[{idx}/{len(selected)}] RUN  T{tc.tier} {tc.test_id} ...", flush=True)
            status = "PASS"
            err_msg = ""
            try:
                tc.fn(ctx)
            except Exception as exc:  # noqa: BLE001
                status = "FAIL"
                tier_failed = True
                err_msg = f"{type(exc).__name__}: {exc}"
                tb = traceback.format_exc()
                print(f"[{idx}/{len(selected)}] FAIL T{tc.tier} {tc.test_id}: {err_msg}", flush=True)
                print(tb, flush=True)
            else:
                dur = time.monotonic() - t0
                print(f"[{idx}/{len(selected)}] PASS T{tc.tier} {tc.test_id} ({dur:.2f}s)", flush=True)
            dur = time.monotonic() - t0
            results.append(
                {
                    "test_id": tc.test_id,
                    "tier": tc.tier,
                    "area": tc.area,
                    "description": tc.description,
                    "status": status,
                    "duration_s": round(dur, 3),
                    "error": err_msg,
                }
            )
    finally:
        ctx.cleanup_shared_clusters(failed=tier_failed)

    total_dur = time.monotonic() - t_suite_start
    passed = sum(1 for r in results if r["status"] == "PASS")
    failed = sum(1 for r in results if r["status"] == "FAIL")

    if args.json_report is not None:
        write_json_report(args.json_report, results, total_dur, args.tier, repo_dir, build_dir)

    print(
        f"\n=== E2E SUMMARY (tier={args.tier}): "
        f"{passed} passed, {failed} failed, {len(results)} total in {total_dur:.2f}s ==="
    )
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
