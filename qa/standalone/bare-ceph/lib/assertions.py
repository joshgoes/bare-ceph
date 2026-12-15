"""Diagnostic assertion helpers and test metadata structures for bare-ceph E2E tests."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Optional


@dataclass
class CmdResult:
    """Result of executing an external command."""

    cmd: list[str]
    rc: int
    stdout: str
    stderr: str
    duration: float

    @property
    def combined(self) -> str:
        return f"{self.stdout}\n{self.stderr}".strip()


@dataclass(frozen=True)
class TestCase:
    """Metadata and callable for a single E2E test case."""

    test_id: str
    tier: int
    area: str
    description: str
    fn: Callable[[Any], None]
    requires_build: bool = True


def _fmt(msg: str, detail: str) -> str:
    return f"{msg}: {detail}" if msg else detail


def assert_true(cond: Any, msg: str = "") -> None:
    if not cond:
        raise AssertionError(_fmt(msg, f"expected truthy value, got {cond!r}"))


def assert_false(cond: Any, msg: str = "") -> None:
    if cond:
        raise AssertionError(_fmt(msg, f"expected falsy value, got {cond!r}"))


def assert_eq(actual: Any, expected: Any, msg: str = "") -> None:
    if actual != expected:
        raise AssertionError(_fmt(msg, f"expected {expected!r}, got {actual!r}"))


def assert_ne(actual: Any, unexpected: Any, msg: str = "") -> None:
    if actual == unexpected:
        raise AssertionError(_fmt(msg, f"expected value != {unexpected!r}"))


def assert_in(needle: Any, haystack: Any, msg: str = "") -> None:
    if needle not in haystack:
        preview = repr(haystack)
        if len(preview) > 600:
            preview = preview[:600] + "...(truncated)"
        raise AssertionError(_fmt(msg, f"expected {needle!r} in {preview}"))


def assert_not_in(needle: Any, haystack: Any, msg: str = "") -> None:
    if needle in haystack:
        preview = repr(haystack)
        if len(preview) > 600:
            preview = preview[:600] + "...(truncated)"
        raise AssertionError(_fmt(msg, f"did not expect {needle!r} in {preview}"))


def assert_gt(a: Any, b: Any, msg: str = "") -> None:
    if not (a > b):
        raise AssertionError(_fmt(msg, f"expected {a!r} > {b!r}"))


def assert_ge(a: Any, b: Any, msg: str = "") -> None:
    if not (a >= b):
        raise AssertionError(_fmt(msg, f"expected {a!r} >= {b!r}"))


def assert_cmd_ok(res: CmdResult, msg: str = "") -> CmdResult:
    if res.rc != 0:
        raise AssertionError(
            _fmt(
                msg,
                f"command failed (rc={res.rc}): {' '.join(res.cmd)}\n"
                f"--- stdout ---\n{res.stdout}\n"
                f"--- stderr ---\n{res.stderr}",
            )
        )
    return res


def assert_cmd_fails(
    res: CmdResult,
    msg: str = "",
    expected_rc: Optional[int] = None,
) -> CmdResult:
    if res.rc == 0:
        raise AssertionError(
            _fmt(
                msg,
                f"expected command to fail, but rc=0: {' '.join(res.cmd)}\n"
                f"--- stdout ---\n{res.stdout}\n"
                f"--- stderr ---\n{res.stderr}",
            )
        )
    if expected_rc is not None and res.rc != expected_rc:
        raise AssertionError(
            _fmt(
                msg,
                f"expected rc={expected_rc}, got rc={res.rc}: {' '.join(res.cmd)}\n"
                f"--- stdout ---\n{res.stdout}\n"
                f"--- stderr ---\n{res.stderr}",
            )
        )
    return res


def parse_json(text: str, context: str = "") -> Any:
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        preview = text[:800] + ("...(truncated)" if len(text) > 800 else "")
        raise AssertionError(
            _fmt(context, f"invalid JSON ({exc}): {preview!r}")
        ) from exc


def assert_json_has_keys(
    obj: dict[str, Any], keys: Iterable[str], context: str = ""
) -> None:
    if not isinstance(obj, dict):
        raise AssertionError(
            _fmt(context, f"expected JSON object/dict, got {type(obj).__name__}")
        )
    missing = [k for k in keys if k not in obj]
    if missing:
        raise AssertionError(
            _fmt(
                context,
                f"missing required JSON keys {missing}; present keys={sorted(obj.keys())}",
            )
        )


def assert_json_lacks_keys(
    obj: dict[str, Any], keys: Iterable[str], context: str = ""
) -> None:
    if not isinstance(obj, dict):
        raise AssertionError(
            _fmt(context, f"expected JSON object/dict, got {type(obj).__name__}")
        )
    present = [k for k in keys if k in obj]
    if present:
        raise AssertionError(
            _fmt(context, f"forbidden JSON keys present: {present}")
        )


def unwrap_pgmap_json(data: Any) -> dict[str, Any]:
    """Unwrap `ceph pg dump --format json` which may wrap fields under `pg_map`."""
    if not isinstance(data, dict):
        raise AssertionError(f"expected dict for pg dump JSON, got {type(data).__name__}")
    if "pg_map" in data and isinstance(data["pg_map"], dict):
        return data["pg_map"]
    return data


class FatalWaitError(AssertionError):
    """Unrecoverable error raised inside wait_until() to fail fast without retrying."""


def wait_until(
    predicate: Callable[[], Any],
    timeout: float = 60.0,
    interval: float = 0.5,
    desc: str = "condition",
) -> Any:
    """Poll `predicate()` until it returns a truthy value or timeout expires."""
    deadline = time.monotonic() + timeout
    last_exc: Optional[Exception] = None
    while time.monotonic() < deadline:
        try:
            val = predicate()
            if val:
                return val
            last_exc = None
        except FatalWaitError:
            raise
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
        time.sleep(interval)
    detail = f"timed out after {timeout:.1f}s waiting for {desc}"
    if last_exc is not None:
        detail += f" (last error: {last_exc})"
    raise AssertionError(detail)
