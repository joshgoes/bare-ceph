"""Ephemeral rootless bare-ceph cluster & tool environment manager."""

from __future__ import annotations

import atexit
import glob
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Optional

from lib.assertions import (
    CmdResult,
    FatalWaitError,
    assert_cmd_ok,
    assert_true,
    parse_json,
    wait_until,
)

# Registry of live clusters for fail-safe cleanup on exit/signal.
_ACTIVE_CLUSTERS: list["BareCephCluster"] = []
# Process-wide reserved loopback ports to avoid collisions across concurrent clusters.
_RESERVED_PORTS: set[int] = set()


def _cleanup_all_clusters() -> None:
    for cluster in list(_ACTIVE_CLUSTERS):
        try:
            cluster.cleanup()
        except Exception:  # noqa: BLE001
            pass


def _signal_handler(signum: int, _frame: Any) -> None:
    _cleanup_all_clusters()
    raise SystemExit(128 + signum)


atexit.register(_cleanup_all_clusters)
if hasattr(signal, "SIGTERM"):
    signal.signal(signal.SIGTERM, _signal_handler)


def alloc_port(exclude: Optional[set[int]] = None) -> int:
    """Allocate an available ephemeral TCP port on 127.0.0.1."""
    excluded = (exclude or set()) | _RESERVED_PORTS
    for _ in range(64):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
            if port not in excluded:
                _RESERVED_PORTS.add(port)
                return port
    raise RuntimeError("failed to allocate free loopback TCP port")


def assert_no_ceph_mgr_running() -> None:
    """Assert that zero `ceph-mgr` daemon processes are running on the host."""
    found: list[str] = []
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            comm = (entry / "comm").read_text(encoding="utf-8", errors="ignore").strip()
            cmdline_raw = (entry / "cmdline").read_bytes()
            argv0 = cmdline_raw.split(b"\x00", 1)[0].decode("utf-8", errors="ignore")
            base_argv0 = os.path.basename(argv0)
            if comm == "ceph-mgr" or base_argv0 == "ceph-mgr":
                found.append(f"pid={entry.name} comm={comm!r} argv0={argv0!r}")
        except OSError:
            continue
    if found:
        raise AssertionError(
            f"bare-ceph invariant violated: found running ceph-mgr process(es): {found}"
        )


class ToolEnv:
    """Environment wrapper for running compiled bare-ceph binaries and Python bindings."""

    def __init__(self, repo_dir: Path, build_dir: Path) -> None:
        self.repo_dir = repo_dir.resolve()
        self.build_dir = build_dir.resolve()
        self.bin_dir = self.build_dir / "bin"
        self.lib_dir = self.build_dir / "lib"

    def make_env(self, extra: Optional[dict[str, str]] = None) -> dict[str, str]:
        env = os.environ.copy()
        path_parts = [str(self.bin_dir)]
        if env.get("PATH"):
            path_parts.append(env["PATH"])
        env["PATH"] = ":".join(path_parts)

        ld_parts = [
            str(self.lib_dir),
            str(self.build_dir / "external" / "lib"),
        ]
        if env.get("LD_LIBRARY_PATH"):
            ld_parts.append(env["LD_LIBRARY_PATH"])
        env["LD_LIBRARY_PATH"] = ":".join(ld_parts)

        py_parts = [str(self.repo_dir / "src" / "pybind")]
        cython_root = self.lib_dir / "cython_modules"
        if cython_root.is_dir():
            for match in sorted(glob.glob(str(cython_root / "lib.*"))):
                py_parts.append(match)
        py_parts.append(str(cython_root / "lib.3"))
        if env.get("PYTHONPATH"):
            py_parts.append(env["PYTHONPATH"])
        env["PYTHONPATH"] = ":".join(py_parts)

        env["CEPH_DEV"] = "1"
        env["LC_ALL"] = "C"
        if extra:
            env.update(extra)
        return env

    def bin_path(self, name: str) -> Path:
        return self.bin_dir / name

    def require_bin(self, name: str) -> Path:
        p = self.bin_path(name)
        if not p.is_file() or not os.access(p, os.X_OK):
            raise AssertionError(
                f"required bare-ceph binary missing or not executable: {p}"
            )
        return p

    def require_lib(self, name: str) -> Path:
        p = self.lib_dir / name
        if p.exists():
            return p
        matches = sorted(self.lib_dir.glob(f"{name}*"))
        if matches:
            return matches[0]
        raise AssertionError(f"required shared library missing: {p}")

    def run(
        self,
        cmd: list[str],
        env_extra: Optional[dict[str, str]] = None,
        timeout: float = 60.0,
        cwd: Optional[Path] = None,
        stdin_data: Optional[str] = None,
    ) -> CmdResult:
        env = self.make_env(env_extra)
        t0 = time.monotonic()
        try:
            proc = subprocess.run(
                cmd,
                env=env,
                cwd=str(cwd) if cwd else None,
                input=stdin_data,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=timeout,
            )
            return CmdResult(
                cmd=list(cmd),
                rc=proc.returncode,
                stdout=proc.stdout,
                stderr=proc.stderr,
                duration=time.monotonic() - t0,
            )
        except FileNotFoundError as exc:
            raise AssertionError(f"executable not found for command {cmd!r}: {exc}") from exc
        except subprocess.TimeoutExpired as exc:
            out = exc.stdout.decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
            err = exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
            raise AssertionError(
                f"command timed out after {timeout}s: {' '.join(cmd)}\n"
                f"--- stdout ---\n{out}\n--- stderr ---\n{err}"
            ) from exc

    @staticmethod
    def python_executable() -> str:
        sys_py = Path("/usr/bin/python3")
        if sys_py.is_file() and os.access(sys_py, os.X_OK):
            return str(sys_py)
        return sys.executable

    def run_python_rados(
        self,
        code: str,
        conf_path: Optional[Path] = None,
        keyring_path: Optional[Path] = None,
        timeout: float = 30.0,
    ) -> CmdResult:
        self.require_lib("librados.so")
        extra: dict[str, str] = {}
        if conf_path is not None:
            extra["CEPH_CONF"] = str(conf_path)
        if keyring_path is not None:
            extra["CEPH_KEYRING"] = str(keyring_path)
        return self.run([self.python_executable(), "-c", code], env_extra=extra, timeout=timeout)

    def run_ceph_volume(
        self,
        args: list[str],
        log_dir: Path,
        timeout: float = 30.0,
    ) -> CmdResult:
        cv_root = self.repo_dir / "src" / "ceph-volume"
        assert_true(cv_root.is_dir(), f"ceph-volume source dir missing: {cv_root}")
        env = self.make_env()
        extra_py = f"{cv_root}:{env.get('PYTHONPATH', '')}"
        snippet = (
            "import sys; "
            "from ceph_volume.main import Volume; "
            "Volume(sys.argv)"
        )
        cmd = [self.python_executable(), "-c", snippet, "--log-path", str(log_dir)] + list(args)
        return self.run(cmd, env_extra={"PYTHONPATH": extra_py}, timeout=timeout)


class BareCephCluster:
    """Ephemeral rootless bare-ceph cluster (mons + memstore OSDs + optional exporter)."""

    def __init__(
        self,
        tool_env: ToolEnv,
        name: str = "cluster",
        num_mons: int = 1,
        num_osds: int = 3,
        keep_tmp: bool = False,
    ) -> None:
        self.tool_env = tool_env
        self.name = name
        self.num_mons = num_mons
        self.num_osds = num_osds
        self.keep_tmp = keep_tmp
        self.fsid = str(uuid.uuid4())
        self.tmp_dir = Path(tempfile.mkdtemp(prefix=f"bare-ceph-{name}-"))
        self.conf_path = self.tmp_dir / "ceph.conf"
        self.keyring_path = self.tmp_dir / "keyring"
        self.mon_keyring_path = self.tmp_dir / "mon.keyring"
        self.monmap_path = self.tmp_dir / "monmap"
        self.asok_dir = self.tmp_dir / "asok"
        self.logs_dir = self.tmp_dir / "logs"
        self.run_dir = self.tmp_dir / "run"

        self.mon_ids = [chr(ord("a") + i) for i in range(num_mons)]
        self.osd_ids = list(range(num_osds))
        self.mon_ports: dict[str, tuple[int, int]] = {}
        self._allocated_ports: set[int] = set()
        for mid in self.mon_ids:
            v2 = alloc_port(self._allocated_ports)
            self._allocated_ports.add(v2)
            v1 = alloc_port(self._allocated_ports)
            self._allocated_ports.add(v1)
            self.mon_ports[mid] = (v2, v1)

        self.mon_procs: dict[str, subprocess.Popen[Any]] = {}
        self.osd_procs: dict[int, subprocess.Popen[Any]] = {}
        self.exporter_proc: Optional[subprocess.Popen[Any]] = None
        self.exporter_port: Optional[int] = None
        self._cleaned_up = False
        _ACTIVE_CLUSTERS.append(self)

    def __enter__(self) -> "BareCephCluster":
        try:
            self.bootstrap()
            return self
        except Exception:
            self.cleanup(failed=True)
            raise

    def __exit__(self, exc_type: Any, _exc: Any, _tb: Any) -> None:
        self.cleanup(failed=(exc_type is not None))

    def mon_data_dir(self, mon_id: str = "a") -> Path:
        return self.tmp_dir / f"mon.{mon_id}"

    def osd_data_dir(self, osd_id: int) -> Path:
        return self.tmp_dir / f"osd.{osd_id}"

    def get_mon_log(self, mon_id: str = "a") -> str:
        log_file = self.logs_dir / f"mon.{mon_id}.log"
        if not log_file.is_file():
            return ""
        return log_file.read_text(encoding="utf-8", errors="replace")

    def _write_conf(self) -> None:
        mon_host_entries = [
            f"[v2:127.0.0.1:{v2}/0,v1:127.0.0.1:{v1}/0]"
            for _mid, (v2, v1) in self.mon_ports.items()
        ]
        default_size = min(self.num_osds, 2) if self.num_osds >= 2 else 1
        lines = [
            "[global]",
            f"fsid = {self.fsid}",
            f"mon_initial_members = {','.join(self.mon_ids)}",
            f"mon_host = {','.join(mon_host_entries)}",
            "auth_cluster_required = cephx",
            "auth_service_required = cephx",
            "auth_client_required = cephx",
            f"keyring = {self.keyring_path}",
            f"admin_socket = {self.asok_dir}/$cluster-$name.asok",
            f"log_file = {self.logs_dir}/$name.log",
            f"pid_file = {self.run_dir}/$name.pid",
            f"run_dir = {self.run_dir}",
            f"erasure_code_dir = {self.tool_env.lib_dir}",
            f"plugin_dir = {self.tool_env.lib_dir}",
            f"osd_class_dir = {self.tool_env.lib_dir}",
            "mon_allow_pool_delete = true",
            "mon_allow_pool_size_one = true",
            "osd_crush_chooseleaf_type = 0",
            f"osd_pool_default_size = {default_size}",
            "osd_pool_default_min_size = 1",
            "osd_pool_default_pg_num = 8",
            "osd_pool_default_pgp_num = 8",
            "paxos_propose_interval = 0.1",
            "osd_mon_report_interval = 1",
            "mon_osd_full_ratio = 0.99",
            "osd_failsafe_full_ratio = 0.99",
            "mon_osd_backfillfull_ratio = 0.99",
            "mon_data_avail_crit = 1",
            "mon_data_avail_warn = 5",
            "mon_warn_on_insecure_global_id_reclaim_allowed = false",
            "mon_warn_on_pool_no_redundancy = false",
            "osd_objectstore = memstore",
            "memstore_device_bytes = 268435456",
            "osd_memory_target = 268435456",
            "ms_bind_ipv6 = false",
            "public_addr = 127.0.0.1",
            "cluster_addr = 127.0.0.1",
            "",
        ]
        for mid, (v2, v1) in self.mon_ports.items():
            lines.extend(
                [
                    f"[mon.{mid}]",
                    f"mon_data = {self.mon_data_dir(mid)}",
                    f"public_addrs = [v2:127.0.0.1:{v2}/0,v1:127.0.0.1:{v1}/0]",
                    "",
                ]
            )
        for oid in self.osd_ids:
            lines.extend(
                [
                    f"[osd.{oid}]",
                    f"osd_data = {self.osd_data_dir(oid)}",
                    f"keyring = {self.osd_data_dir(oid)}/keyring",
                    "",
                ]
            )
        self.conf_path.write_text("\n".join(lines), encoding="utf-8")

    def bootstrap(self) -> None:
        """Bootstrap mons and OSDs from scratch with zero ceph-mgr daemons."""
        for req in ("ceph-authtool", "monmaptool", "ceph-mon", "ceph"):
            self.tool_env.require_bin(req)
        if self.num_osds > 0:
            self.tool_env.require_bin("ceph-osd")

        self.asok_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self._write_conf()

        # 1. Create admin + mon keyrings
        assert_cmd_ok(
            self.tool_env.run(
                [
                    str(self.tool_env.bin_path("ceph-authtool")),
                    "--create-keyring",
                    str(self.mon_keyring_path),
                    "--gen-key",
                    "-n",
                    "mon.",
                    "--cap",
                    "mon",
                    "allow *",
                ]
            ),
            "create mon keyring",
        )
        assert_cmd_ok(
            self.tool_env.run(
                [
                    str(self.tool_env.bin_path("ceph-authtool")),
                    "--create-keyring",
                    str(self.keyring_path),
                    "--gen-key",
                    "-n",
                    "client.admin",
                    "--cap",
                    "mon",
                    "allow *",
                    "--cap",
                    "osd",
                    "allow *",
                    "--cap",
                    "mds",
                    "allow *",
                ]
            ),
            "create client.admin keyring",
        )
        assert_cmd_ok(
            self.tool_env.run(
                [
                    str(self.tool_env.bin_path("ceph-authtool")),
                    str(self.mon_keyring_path),
                    "--import-keyring",
                    str(self.keyring_path),
                ]
            ),
            "import admin key into mon keyring",
        )

        # 2. Build monmap
        monmap_cmd = [
            str(self.tool_env.bin_path("monmaptool")),
            "--create",
            "--clobber",
            "--fsid",
            self.fsid,
        ]
        for mid, (v2, v1) in self.mon_ports.items():
            monmap_cmd.extend(["--addv", mid, f"[v2:127.0.0.1:{v2},v1:127.0.0.1:{v1}]"])
        monmap_cmd.append(str(self.monmap_path))
        assert_cmd_ok(self.tool_env.run(monmap_cmd), "create monmap")

        # 3. mkfs & start mons
        for mid in self.mon_ids:
            mdir = self.mon_data_dir(mid)
            mdir.mkdir(parents=True, exist_ok=True)
            assert_cmd_ok(
                self.tool_env.run(
                    [
                        str(self.tool_env.bin_path("ceph-mon")),
                        "-c",
                        str(self.conf_path),
                        "--mkfs",
                        "-i",
                        mid,
                        "--monmap",
                        str(self.monmap_path),
                        "--keyring",
                        str(self.mon_keyring_path),
                    ]
                ),
                f"mkfs mon.{mid}",
            )
            self.start_mon(mid)

        self.wait_quorum(expected_count=self.num_mons)

        # 4. Create & start OSDs
        for oid in self.osd_ids:
            odir = self.osd_data_dir(oid)
            odir.mkdir(parents=True, exist_ok=True)
            osd_uuid = str(uuid.uuid4())
            osd_key = odir / "keyring"
            assert_cmd_ok(
                self.tool_env.run(
                    [
                        str(self.tool_env.bin_path("ceph-authtool")),
                        "--create-keyring",
                        str(osd_key),
                        "--gen-key",
                        "-n",
                        f"osd.{oid}",
                        "--cap",
                        "mon",
                        "allow profile osd",
                        "--cap",
                        "osd",
                        "allow *",
                    ]
                ),
                f"create osd.{oid} keyring",
            )
            secret_res = assert_cmd_ok(
                self.tool_env.run(
                    [
                        str(self.tool_env.bin_path("ceph-authtool")),
                        "-p",
                        "-n",
                        f"osd.{oid}",
                        str(osd_key),
                    ]
                ),
                f"print osd.{oid} secret",
            )
            osd_secret = secret_res.stdout.strip()
            secrets_json = json.dumps({"cephx_secret": osd_secret})
            assert_cmd_ok(
                self.ceph(["osd", "new", osd_uuid, str(oid), "-i", "-"], stdin_data=secrets_json),
                f"ceph osd new {oid}",
            )
            assert_cmd_ok(
                self.tool_env.run(
                    [
                        str(self.tool_env.bin_path("ceph-osd")),
                        "-c",
                        str(self.conf_path),
                        "-i",
                        str(oid),
                        "--mkfs",
                        "--osd-uuid",
                        osd_uuid,
                        "--keyring",
                        str(osd_key),
                    ]
                ),
                f"mkfs osd.{oid}",
            )
            self.start_osd(oid)

        if self.num_osds > 0:
            self.wait_osds_up(expected_count=self.num_osds)
            self.flush_pg_stats()
            self.wait_pgstat_ready()

        assert_no_ceph_mgr_running()

    def start_mon(self, mon_id: str) -> None:
        if mon_id in self.mon_procs and self.mon_procs[mon_id].poll() is None:
            return
        cmd = [
            str(self.tool_env.require_bin("ceph-mon")),
            "-c",
            str(self.conf_path),
            "-i",
            mon_id,
            "-f",
        ]
        proc = subprocess.Popen(
            cmd,
            env=self.tool_env.make_env(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.mon_procs[mon_id] = proc

    def stop_mon(self, mon_id: str, timeout: float = 15.0) -> None:
        proc = self.mon_procs.pop(mon_id, None)
        if proc is None:
            return
        self._terminate_proc(proc, timeout=timeout)

    def start_osd(self, osd_id: int) -> None:
        if osd_id in self.osd_procs and self.osd_procs[osd_id].poll() is None:
            return
        cmd = [
            str(self.tool_env.require_bin("ceph-osd")),
            "-c",
            str(self.conf_path),
            "-i",
            str(osd_id),
            "-f",
        ]
        proc = subprocess.Popen(
            cmd,
            env=self.tool_env.make_env(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.osd_procs[osd_id] = proc

    def stop_osd(self, osd_id: int, timeout: float = 15.0) -> None:
        proc = self.osd_procs.pop(osd_id, None)
        if proc is None:
            return
        self._terminate_proc(proc, timeout=timeout)

    def start_exporter(self, timeout: float = 20.0) -> int:
        if self.exporter_proc is not None and self.exporter_proc.poll() is None:
            assert self.exporter_port is not None
            return self.exporter_port
        port = alloc_port(self._allocated_ports)
        self._allocated_ports.add(port)
        exporter_log = self.logs_dir / "ceph-exporter.log"
        cmd = [
            str(self.tool_env.require_bin("ceph-exporter")),
            "-c",
            str(self.conf_path),
            "--sock-dir",
            str(self.asok_dir),
            "--addrs",
            "127.0.0.1",
            "--port",
            str(port),
            "--prio-limit",
            "5",
            "--stats-period",
            "1",
            "--log-file",
            str(exporter_log),
        ]
        self.exporter_proc = subprocess.Popen(
            cmd,
            env=self.tool_env.make_env(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.exporter_port = port

        def _ready() -> bool:
            if self.exporter_proc is None or self.exporter_proc.poll() is not None:
                rc = self.exporter_proc.returncode if self.exporter_proc else -1
                log_tail = exporter_log.read_text(errors="replace")[-1000:] if exporter_log.exists() else ""
                raise FatalWaitError(
                    f"ceph-exporter exited prematurely (rc={rc})\n{log_tail}"
                )
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2) as resp:
                    return resp.status == 200
            except (urllib.error.URLError, OSError):
                return False

        wait_until(_ready, timeout=timeout, interval=0.3, desc=f"ceph-exporter on port {port}")
        return port

    def stop_exporter(self, timeout: float = 10.0) -> None:
        if self.exporter_proc is not None:
            self._terminate_proc(self.exporter_proc, timeout=timeout)
            self.exporter_proc = None
            self.exporter_port = None

    def ceph(
        self,
        args: list[str],
        json_out: bool = False,
        timeout: float = 30.0,
        stdin_data: Optional[str] = None,
    ) -> CmdResult:
        cmd = [str(self.tool_env.require_bin("ceph")), "-c", str(self.conf_path)] + list(args)
        if json_out and "--format" not in args and "-f" not in args:
            cmd.extend(["--format", "json"])
        return self.tool_env.run(cmd, timeout=timeout, stdin_data=stdin_data)

    def ceph_json(self, args: list[str], timeout: float = 30.0) -> Any:
        res = assert_cmd_ok(self.ceph(args, json_out=True, timeout=timeout), f"ceph {' '.join(args)}")
        return parse_json(res.stdout, f"ceph {' '.join(args)}")

    def rados(self, args: list[str], timeout: float = 30.0) -> CmdResult:
        cmd = [str(self.tool_env.require_bin("rados")), "-c", str(self.conf_path)] + list(args)
        return self.tool_env.run(cmd, timeout=timeout)

    def rbd(self, args: list[str], timeout: float = 30.0) -> CmdResult:
        cmd = [str(self.tool_env.require_bin("rbd")), "-c", str(self.conf_path)] + list(args)
        return self.tool_env.run(cmd, timeout=timeout)

    def monstore_tool(self, args: list[str], mon_id: str = "a", timeout: float = 30.0) -> CmdResult:
        cmd = [
            str(self.tool_env.require_bin("ceph-monstore-tool")),
            str(self.mon_data_dir(mon_id)),
        ] + list(args)
        return self.tool_env.run(cmd, timeout=timeout)

    def kvstore_tool(self, args: list[str], mon_id: str = "a", timeout: float = 30.0) -> CmdResult:
        store_db = self.mon_data_dir(mon_id) / "store.db"
        cmd = [
            str(self.tool_env.require_bin("ceph-kvstore-tool")),
            "rocksdb",
            str(store_db),
        ] + list(args)
        return self.tool_env.run(cmd, timeout=timeout)

    def kvstore_list(self, mon_id: str = "a", prefix: Optional[str] = None) -> list[tuple[str, str]]:
        args = ["list"]
        if prefix is not None:
            args.append(prefix)
        res = assert_cmd_ok(self.kvstore_tool(args, mon_id=mon_id), f"kvstore list {prefix or ''}")
        pairs: list[tuple[str, str]] = []
        for line in res.stdout.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = line.split("\t", 1)
            if len(parts) == 2:
                pairs.append((parts[0], parts[1]))
            else:
                parts2 = line.split(None, 1)
                if len(parts2) == 2:
                    pairs.append((parts2[0], parts2[1]))
        return pairs

    def seed_legacy_mgr_state(
        self,
        mon_id: str = "a",
        include_custom_keep_key: bool = False,
    ) -> dict[str, Any]:
        """Seed legacy upstream mgr/cephadm state onto a cluster's mon store.

        Leaves the target mon STOPPED upon return so caller can inspect or reboot it.
        """
        # 1. While mon is running, add mgr.a auth entity (and optional custom config-key)
        assert_cmd_ok(
            self.ceph(["auth", "add", "mgr.a", "mon", "allow *"]),
            "seed legacy mgr.a auth entity",
        )
        if include_custom_keep_key:
            assert_cmd_ok(
                self.ceph(["config-key", "set", "custom/keep_me", "keep-value-123"]),
                "seed non-mgr config-key custom/keep_me",
            )

        # 2. Stop mon before direct RocksDB seeding
        self.stop_mon(mon_id)

        # 3. Seed legacy prefixes & mon_config_key entries via non-empty temp files
        seed_dir = self.tmp_dir / f"legacy_seed_{mon_id}"
        seed_dir.mkdir(parents=True, exist_ok=True)
        ver1_bytes = struct.pack("<Q", 1)
        entries: list[tuple[str, str, bytes]] = [
            ("mgr", "last_committed", ver1_bytes),
            ("mgr", "1", b"legacy-mgrmap-blob"),
            ("mgr_metadata", "a", b"legacy-mgr-metadata-a"),
            ("mgr_command_descs", "a", b"legacy-mgr-command-descs-a"),
            ("mgrstat", "last_committed", ver1_bytes),
            ("mgrstat", "1", b"legacy-mgrstat-blob"),
            (
                "mon_config_key",
                "mgr/cephadm/ssh_identity_key",
                b"-----BEGIN OPENSSH PRIVATE KEY-----\nlegacy-bare-ceph-test\n",
            ),
            ("mon_config_key", "config/mgr/foo", b"bar"),
            ("mon_config_key", "config/mgr.a/bar", b"baz"),
            ("mon_config_key", "config/global/mgr_initial_modules", b"dashboard"),
        ]
        for idx, (prefix, key, payload) in enumerate(entries):
            val_file = seed_dir / f"val_{idx}.bin"
            val_file.write_bytes(payload)
            assert_cmd_ok(
                self.kvstore_tool(["set", prefix, key, "in", str(val_file)], mon_id=mon_id),
                f"seed rocksdb ({prefix}, {key})",
            )

        return {
            "prefixes": ["mgr", "mgr_metadata", "mgr_command_descs", "mgrstat"],
            "config_keys": [
                "mgr/cephadm/ssh_identity_key",
                "config/mgr/foo",
                "config/mgr.a/bar",
                "config/global/mgr_initial_modules",
            ],
            "auth_entity": "mgr.a",
            "custom_keep_key": "custom/keep_me" if include_custom_keep_key else None,
        }

    def wait_quorum(self, expected_count: Optional[int] = None, timeout: float = 45.0) -> dict[str, Any]:
        want = expected_count if expected_count is not None else self.num_mons

        def _check() -> Any:
            res = self.ceph(["quorum_status"], json_out=True, timeout=10.0)
            if res.rc != 0:
                return None
            data = json.loads(res.stdout)
            quorum = data.get("quorum_names", [])
            if len(quorum) >= want and data.get("quorum_leader_name"):
                return data
            return None

        return wait_until(_check, timeout=timeout, interval=0.5, desc=f"mon quorum ({want} mons)")

    def get_mon_leader(self) -> str:
        qs = self.wait_quorum(expected_count=1)
        leader = qs.get("quorum_leader_name", "")
        assert_true(leader, f"quorum_leader_name missing in quorum_status: {qs}")
        return str(leader)

    def wait_osds_up(self, expected_count: Optional[int] = None, timeout: float = 60.0) -> dict[str, Any]:
        want = expected_count if expected_count is not None else self.num_osds

        def _check() -> Any:
            res = self.ceph(["osd", "stat"], json_out=True, timeout=10.0)
            if res.rc != 0:
                return None
            data = json.loads(res.stdout)
            if data.get("num_up_osds", 0) >= want and data.get("num_in_osds", 0) >= want:
                return data
            return None

        return wait_until(_check, timeout=timeout, interval=0.5, desc=f"{want} OSDs up+in")

    def flush_pg_stats(self) -> None:
        for oid, proc in list(self.osd_procs.items()):
            if proc.poll() is None:
                self.ceph(["tell", f"osd.{oid}", "flush_pg_stats"], timeout=10.0)

    def wait_pgstat_ready(self, timeout: float = 45.0) -> dict[str, Any]:
        def _check() -> Any:
            res = self.ceph(["osd", "df"], json_out=True, timeout=10.0)
            if res.rc != 0:
                return None
            data = json.loads(res.stdout)
            nodes = data.get("nodes", [])
            if len(nodes) >= self.num_osds and any(n.get("kb", 0) > 0 for n in nodes):
                return data
            self.flush_pg_stats()
            return None

        return wait_until(_check, timeout=timeout, interval=1.0, desc="PGStatMonitor OSD stats ready")

    def wait_pgs_active_clean(self, timeout: float = 60.0) -> dict[str, Any]:
        def _check() -> Any:
            res = self.ceph(["pg", "stat"], json_out=True, timeout=10.0)
            if res.rc != 0:
                return None
            data = json.loads(res.stdout)
            pg_summary = data.get("pg_summary", data)
            num_pgs = pg_summary.get("num_pgs", 0)
            if num_pgs == 0:
                pools_res = self.ceph(["osd", "pool", "ls"], json_out=True, timeout=10.0)
                if pools_res.rc == 0 and len(json.loads(pools_res.stdout)) == 0:
                    return data
                self.flush_pg_stats()
                return None
            states = pg_summary.get("num_pg_by_state", [])
            clean_count = sum(
                int(entry.get("num", 0))
                for entry in states
                if entry.get("name") == "active+clean"
            )
            if clean_count == num_pgs:
                st_res = self.ceph(["-s"], json_out=True, timeout=10.0)
                if st_res.rc == 0:
                    st = json.loads(st_res.stdout)
                    if st.get("pgmap", {}).get("num_pgs", 0) >= num_pgs:
                        return data
            self.flush_pg_stats()
            return None

        return wait_until(_check, timeout=timeout, interval=1.0, desc="all PGs active+clean")

    def _terminate_proc(self, proc: subprocess.Popen[Any], timeout: float = 10.0) -> None:
        if proc.poll() is not None:
            return
        try:
            proc.terminate()
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                pass
        except OSError:
            pass

    def _terminate_all_daemons(self) -> None:
        self.stop_exporter()
        for oid in list(self.osd_procs.keys()):
            self.stop_osd(oid)
        for mid in list(self.mon_procs.keys()):
            self.stop_mon(mid)

    def cleanup(self, failed: bool = False) -> None:
        if self._cleaned_up:
            return
        self._cleaned_up = True
        self._terminate_all_daemons()
        if not (self.keep_tmp and failed) and self.tmp_dir.exists():
            shutil.rmtree(self.tmp_dir, ignore_errors=True)
        _RESERVED_PORTS.difference_update(self._allocated_ports)
        if self in _ACTIVE_CLUSTERS:
            _ACTIVE_CLUSTERS.remove(self)


class TestContext:
    """Execution context passed to every E2E test function."""

    def __init__(self, repo_dir: Path, build_dir: Path, keep_tmp: bool = False) -> None:
        self.repo_dir = repo_dir.resolve()
        self.build_dir = build_dir.resolve()
        self.keep_tmp = keep_tmp
        self.tool_env = ToolEnv(self.repo_dir, self.build_dir)
        self._shared_clusters: dict[str, BareCephCluster] = {}

    def get_shared_cluster(
        self,
        key: str = "default_1m3o",
        num_mons: int = 1,
        num_osds: int = 3,
    ) -> BareCephCluster:
        if key not in self._shared_clusters:
            cluster = BareCephCluster(
                self.tool_env,
                name=key,
                num_mons=num_mons,
                num_osds=num_osds,
                keep_tmp=self.keep_tmp,
            )
            try:
                cluster.bootstrap()
            except Exception:
                cluster.cleanup(failed=True)
                raise
            self._shared_clusters[key] = cluster
        return self._shared_clusters[key]

    def cleanup_shared_clusters(self, failed: bool = False) -> None:
        for key in list(self._shared_clusters.keys()):
            cluster = self._shared_clusters.pop(key)
            cluster.cleanup(failed=failed)
