"""Tier 1: Feature Coverage E2E tests (47 tests across 7 feature areas A–G)."""

from __future__ import annotations

import errno
import hashlib
import os
import re
import tempfile
import urllib.request
from pathlib import Path
from typing import Any

from lib.assertions import (
    TestCase,
    assert_cmd_ok,
    assert_eq,
    assert_false,
    assert_ge,
    assert_gt,
    assert_in,
    assert_json_has_keys,
    assert_json_lacks_keys,
    assert_not_in,
    assert_true,
    parse_json,
    unwrap_pgmap_json,
    wait_until,
)
from lib.cluster import BareCephCluster, TestContext, assert_no_ceph_mgr_running


def _ensure_pool(cluster: BareCephCluster, pool_name: str, pg_num: int = 8) -> None:
    pools = cluster.ceph_json(["osd", "pool", "ls"])
    if pool_name not in pools:
        assert_cmd_ok(
            cluster.ceph(["osd", "pool", "create", pool_name, str(pg_num)]),
            f"create pool {pool_name}",
        )
        cluster.wait_pgs_active_clean()
        cluster.flush_pg_stats()


# ============================================================================
# Area A: Core Binaries & Absent Mgr/Cephadm Binaries (8 tests)
# ============================================================================


def t1_bin_mon_osd_present(ctx: TestContext) -> None:
    for binary in ("ceph-mon", "ceph-osd"):
        p = ctx.tool_env.require_bin(binary)
        res = assert_cmd_ok(ctx.tool_env.run([str(p), "--version"]), f"{binary} --version")
        assert_in("ceph version", res.stdout.lower(), f"{binary} version output")


def t1_bin_mds_rgw_present(ctx: TestContext) -> None:
    for binary in ("ceph-mds", "radosgw"):
        p = ctx.tool_env.require_bin(binary)
        res = assert_cmd_ok(ctx.tool_env.run([str(p), "--version"]), f"{binary} --version")
        assert_in("ceph version", res.stdout.lower(), f"{binary} version output")


def t1_bin_rados_rbd_present(ctx: TestContext) -> None:
    for binary in ("rados", "rbd"):
        p = ctx.tool_env.require_bin(binary)
        res = assert_cmd_ok(ctx.tool_env.run([str(p), "--version"]), f"{binary} --version")
        assert_in("ceph version", res.stdout.lower(), f"{binary} version output")


def t1_bin_monstore_kvstore_present(ctx: TestContext) -> None:
    for binary in ("ceph-monstore-tool", "ceph-kvstore-tool"):
        p = ctx.tool_env.require_bin(binary)
        res = ctx.tool_env.run([str(p), "--help"])
        assert_true(
            res.rc in (0, 1),
            f"{binary} --help exited with unexpected rc={res.rc}: {res.combined[:300]}",
        )
        assert_true(
            "usage" in res.combined.lower(),
            f"{binary} --help should print usage info, got rc={res.rc}: {res.combined[:300]}",
        )


def t1_bin_exporter_present(ctx: TestContext) -> None:
    p = ctx.tool_env.require_bin("ceph-exporter")
    res = assert_cmd_ok(ctx.tool_env.run([str(p), "--version"]), "ceph-exporter --version")
    assert_in("ceph version", res.stdout.lower(), "ceph-exporter version output")


def t1_bin_ceph_cli_present(ctx: TestContext) -> None:
    p = ctx.tool_env.require_bin("ceph")
    res = assert_cmd_ok(ctx.tool_env.run([str(p), "--version"]), "ceph --version")
    assert_in("ceph version", res.stdout.lower(), "ceph CLI version output")


def t1_bin_mgr_absent(ctx: TestContext) -> None:
    ctx.tool_env.require_bin("ceph-mon")
    mgr_bin = ctx.tool_env.bin_path("ceph-mgr")
    assert_false(mgr_bin.exists(), f"ceph-mgr binary must not be built: {mgr_bin}")


def t1_bin_cephadm_crash_absent(ctx: TestContext) -> None:
    ctx.tool_env.require_bin("ceph-mon")
    for forbidden in ("cephadm", "ceph-crash"):
        p = ctx.tool_env.bin_path(forbidden)
        assert_false(p.exists(), f"{forbidden} binary must not be built: {p}")


# ============================================================================
# Area B: librados ABI & Runtime Behavior (6 tests)
# ============================================================================


def _nm_librados_symbols(ctx: TestContext) -> str:
    lib = ctx.tool_env.require_lib("librados.so")
    res = assert_cmd_ok(ctx.tool_env.run(["nm", "-DC", str(lib)]), "nm -DC librados.so")
    return res.stdout


def t1_abi_c_symbols_exported(ctx: TestContext) -> None:
    syms = _nm_librados_symbols(ctx)
    for sym in (
        "rados_mgr_command",
        "rados_mgr_command_target",
        "rados_service_register",
        "rados_service_update_status",
    ):
        assert_true(
            re.search(rf"\bT\s+{re.escape(sym)}(@|$|\b)", syms),
            f"C ABI symbol {sym} must be exported (T) in librados.so",
        )


def t1_abi_cpp_symbols_exported(ctx: TestContext) -> None:
    syms = _nm_librados_symbols(ctx)
    for sym in (
        "Rados::mgr_command",
        "Rados::service_daemon_register",
        "Rados::service_daemon_update_status",
    ):
        assert_in(sym, syms, f"C++ ABI symbol {sym} must be exported in librados.so")


def t1_abi_py_service_daemon_register_noop(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    code = (
        "import rados\n"
        f"with rados.Rados(conffile={str(cluster.conf_path)!r}) as c:\n"
        "    ret = c.service_daemon_register('rgw', 'test-daemon-1', {'version': 'bare-ceph'})\n"
        "    assert ret is None, f'unexpected return: {ret!r}'\n"
        "print('OK')\n"
    )
    res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "service_daemon_register noop")
    assert_in("OK", res.stdout)


def t1_abi_py_service_daemon_update_noop(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    code = (
        "import rados\n"
        f"with rados.Rados(conffile={str(cluster.conf_path)!r}) as c:\n"
        "    ret = c.service_daemon_update({'status': 'healthy'})\n"
        "    assert ret is None, f'unexpected return: {ret!r}'\n"
        "print('OK')\n"
    )
    res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "service_daemon_update noop")
    assert_in("OK", res.stdout)


def t1_abi_py_mgr_command_enotsup(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    code = (
        "import errno, rados\n"
        f"with rados.Rados(conffile={str(cluster.conf_path)!r}) as c:\n"
        "    ret, outbuf, outs = c.mgr_command('{\"prefix\": \"status\"}', b'')\n"
        "    print(f'RET={ret} OUTS={outs}')\n"
        "    assert ret == -errno.ENOTSUP, f'expected {-errno.ENOTSUP}, got {ret} ({outs})'\n"
        "    assert 'not supported' in outs.lower() or 'mgr' in outs.lower(), f'unexpected outs: {outs!r}'\n"
    )
    res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "mgr_command -ENOTSUP")
    assert_in(f"RET={-errno.ENOTSUP}", res.stdout)


def t1_abi_py_mon_command_works(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    code = (
        "import json, rados\n"
        f"with rados.Rados(conffile={str(cluster.conf_path)!r}) as c:\n"
        "    ret, outbuf, outs = c.mon_command('{\"prefix\": \"status\", \"format\": \"json\"}', b'')\n"
        "    assert ret == 0, f'mon_command failed: {ret} {outs}'\n"
        "    data = json.loads(outbuf.decode('utf-8'))\n"
        "    assert 'pgmap' in data, f'missing pgmap in {list(data.keys())}'\n"
        "    assert 'mgrmap' not in data, 'mgrmap must not exist in bare-ceph'\n"
        "print('OK')\n"
    )
    res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "mon_command status")
    assert_in("OK", res.stdout)


# ============================================================================
# Area C: Live mgr-less Cluster Bootstrap & vstart.sh (5 tests)
# ============================================================================


def t1_cluster_bootstrap_no_mgr_proc(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    assert_no_ceph_mgr_running()
    qs = cluster.ceph_json(["quorum_status"])
    assert_ge(len(qs.get("quorum_names", [])), 1, "mon quorum_names")


def t1_cluster_status_no_mgrmap_servicemap(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    status = cluster.ceph_json(["-s"])
    assert_json_has_keys(status, ["fsid", "health", "monmap", "osdmap", "pgmap"], "ceph -s")
    assert_json_lacks_keys(status, ["mgrmap", "servicemap"], "ceph -s")


def t1_cluster_health_ok(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    health = cluster.ceph_json(["health", "detail"])
    assert_json_has_keys(health, ["status"], "ceph health detail")
    assert_in(health["status"], ("HEALTH_OK", "HEALTH_WARN"), "health status")
    checks = health.get("checks", {})
    for check_name in checks:
        assert_not_in("MGR", check_name.upper(), f"unexpected MGR health check: {check_name}")


def t1_cluster_osd_stat(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    osd_stat = cluster.ceph_json(["osd", "stat"])
    assert_eq(osd_stat.get("num_osds"), 3, "num_osds")
    assert_eq(osd_stat.get("num_up_osds"), 3, "num_up_osds")
    assert_eq(osd_stat.get("num_in_osds"), 3, "num_in_osds")


def t1_cluster_vstart_scrubbed(ctx: TestContext) -> None:
    vstart = ctx.repo_dir / "src" / "vstart.sh"
    assert_true(vstart.is_file(), f"vstart.sh missing: {vstart}")
    content = vstart.read_text(encoding="utf-8", errors="replace")
    assert_not_in("ceph-mgr", content, "vstart.sh must not reference ceph-mgr")
    assert_not_in("[mgr]", content, "vstart.sh must not write [mgr] config section")
    assert_not_in("mgr.", content, "vstart.sh must not create mgr.* auth keys")


# ============================================================================
# Area D: PGStatMonitor Digest & PGMap Commands (10 tests)
# ============================================================================


def t1_pgstat_status_and_df(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")
    status = cluster.ceph_json(["-s"])
    assert_json_has_keys(status["pgmap"], ["num_pgs", "bytes_total"], "ceph -s pgmap")
    assert_gt(status["pgmap"]["num_pgs"], 0, "pgmap.num_pgs")
    df = cluster.ceph_json(["df"])
    assert_json_has_keys(df, ["stats", "pools"], "ceph df")
    pool_names = [p.get("name") for p in df["pools"]]
    assert_in("t1_pgstat_pool", pool_names, "ceph df pools")


def t1_pgstat_pg_stat_and_ls(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")
    pg_stat = cluster.ceph_json(["pg", "stat"])
    summary = pg_stat.get("pg_summary", pg_stat)
    assert_gt(summary.get("num_pgs", 0), 0, "pg stat num_pgs")

    pg_ls = cluster.ceph_json(["pg", "ls"])
    pgs = pg_ls.get("pg_stats", pg_ls) if isinstance(pg_ls, dict) else pg_ls
    assert_true(isinstance(pgs, list) and len(pgs) > 0, f"pg ls returned no PGs: {pg_ls}")


def t1_pgstat_pg_dump(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")
    raw = cluster.ceph_json(["pg", "dump"])
    pgmap = unwrap_pgmap_json(raw)
    assert_json_has_keys(pgmap, ["pg_stats", "osd_stats"], "ceph pg dump")
    assert_gt(len(pgmap["pg_stats"]), 0, "pg_stats non-empty")
    assert_ge(len(pgmap["osd_stats"]), 3, "osd_stats >= 3")


def t1_pgstat_pg_dump_stuck(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")
    raw = cluster.ceph_json(["pg", "dump_stuck"])
    stuck = raw.get("stuck_pg_stats", raw) if isinstance(raw, dict) else raw
    assert_true(
        isinstance(stuck, list),
        f"pg dump_stuck should return JSON list (or dict with stuck_pg_stats list), got {type(raw)}",
    )


def t1_pgstat_pg_debug(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")
    # Note: ceph pg debug returns plain text TRUE/FALSE even with --format json.
    res = assert_cmd_ok(
        cluster.ceph(["pg", "debug", "unfound_objects_exist"]),
        "ceph pg debug unfound_objects_exist",
    )
    assert_in(res.stdout.strip().upper(), ("TRUE", "FALSE"), "pg debug output")


def t1_pgstat_pg_getmap(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")
    out_file = cluster.tmp_dir / "t1_pgmap.bin"
    assert_cmd_ok(cluster.ceph(["pg", "getmap", "-o", str(out_file)]), "ceph pg getmap")
    assert_true(out_file.is_file() and out_file.stat().st_size > 0, "pg getmap file non-empty")


def t1_pgstat_osd_df_and_perf(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    osd_df = cluster.ceph_json(["osd", "df"])
    assert_json_has_keys(osd_df, ["nodes", "summary"], "ceph osd df")
    assert_ge(len(osd_df["nodes"]), 3, "osd df nodes")

    osd_perf = cluster.ceph_json(["osd", "perf"])
    assert_true(
        "osd_perf_infos" in osd_perf or "osdstats" in osd_perf,
        f"unexpected osd perf keys: {sorted(osd_perf.keys())}",
    )


def t1_pgstat_osd_pool_stats_and_blocked_by(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")
    # Note: ceph osd pool stats --format json returns a top-level JSON array.
    pool_stats = cluster.ceph_json(["osd", "pool", "stats"])
    assert_true(isinstance(pool_stats, list), f"osd pool stats must be JSON array, got {type(pool_stats)}")
    names = [p.get("pool_name") for p in pool_stats if isinstance(p, dict)]
    assert_in("t1_pgstat_pool", names, "osd pool stats pool_name")

    blocked = cluster.ceph_json(["osd", "blocked-by"])
    assert_true(isinstance(blocked, dict), f"osd blocked-by must return JSON dict, got {type(blocked)}")


def t1_pgstat_osd_ok_to_stop_and_safe_to_destroy(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")
    res_ok = assert_cmd_ok(
        cluster.ceph(["osd", "ok-to-stop", "0"], json_out=True),
        "ceph osd ok-to-stop 0",
    )
    ok_json = parse_json(res_ok.stdout, "osd ok-to-stop")
    assert_json_has_keys(ok_json, ["ok_to_stop"], "osd ok-to-stop")

    # safe-to-destroy may return 0 (safe) or non-zero (EBUSY if PGs live on osd.0),
    # but MUST return valid JSON from PGStatMonitor without crashing mon.
    res_safe = cluster.ceph(["osd", "safe-to-destroy", "0"], json_out=True)
    if res_safe.stdout.strip():
        safe_json = parse_json(res_safe.stdout, "osd safe-to-destroy")
        assert_true(isinstance(safe_json, dict), "safe-to-destroy JSON dict")
    else:
        assert_true(
            "pg" in res_safe.stderr.lower() or "safe" in res_safe.stderr.lower() or res_safe.rc == 0,
            f"unexpected safe-to-destroy response: rc={res_safe.rc} stderr={res_safe.stderr}",
        )


def t1_pgstat_reweight_and_scrub(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    _ensure_pool(cluster, "t1_pgstat_pool")

    # Configure low thresholds so test-reweight-by-utilization can evaluate on a small test cluster.
    cluster.ceph(["config", "set", "mon", "mon_reweight_min_bytes_per_osd", "1"])
    cluster.ceph(["config", "set", "mon", "mon_reweight_min_pgs_per_osd", "1"])
    res_rw = cluster.ceph(["osd", "test-reweight-by-utilization", "120"], json_out=True)
    assert_true(
        res_rw.rc == 0 or "no change" in res_rw.combined.lower() or "average" in res_rw.combined.lower(),
        f"test-reweight-by-utilization unexpected failure (rc={res_rw.rc}): {res_rw.combined}",
    )

    pg_ls = cluster.ceph_json(["pg", "ls"])
    pgs = pg_ls.get("pg_stats", pg_ls) if isinstance(pg_ls, dict) else pg_ls
    pgid = pgs[0]["pgid"]
    assert_cmd_ok(cluster.ceph(["pg", "scrub", pgid]), f"ceph pg scrub {pgid}")
    assert_cmd_ok(cluster.ceph(["pg", "deep-scrub", pgid]), f"ceph pg deep-scrub {pgid}")
    assert_cmd_ok(cluster.ceph(["pg", "repair", pgid]), f"ceph pg repair {pgid}")


# ============================================================================
# Area E: Core Storage I/O & Local Tools (6 tests)
# ============================================================================


def t1_io_rados_put_get_stat_rm(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    pool = "t1_rados_io"
    _ensure_pool(cluster, pool)
    payload = os.urandom(128 * 1024)
    expected_sha = hashlib.sha256(payload).hexdigest()
    src_file = cluster.tmp_dir / "t1_obj_in.bin"
    dst_file = cluster.tmp_dir / "t1_obj_out.bin"
    src_file.write_bytes(payload)

    assert_cmd_ok(cluster.rados(["-p", pool, "put", "obj1", str(src_file)]), "rados put")
    stat_res = assert_cmd_ok(cluster.rados(["-p", pool, "stat", "obj1"]), "rados stat")
    assert_in(str(len(payload)), stat_res.stdout, "rados stat size")
    assert_cmd_ok(cluster.rados(["-p", pool, "get", "obj1", str(dst_file)]), "rados get")
    actual_sha = hashlib.sha256(dst_file.read_bytes()).hexdigest()
    assert_eq(actual_sha, expected_sha, "RADOS object SHA-256 mismatch")
    assert_cmd_ok(cluster.rados(["-p", pool, "rm", "obj1"]), "rados rm")


def t1_io_rbd_create_info_bench_rm(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    pool = "t1_rbd_pool"
    _ensure_pool(cluster, pool)
    assert_cmd_ok(cluster.rbd(["pool", "init", pool]), "rbd pool init")
    img = f"{pool}/testimg1"
    assert_cmd_ok(cluster.rbd(["create", "--size", "16M", img]), "rbd create")
    info_res = assert_cmd_ok(cluster.rbd(["info", img, "--format", "json"]), "rbd info")
    info = parse_json(info_res.stdout, "rbd info")
    assert_eq(info.get("size"), 16 * 1024 * 1024, "rbd image size")
    assert_cmd_ok(
        cluster.rbd(["bench", "--io-type", "write", "--io-total", "4M", img], timeout=60.0),
        "rbd bench write 4M",
    )
    assert_cmd_ok(cluster.rbd(["rm", img]), "rbd rm")


def t1_io_rados_list_inconsistent_pg(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    pool = "t1_pgstat_pool"
    _ensure_pool(cluster, pool)
    res = assert_cmd_ok(
        cluster.rados(["list-inconsistent-pg", pool]),
        "rados list-inconsistent-pg",
    )
    data = parse_json(res.stdout, "rados list-inconsistent-pg")
    assert_eq(data, [], "healthy pool should have zero inconsistent PGs")


def t1_io_exporter_metrics_scrape(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    port = cluster.start_exporter()
    try:
        def _scrape() -> str:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as resp:
                body = resp.read().decode("utf-8", errors="replace")
            if "ceph_daemon_socket_up" in body and "ceph_exporter_scrape_time" in body:
                return body
            return ""

        metrics = wait_until(_scrape, timeout=20.0, interval=0.5, desc="ceph-exporter metrics")
        assert_in("ceph_daemon_socket_up", metrics, "ceph_daemon_socket_up metric")
        assert_in("ceph_exporter_scrape_time", metrics, "ceph_exporter_scrape_time metric")
        assert_true(
            'ceph_daemon="mon.' in metrics or 'ceph_daemon="osd.' in metrics,
            "expected mon/osd daemon labels in ceph-exporter metrics",
        )
        assert_not_in('ceph_daemon="mgr.', metrics, "exporter must not expose mgr metrics")
        assert_not_in("ceph_mgr_", metrics, "exporter must not expose ceph_mgr_* metrics")
    finally:
        cluster.stop_exporter()


def t1_io_ceph_volume_subcommands_help(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="bare-ceph-cv-") as td:
        log_dir = Path(td)
        for sub in ("lvm", "raw", "simple", "inventory"):
            res = assert_cmd_ok(
                ctx.tool_env.run_ceph_volume([sub, "--help"], log_dir=log_dir),
                f"ceph-volume {sub} --help",
            )
            assert_in(sub, res.combined.lower(), f"ceph-volume {sub} help output")


def t1_io_rados_pool_delete_and_list(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t1_shared")
    pool = "t1_ephemeral_del_pool"
    assert_cmd_ok(cluster.ceph(["osd", "pool", "create", pool, "4"]), "create ephemeral pool")
    ls1 = assert_cmd_ok(cluster.rados(["lspools"]), "rados lspools after create")
    assert_in(pool, ls1.stdout.splitlines(), "pool present in lspools")
    assert_cmd_ok(
        cluster.ceph(["osd", "pool", "delete", pool, pool, "--yes-i-really-really-mean-it"]),
        "delete ephemeral pool",
    )
    ls2 = assert_cmd_ok(cluster.rados(["lspools"]), "rados lspools after delete")
    assert_not_in(pool, ls2.stdout.splitlines(), "pool absent after delete")


# ============================================================================
# Area F: Reversible Offline Migration & purge-mgr (6 tests)
# ============================================================================


def _assert_legacy_state_present(cluster: BareCephCluster, seeded: dict[str, Any]) -> None:
    for prefix in seeded["prefixes"]:
        items = cluster.kvstore_list("a", prefix=prefix)
        assert_gt(len(items), 0, f"legacy prefix {prefix!r} must still exist on disk")
    ck_keys = {k for _p, k in cluster.kvstore_list("a", prefix="mon_config_key")}
    for ck in seeded["config_keys"]:
        assert_in(ck, ck_keys, f"legacy mon_config_key {ck!r} must still exist on disk")


def t1_mig_boot_legacy_store_and_warning(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t1_mig_boot", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        c.seed_legacy_mgr_state("a")
        log_path = c.logs_dir / "mon.a.log"
        if log_path.exists():
            log_path.write_text("", encoding="utf-8")
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        log_text = c.get_mon_log("a").lower()
        assert_true(
            "legacy" in log_text and ("mgr" in log_text or "purge-mgr" in log_text),
            f"expected startup warning about legacy mgr state in mon.a.log, got:\n{log_text[-1200:]}",
        )


def t1_mig_legacy_keys_untouched_on_boot(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t1_mig_untouched", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        seeded = c.seed_legacy_mgr_state("a")
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        # Verify mgr.a auth entity still exists while running
        auth_ls = c.ceph_json(["auth", "ls"])
        entities = [e.get("entity") for e in auth_ls.get("auth_dump", [])]
        assert_in("mgr.a", entities, "legacy mgr.a auth entity must remain untouched")
        # Stop mon and verify RocksDB prefixes & config keys remain untouched
        c.stop_mon("a")
        _assert_legacy_state_present(c, seeded)


def t1_mig_purge_mgr_dry_run_nondestructive(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t1_mig_dryrun", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        seeded = c.seed_legacy_mgr_state("a")
        res = assert_cmd_ok(c.monstore_tool(["purge-mgr", "--dry-run"]), "purge-mgr --dry-run")
        assert_true(
            "mgr" in res.combined.lower() or "dry" in res.combined.lower(),
            f"expected dry-run report output, got: {res.combined}",
        )
        # Verify nothing was mutated
        _assert_legacy_state_present(c, seeded)


def t1_mig_purge_mgr_removes_prefixes_and_config_keys(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t1_mig_purge_kv", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        seeded = c.seed_legacy_mgr_state("a")
        assert_cmd_ok(
            c.monstore_tool(["purge-mgr", "--yes-i-really-mean-it"]),
            "purge-mgr --yes-i-really-mean-it",
        )
        for prefix in seeded["prefixes"]:
            items = c.kvstore_list("a", prefix=prefix)
            assert_eq(items, [], f"legacy prefix {prefix!r} should be completely removed")
        ck_keys = {k for _p, k in c.kvstore_list("a", prefix="mon_config_key")}
        for ck in seeded["config_keys"]:
            assert_not_in(ck, ck_keys, f"legacy config-key {ck!r} should be removed")


def t1_mig_purge_mgr_removes_mgr_auth(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t1_mig_purge_auth", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        c.seed_legacy_mgr_state("a")
        assert_cmd_ok(
            c.monstore_tool(["purge-mgr", "--yes-i-really-mean-it"]),
            "purge-mgr --yes-i-really-mean-it",
        )
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        auth_ls = c.ceph_json(["auth", "ls"])
        entities = [e.get("entity") for e in auth_ls.get("auth_dump", [])]
        assert_not_in("mgr.a", entities, "mgr.a auth entity must be removed after purge-mgr")
        assert_in("client.admin", entities, "client.admin must be preserved after purge-mgr")


def t1_mig_clean_reboot_no_warning(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t1_mig_clean", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        c.seed_legacy_mgr_state("a")
        assert_cmd_ok(
            c.monstore_tool(["purge-mgr", "--yes-i-really-mean-it"]),
            "purge-mgr --yes-i-really-mean-it",
        )
        log_path = c.logs_dir / "mon.a.log"
        if log_path.exists():
            log_path.write_text("", encoding="utf-8")
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        log_text = c.get_mon_log("a").lower()
        assert_not_in(
            "purge-mgr",
            log_text,
            "clean purged mon must not emit legacy purge-mgr warning on reboot",
        )


# ============================================================================
# Area G: Repository Hard-Fork Scrub Completeness (6 tests)
# ============================================================================


def t1_scrub_deleted_trees_absent(ctx: TestContext) -> None:
    forbidden = [
        "src/mgr",
        "src/pybind/mgr",
        "src/cephadm",
        "src/ceph-node-proxy",
        "src/telemetry",
        "src/ceph-crash.in",
        "src/ceph_mgr.cc",
        "container",
        "monitoring",
        "src/python-common",
        "src/crimson/mgr",
        "src/test/mgr",
        "src/tools/cephfs/top",
        "src/ceph-volume/ceph_volume/drive_group",
    ]
    present = [rel for rel in forbidden if (ctx.repo_dir / rel).exists()]
    assert_eq(present, [], f"deleted upstream mgr/cephadm paths still exist: {present}")


def t1_scrub_dead_messages_and_mgr_yaml_absent(ctx: TestContext) -> None:
    dead_files = [
        "src/messages/MMgrBeacon.h",
        "src/messages/MMgrClose.h",
        "src/messages/MMgrCommand.h",
        "src/messages/MMgrCommandReply.h",
        "src/messages/MMgrConfigure.h",
        "src/messages/MMgrDigest.h",
        "src/messages/MMgrMap.h",
        "src/messages/MMgrOpen.h",
        "src/messages/MMgrReport.h",
        "src/messages/MMgrUpdate.h",
        "src/messages/MMonMgrReport.h",
        "src/messages/MServiceMap.h",
        "src/common/options/mgr.yaml.in",
    ]
    present = [rel for rel in dead_files if (ctx.repo_dir / rel).exists()]
    assert_eq(present, [], f"dead mgr message/option files still exist: {present}")


def t1_scrub_no_dead_includes_in_src(ctx: TestContext) -> None:
    pattern = re.compile(
        r'#\s*include\s*[<"].*(?:MgrClient\.h|MgrMap\.h|ServiceMap\.h|'
        r'MMgr(?:Beacon|Close|Command|CommandReply|Configure|Digest|Map|Open|Report|Update)\.h|'
        r'MMonMgrReport\.h|MServiceMap\.h)[>"]'
    )
    src_root = ctx.repo_dir / "src"
    hits: list[str] = []
    exts = {".c", ".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp"}
    for root, dirs, files in os.walk(src_root):
        # Skip third-party submodule trees
        dirs[:] = [d for d in dirs if d not in ("boost", "rocksdb", "seastar", "spdk", "dpdk", "isa-l", "zstd", "fmt", "googletest")]
        for fname in files:
            if Path(fname).suffix not in exts:
                continue
            fpath = Path(root) / fname
            try:
                text = fpath.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            if pattern.search(text):
                hits.append(str(fpath.relative_to(ctx.repo_dir)))
    assert_eq(hits, [], f"dead MgrClient/MMgr*/ServiceMap #includes found in src/: {hits[:20]}")


def t1_scrub_systemd_scrubbed(ctx: TestContext) -> None:
    systemd_dir = ctx.repo_dir / "systemd"
    for removed in ("ceph-mgr@.service.in", "ceph-mgr.target", "ceph-crash.service.in"):
        assert_false((systemd_dir / removed).exists(), f"systemd/{removed} must be deleted")
    for fname in ("CMakeLists.txt", "50-ceph.preset"):
        content = (systemd_dir / fname).read_text(encoding="utf-8", errors="replace")
        assert_not_in("ceph-mgr", content, f"systemd/{fname} must not reference ceph-mgr")
        assert_not_in("ceph-crash", content, f"systemd/{fname} must not reference ceph-crash")


def t1_scrub_packaging_scrubbed(ctx: TestContext) -> None:
    deb_control = (ctx.repo_dir / "debian" / "control").read_text(encoding="utf-8", errors="replace")
    for pkg in ("Package: ceph-mgr", "Package: cephadm", "Package: ceph-crash", "Package: ceph-node-proxy"):
        assert_not_in(pkg, deb_control, f"debian/control must not define {pkg}")

    spec = (ctx.repo_dir / "ceph.spec.in").read_text(encoding="utf-8", errors="replace")
    for pkg_re in (r"(?m)^%package\s+mgr\b", r"(?m)^%package\s+(-n\s+)?cephadm\b", r"(?m)^%package\s+node-proxy\b"):
        assert_false(re.search(pkg_re, spec), f"ceph.spec.in must not match {pkg_re}")


def t1_scrub_selinux_docs_ci_scrubbed(ctx: TestContext) -> None:
    fc = (ctx.repo_dir / "selinux" / "ceph.fc").read_text(encoding="utf-8", errors="replace")
    assert_not_in("/usr/bin/ceph-mgr", fc, "selinux/ceph.fc must not label /usr/bin/ceph-mgr")

    for doc_path in ("doc/mgr", "doc/cephadm", "doc/man/8/cephadm.rst"):
        assert_false((ctx.repo_dir / doc_path).exists(), f"{doc_path} must be deleted")

    wf_dir = ctx.repo_dir / ".github" / "workflows"
    if wf_dir.is_dir():
        bad_wfs = [
            p.name for p in wf_dir.iterdir()
            if "cephadm" in p.name.lower() or "mgr" in p.name.lower()
        ]
        assert_eq(bad_wfs, [], f"mgr/cephadm GitHub workflows must be deleted: {bad_wfs}")


# ============================================================================
# Registration
# ============================================================================


def get_tests() -> list[TestCase]:
    return [
        # Area A (8)
        TestCase("t1_bin_mon_osd_present", 1, "A.binaries", "ceph-mon and ceph-osd exist and run --version", t1_bin_mon_osd_present),
        TestCase("t1_bin_mds_rgw_present", 1, "A.binaries", "ceph-mds and radosgw exist and run --version", t1_bin_mds_rgw_present),
        TestCase("t1_bin_rados_rbd_present", 1, "A.binaries", "rados and rbd exist and run --version", t1_bin_rados_rbd_present),
        TestCase("t1_bin_monstore_kvstore_present", 1, "A.binaries", "ceph-monstore-tool and ceph-kvstore-tool exist and run --help", t1_bin_monstore_kvstore_present),
        TestCase("t1_bin_exporter_present", 1, "A.binaries", "ceph-exporter exists and runs --version", t1_bin_exporter_present),
        TestCase("t1_bin_ceph_cli_present", 1, "A.binaries", "ceph CLI exists and runs --version", t1_bin_ceph_cli_present),
        TestCase("t1_bin_mgr_absent", 1, "A.binaries", "ceph-mgr binary is NOT built", t1_bin_mgr_absent),
        TestCase("t1_bin_cephadm_crash_absent", 1, "A.binaries", "cephadm and ceph-crash binaries are NOT built", t1_bin_cephadm_crash_absent),
        # Area B (6)
        TestCase("t1_abi_c_symbols_exported", 1, "B.librados_abi", "librados.so exports C ABI symbols for mgr_command/service_register", t1_abi_c_symbols_exported),
        TestCase("t1_abi_cpp_symbols_exported", 1, "B.librados_abi", "librados.so exports C++ Rados::mgr_command/service_daemon_* symbols", t1_abi_cpp_symbols_exported),
        TestCase("t1_abi_py_service_daemon_register_noop", 1, "B.librados_abi", "Python rados.service_daemon_register returns clean no-op (0)", t1_abi_py_service_daemon_register_noop),
        TestCase("t1_abi_py_service_daemon_update_noop", 1, "B.librados_abi", "Python rados.service_daemon_update returns clean no-op (0)", t1_abi_py_service_daemon_update_noop),
        TestCase("t1_abi_py_mgr_command_enotsup", 1, "B.librados_abi", "Python rados.mgr_command returns -ENOTSUP with unsupported message", t1_abi_py_mgr_command_enotsup),
        TestCase("t1_abi_py_mon_command_works", 1, "B.librados_abi", "Python rados.mon_command returns status JSON without mgrmap", t1_abi_py_mon_command_works),
        # Area C (5)
        TestCase("t1_cluster_bootstrap_no_mgr_proc", 1, "C.cluster_bootstrap", "Live mgr-less cluster boots with zero ceph-mgr processes", t1_cluster_bootstrap_no_mgr_proc),
        TestCase("t1_cluster_status_no_mgrmap_servicemap", 1, "C.cluster_bootstrap", "ceph -s JSON omits mgrmap and servicemap", t1_cluster_status_no_mgrmap_servicemap),
        TestCase("t1_cluster_health_ok", 1, "C.cluster_bootstrap", "ceph health reports healthy cluster without MGR checks", t1_cluster_health_ok),
        TestCase("t1_cluster_osd_stat", 1, "C.cluster_bootstrap", "ceph osd stat reports all 3 OSDs up and in", t1_cluster_osd_stat),
        TestCase("t1_cluster_vstart_scrubbed", 1, "C.cluster_bootstrap", "src/vstart.sh has no ceph-mgr launch or [mgr] config", t1_cluster_vstart_scrubbed, requires_build=False),
        # Area D (10)
        TestCase("t1_pgstat_status_and_df", 1, "D.pgstat_commands", "ceph -s pgmap and ceph df served by PGStatMonitor", t1_pgstat_status_and_df),
        TestCase("t1_pgstat_pg_stat_and_ls", 1, "D.pgstat_commands", "ceph pg stat and ceph pg ls return live PG stats", t1_pgstat_pg_stat_and_ls),
        TestCase("t1_pgstat_pg_dump", 1, "D.pgstat_commands", "ceph pg dump returns pg_stats and osd_stats", t1_pgstat_pg_dump),
        TestCase("t1_pgstat_pg_dump_stuck", 1, "D.pgstat_commands", "ceph pg dump_stuck returns JSON array", t1_pgstat_pg_dump_stuck),
        TestCase("t1_pgstat_pg_debug", 1, "D.pgstat_commands", "ceph pg debug unfound_objects_exist returns TRUE/FALSE", t1_pgstat_pg_debug),
        TestCase("t1_pgstat_pg_getmap", 1, "D.pgstat_commands", "ceph pg getmap writes non-empty PGMap binary", t1_pgstat_pg_getmap),
        TestCase("t1_pgstat_osd_df_and_perf", 1, "D.pgstat_commands", "ceph osd df and ceph osd perf return OSD stats", t1_pgstat_osd_df_and_perf),
        TestCase("t1_pgstat_osd_pool_stats_and_blocked_by", 1, "D.pgstat_commands", "ceph osd pool stats (JSON array) and ceph osd blocked-by succeed", t1_pgstat_osd_pool_stats_and_blocked_by),
        TestCase("t1_pgstat_osd_ok_to_stop_and_safe_to_destroy", 1, "D.pgstat_commands", "ceph osd ok-to-stop and safe-to-destroy served by PGStatMonitor", t1_pgstat_osd_ok_to_stop_and_safe_to_destroy),
        TestCase("t1_pgstat_reweight_and_scrub", 1, "D.pgstat_commands", "ceph osd test-reweight-by-utilization and pg scrub/deep-scrub/repair", t1_pgstat_reweight_and_scrub),
        # Area E (6)
        TestCase("t1_io_rados_put_get_stat_rm", 1, "E.storage_io_tools", "RADOS put/stat/get/rm with SHA-256 verification", t1_io_rados_put_get_stat_rm),
        TestCase("t1_io_rbd_create_info_bench_rm", 1, "E.storage_io_tools", "RBD pool init, create, info, 4M bench write, and rm", t1_io_rbd_create_info_bench_rm),
        TestCase("t1_io_rados_list_inconsistent_pg", 1, "E.storage_io_tools", "rados list-inconsistent-pg routes via mon_command and returns []", t1_io_rados_list_inconsistent_pg),
        TestCase("t1_io_exporter_metrics_scrape", 1, "E.storage_io_tools", "ceph-exporter HTTP /metrics exposes mon/osd counters and zero mgr metrics", t1_io_exporter_metrics_scrape),
        TestCase("t1_io_ceph_volume_subcommands_help", 1, "E.storage_io_tools", "ceph-volume rootless lvm/raw/simple/inventory --help succeed", t1_io_ceph_volume_subcommands_help, requires_build=False),
        TestCase("t1_io_rados_pool_delete_and_list", 1, "E.storage_io_tools", "Create, list, and delete RADOS pool cleanly", t1_io_rados_pool_delete_and_list),
        # Area F (6)
        TestCase("t1_mig_boot_legacy_store_and_warning", 1, "F.offline_migration", "Boot bare-ceph mon on legacy store emits startup warning", t1_mig_boot_legacy_store_and_warning),
        TestCase("t1_mig_legacy_keys_untouched_on_boot", 1, "F.offline_migration", "Legacy prefixes, config-keys, and mgr.a auth remain untouched on disk", t1_mig_legacy_keys_untouched_on_boot),
        TestCase("t1_mig_purge_mgr_dry_run_nondestructive", 1, "F.offline_migration", "ceph-monstore-tool purge-mgr --dry-run reports without mutating store", t1_mig_purge_mgr_dry_run_nondestructive),
        TestCase("t1_mig_purge_mgr_removes_prefixes_and_config_keys", 1, "F.offline_migration", "purge-mgr --yes-i-really-mean-it removes legacy prefixes and config-keys", t1_mig_purge_mgr_removes_prefixes_and_config_keys),
        TestCase("t1_mig_purge_mgr_removes_mgr_auth", 1, "F.offline_migration", "purge-mgr --yes-i-really-mean-it removes mgr.a auth and keeps client.admin", t1_mig_purge_mgr_removes_mgr_auth),
        TestCase("t1_mig_clean_reboot_no_warning", 1, "F.offline_migration", "Reboot after purge-mgr emits zero legacy mgr warnings", t1_mig_clean_reboot_no_warning),
        # Area G (6)
        TestCase("t1_scrub_deleted_trees_absent", 1, "G.repo_scrub", "All deleted mgr/cephadm/automation directories are absent", t1_scrub_deleted_trees_absent, requires_build=False),
        TestCase("t1_scrub_dead_messages_and_mgr_yaml_absent", 1, "G.repo_scrub", "All 12 dead MMgr*/MServiceMap headers and mgr.yaml.in are absent", t1_scrub_dead_messages_and_mgr_yaml_absent, requires_build=False),
        TestCase("t1_scrub_no_dead_includes_in_src", 1, "G.repo_scrub", "Zero dead MgrClient/MMgr*/ServiceMap #includes remain in src/", t1_scrub_no_dead_includes_in_src, requires_build=False),
        TestCase("t1_scrub_systemd_scrubbed", 1, "G.repo_scrub", "systemd units, CMakeLists.txt, and 50-ceph.preset scrubbed", t1_scrub_systemd_scrubbed, requires_build=False),
        TestCase("t1_scrub_packaging_scrubbed", 1, "G.repo_scrub", "debian/control and ceph.spec.in stripped of mgr/cephadm/crash/node-proxy", t1_scrub_packaging_scrubbed, requires_build=False),
        TestCase("t1_scrub_selinux_docs_ci_scrubbed", 1, "G.repo_scrub", "selinux/ceph.fc, doc/, and .github/workflows/ scrubbed", t1_scrub_selinux_docs_ci_scrubbed, requires_build=False),
    ]
