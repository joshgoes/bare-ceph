"""Tier 2: Boundary & Corner-Case E2E tests (36 tests across 7 feature areas A–G)."""

from __future__ import annotations

import errno
import re
import tempfile
import urllib.error
import urllib.request
from pathlib import Path

from lib.assertions import (
    TestCase,
    assert_cmd_fails,
    assert_cmd_ok,
    assert_eq,
    assert_false,
    assert_in,
    assert_not_in,
    assert_true,
    wait_until,
)
from lib.cluster import BareCephCluster, TestContext


# ============================================================================
# Area A: Binary CLI Boundary & Error Handling (5 tests)
# ============================================================================


def t2_bin_mon_invalid_flag(ctx: TestContext) -> None:
    p = ctx.tool_env.require_bin("ceph-mon")
    assert_cmd_fails(ctx.tool_env.run([str(p), "--definitely-invalid-flag-xyz"]), "ceph-mon invalid flag")


def t2_bin_osd_invalid_flag(ctx: TestContext) -> None:
    p = ctx.tool_env.require_bin("ceph-osd")
    assert_cmd_fails(ctx.tool_env.run([str(p), "--definitely-invalid-flag-xyz"]), "ceph-osd invalid flag")


def t2_bin_monstore_invalid_subcmd(ctx: TestContext) -> None:
    p = ctx.tool_env.require_bin("ceph-monstore-tool")
    with tempfile.TemporaryDirectory(prefix="bare-ceph-t2-ms-") as td:
        assert_cmd_fails(
            ctx.tool_env.run([str(p), td, "nonexistent-subcommand-xyz"]),
            "ceph-monstore-tool invalid subcommand",
        )


def t2_bin_exporter_invalid_flag(ctx: TestContext) -> None:
    p = ctx.tool_env.require_bin("ceph-exporter")
    assert_cmd_fails(ctx.tool_env.run([str(p), "--definitely-invalid-flag-xyz"]), "ceph-exporter invalid flag")


def t2_bin_ceph_missing_conf(ctx: TestContext) -> None:
    p = ctx.tool_env.require_bin("ceph")
    res = assert_cmd_fails(
        ctx.tool_env.run([str(p), "-c", "/nonexistent/bare-ceph/ceph.conf", "status"], timeout=15.0),
        "ceph CLI missing config path",
    )
    assert_true(len(res.combined) > 0, "expected diagnostic error message for missing conf")


# ============================================================================
# Area B: librados ABI Boundary & Error Cases (5 tests)
# ============================================================================


def t2_abi_service_update_before_connect_enotconn(ctx: TestContext) -> None:
    code = (
        "import errno, rados\n"
        "c = rados.Rados()\n"
        "try:\n"
        "    c.service_daemon_update({'status': 'disconnected'})\n"
        "except rados.Error as exc:\n"
        "    print(f'ERRNO={exc.errno} MSG={exc}')\n"
        "    assert exc.errno == errno.ENOTCONN, f'expected ENOTCONN ({errno.ENOTCONN}), got {exc.errno}'\n"
        "else:\n"
        "    raise AssertionError('expected rados.Error(-ENOTCONN) when not connected')\n"
        "finally:\n"
        "    c.shutdown()\n"
    )
    res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "service_daemon_update before connect")
    assert_in(f"ERRNO={errno.ENOTCONN}", res.stdout)


def t2_abi_mgr_command_with_target_enotsup(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    code = (
        "import errno, rados\n"
        f"with rados.Rados(conffile={str(cluster.conf_path)!r}) as c:\n"
        "    ret, outbuf, outs = c.mgr_command('{\"prefix\": \"status\"}', b'', target='a')\n"
        "    print(f'RET={ret} OUTS={outs}')\n"
        "    assert ret == -errno.ENOTSUP, f'expected {-errno.ENOTSUP}, got {ret} ({outs})'\n"
    )
    res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "mgr_command with target -ENOTSUP")
    assert_in(f"RET={-errno.ENOTSUP}", res.stdout)


def t2_abi_mgr_command_malformed_json_enotsup(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    code = (
        "import errno, rados\n"
        f"with rados.Rados(conffile={str(cluster.conf_path)!r}) as c:\n"
        "    for bad_cmd in ('', '{not-valid-json'):\n"
        "        ret, _out, _outs = c.mgr_command(bad_cmd, b'')\n"
        "        assert ret == -errno.ENOTSUP, f'expected -ENOTSUP for {bad_cmd!r}, got {ret}'\n"
        "print('OK')\n"
    )
    res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "mgr_command empty/malformed JSON")
    assert_in("OK", res.stdout)


def t2_abi_service_register_invalid_metadata(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    code = (
        "import rados\n"
        f"with rados.Rados(conffile={str(cluster.conf_path)!r}) as c:\n"
        "    try:\n"
        "        c.service_daemon_register('rgw', 'd1', 'not-a-dict')\n"
        "    except (TypeError, AttributeError, rados.Error):\n"
        "        print('REJECTED')\n"
        "    else:\n"
        "        raise AssertionError('expected error for non-dict metadata')\n"
    )
    res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "service_daemon_register invalid metadata")
    assert_in("REJECTED", res.stdout)


def t2_abi_list_inconsistent_pg_nonexistent_pool(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    assert_cmd_fails(
        cluster.rados(["list-inconsistent-pg", "nonexistent_pool_t2_xyz"]),
        "rados list-inconsistent-pg on nonexistent pool must fail",
    )


# ============================================================================
# Area C: Removed mgr/service/orch Commands Rejected Without Crashing Mon (5 tests)
# ============================================================================


def _assert_mon_alive(cluster: BareCephCluster) -> None:
    qs = cluster.ceph_json(["quorum_status"])
    assert_true(len(qs.get("quorum_names", [])) >= 1, "mon must stay alive in quorum")


def t2_cluster_mgr_dump_rejected(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    assert_cmd_fails(cluster.ceph(["mgr", "dump"]), "ceph mgr dump must be rejected")
    _assert_mon_alive(cluster)


def t2_cluster_tell_mgr_a_rejected(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    assert_cmd_fails(cluster.ceph(["tell", "mgr.a", "status"], timeout=15.0), "ceph tell mgr.a status must fail")
    _assert_mon_alive(cluster)


def t2_cluster_tell_mgr_rejected(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    assert_cmd_fails(cluster.ceph(["tell", "mgr", "status"], timeout=15.0), "ceph tell mgr status must fail")
    _assert_mon_alive(cluster)


def t2_cluster_service_status_rejected(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    assert_cmd_fails(cluster.ceph(["service", "status"]), "ceph service status must be rejected")
    _assert_mon_alive(cluster)


def t2_cluster_orch_status_rejected(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    assert_cmd_fails(cluster.ceph(["orch", "status"]), "ceph orch status must be rejected")
    _assert_mon_alive(cluster)


# ============================================================================
# Area D: PGStatMonitor Boundary & Negative Cases (6 tests)
# ============================================================================


def t2_pgstat_invalid_pgid_scrub_repair(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    assert_cmd_fails(cluster.ceph(["pg", "scrub", "9999.zz"]), "invalid PG ID to pg scrub")
    assert_cmd_fails(cluster.ceph(["pg", "repair", "not-a-pg"]), "invalid PG ID to pg repair")
    _assert_mon_alive(cluster)


def t2_pgstat_nonexistent_osd_ok_to_stop_safe_to_destroy(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    res_stop = cluster.ceph(["osd", "ok-to-stop", "9999"])
    assert_true(res_stop.rc != 0 or "does not exist" in res_stop.combined.lower() or "9999" in res_stop.combined,
                f"unexpected ok-to-stop 9999 response: rc={res_stop.rc} {res_stop.combined}")
    res_safe = cluster.ceph(["osd", "safe-to-destroy", "9999"])
    # Either non-zero error OR explicit safe-to-destroy report noting 9999 does not exist — never crash mon.
    assert_true(
        res_safe.rc != 0 or "9999" in res_safe.combined or "does not exist" in res_safe.combined.lower(),
        f"unexpected safe-to-destroy 9999 response: rc={res_safe.rc} {res_safe.combined}",
    )
    _assert_mon_alive(cluster)


def t2_pgstat_invalid_overload_reweight(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    assert_cmd_fails(
        cluster.ceph(["osd", "test-reweight-by-utilization", "100"]),
        "overload=100 must be rejected (must be > 100)",
    )
    assert_cmd_fails(
        cluster.ceph(["osd", "test-reweight-by-utilization", "50"]),
        "overload=50 must be rejected (must be > 100)",
    )
    _assert_mon_alive(cluster)


def t2_pgstat_nonexistent_pool_stats(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    res = assert_cmd_fails(
        cluster.ceph(["osd", "pool", "stats", "nonexistent_pool_stats_xyz"]),
        "osd pool stats for nonexistent pool must fail",
    )
    assert_true(len(res.combined) > 0, "expected error message for nonexistent pool")


def t2_pgstat_empty_pool_stats_zero(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    pool = "t2_empty_pool"
    pools = cluster.ceph_json(["osd", "pool", "ls"])
    if pool not in pools:
        assert_cmd_ok(cluster.ceph(["osd", "pool", "create", pool, "4"]), "create empty pool")
        cluster.wait_pgs_active_clean()
        cluster.flush_pg_stats()
    df = cluster.ceph_json(["df"])
    matches = [p for p in df.get("pools", []) if p.get("name") == pool]
    assert_eq(len(matches), 1, f"pool {pool} in ceph df")
    stats = matches[0].get("stats", {})
    assert_eq(stats.get("objects", 0), 0, "empty pool objects count must be 0")
    assert_eq(stats.get("bytes_used", 0), 0, "empty pool bytes_used must be 0")


def t2_pgstat_osd_down_out_stat_zeroing(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t2_osd_down_zero", num_mons=1, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        c.stop_osd(2)
        assert_cmd_ok(c.ceph(["osd", "down", "2"]), "mark osd.2 down")
        assert_cmd_ok(c.ceph(["osd", "out", "2"]), "mark osd.2 out")

        def _osd2_down_zeroed() -> bool:
            df = c.ceph_json(["osd", "df"])
            for node in df.get("nodes", []):
                if node.get("id") == 2:
                    if node.get("status") == "down" and float(node.get("reweight", 1.0)) == 0.0:
                        return True
            return False

        wait_until(_osd2_down_zeroed, timeout=30.0, interval=0.5, desc="osd.2 down+out reflected in osd df")


# ============================================================================
# Area E: Storage I/O & Local Tools Boundary Cases (5 tests)
# ============================================================================


def t2_io_rados_get_nonexistent_object(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    pool = "t2_empty_pool"
    pools = cluster.ceph_json(["osd", "pool", "ls"])
    if pool not in pools:
        assert_cmd_ok(cluster.ceph(["osd", "pool", "create", pool, "4"]), "create pool")
        cluster.wait_pgs_active_clean()
    out_file = cluster.tmp_dir / "nonexistent_obj_out.bin"
    assert_cmd_fails(
        cluster.rados(["-p", pool, "get", "does-not-exist-obj-xyz", str(out_file)]),
        "rados get nonexistent object must fail",
    )


def t2_io_rbd_info_nonexistent_image(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    pool = "t2_empty_pool"
    pools = cluster.ceph_json(["osd", "pool", "ls"])
    if pool not in pools:
        assert_cmd_ok(cluster.ceph(["osd", "pool", "create", pool, "4"]), "create pool")
        cluster.wait_pgs_active_clean()
    assert_cmd_fails(
        cluster.rbd(["info", f"{pool}/nonexistent_rbd_img_xyz"]),
        "rbd info nonexistent image must fail",
    )


def t2_io_exporter_non_get_and_bad_path(ctx: TestContext) -> None:
    cluster = ctx.get_shared_cluster("t2_shared")
    port = cluster.start_exporter()
    try:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/metrics",
            data=b"hello",
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                raise AssertionError(f"expected HTTP 405 for POST /metrics, got {resp.status}")
        except urllib.error.HTTPError as exc:
            assert_eq(exc.code, 405, "POST /metrics must return HTTP 405")

        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/no_such_endpoint", timeout=5) as resp:
                # Some minimal HTTP servers return 404 or 405; 200 is unexpected for bad path.
                assert_true(resp.status != 200, f"expected non-200 for bad path, got {resp.status}")
        except urllib.error.HTTPError as exc:
            assert_in(exc.code, (400, 404, 405), f"expected 4xx for bad path, got {exc.code}")
    finally:
        cluster.stop_exporter()


def t2_io_ceph_volume_drive_group_rejected(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="bare-ceph-t2-cv-") as td:
        res = assert_cmd_fails(
            ctx.tool_env.run_ceph_volume(["drive-group"], log_dir=Path(td)),
            "ceph-volume drive-group must be rejected",
            expected_rc=2,
        )
        assert_true(len(res.combined) > 0, "expected error message for removed drive-group")


def t2_io_ceph_volume_help_excludes_drive_group(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="bare-ceph-t2-cv-") as td:
        res = assert_cmd_ok(
            ctx.tool_env.run_ceph_volume(["--help"], log_dir=Path(td)),
            "ceph-volume --help",
        )
        assert_not_in("drive-group", res.combined, "ceph-volume --help must exclude drive-group")


# ============================================================================
# Area F: Offline Migration & purge-mgr Boundary Cases (5 tests)
# ============================================================================


def t2_mig_purge_mgr_without_confirmation_refuses(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t2_mig_noconfirm", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        seeded = c.seed_legacy_mgr_state("a")
        assert_cmd_fails(
            c.monstore_tool(["purge-mgr"]),
            "purge-mgr without --yes-i-really-mean-it must refuse",
        )
        # Verify store was NOT mutated
        for prefix in seeded["prefixes"]:
            assert_true(len(c.kvstore_list("a", prefix=prefix)) > 0, f"prefix {prefix} must remain untouched")


def t2_mig_purge_mgr_idempotent_on_clean_store(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t2_mig_idemp", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        c.stop_mon("a")
        assert_cmd_ok(
            c.monstore_tool(["purge-mgr", "--yes-i-really-mean-it"]),
            "first purge-mgr on clean store",
        )
        assert_cmd_ok(
            c.monstore_tool(["purge-mgr", "--yes-i-really-mean-it"]),
            "second purge-mgr on clean store (idempotent)",
        )
        c.start_mon("a")
        c.wait_quorum(expected_count=1)


def t2_mig_purge_mgr_dry_run_clean_store_zero(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t2_mig_dryclean", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        c.stop_mon("a")
        res = assert_cmd_ok(
            c.monstore_tool(["purge-mgr", "--dry-run"]),
            "purge-mgr --dry-run on clean store",
        )
        assert_true(
            "0" in res.combined or "no legacy" in res.combined.lower() or "clean" in res.combined.lower(),
            f"expected clean/zero report from dry-run, got: {res.combined}",
        )


def t2_mig_purge_mgr_nonexistent_store_fails(ctx: TestContext) -> None:
    p = ctx.tool_env.require_bin("ceph-monstore-tool")
    assert_cmd_fails(
        ctx.tool_env.run([str(p), "/nonexistent/bare-ceph/mon.store", "purge-mgr", "--dry-run"]),
        "purge-mgr on nonexistent store path must fail",
    )


def t2_mig_purge_mgr_preserves_non_mgr_config_key_and_admin_auth(ctx: TestContext) -> None:
    with BareCephCluster(ctx.tool_env, name="t2_mig_preserve", num_mons=1, num_osds=0, keep_tmp=ctx.keep_tmp) as c:
        c.seed_legacy_mgr_state("a", include_custom_keep_key=True)
        assert_cmd_ok(
            c.monstore_tool(["purge-mgr", "--yes-i-really-mean-it"]),
            "purge-mgr --yes-i-really-mean-it",
        )
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        val_res = assert_cmd_ok(
            c.ceph(["config-key", "get", "custom/keep_me"]),
            "non-mgr config-key custom/keep_me must survive purge-mgr",
        )
        assert_eq(val_res.stdout.strip(), "keep-value-123", "custom/keep_me value")
        auth_ls = c.ceph_json(["auth", "ls"])
        entities = [e.get("entity") for e in auth_ls.get("auth_dump", [])]
        assert_in("client.admin", entities, "client.admin must survive purge-mgr")
        assert_not_in("mgr.a", entities, "mgr.a must be purged")


# ============================================================================
# Area G: Wire/Protocol Invariants & CLI Scrub Boundaries (5 tests)
# ============================================================================


def t2_scrub_retired_msg_ids_not_reused(ctx: TestContext) -> None:
    msg_h = (ctx.repo_dir / "src" / "msg" / "Message.h").read_text(encoding="utf-8", errors="replace")
    # None of the retired 0x700..0x70b IDs should be defined as active #define MSG_* constants.
    for code in range(0x700, 0x70C):
        hex_str = f"0x{code:x}"
        pat = re.compile(rf"(?m)^\s*#\s*define\s+MSG_\w+\s+{hex_str}\b", re.IGNORECASE)
        assert_false(
            pat.search(msg_h),
            f"retired message ID {hex_str} must not be defined/reused in src/msg/Message.h",
        )


def t2_scrub_entity_type_mgr_preserved(ctx: TestContext) -> None:
    msgr_h = (ctx.repo_dir / "src" / "include" / "msgr.h").read_text(encoding="utf-8", errors="replace")
    assert_true(
        re.search(r"#\s*define\s+CEPH_ENTITY_TYPE_MGR\s+0x10\b", msgr_h),
        "CEPH_ENTITY_TYPE_MGR 0x10 must be preserved in src/include/msgr.h for wire compatibility",
    )


def t2_scrub_mpgstats_ids_preserved(ctx: TestContext) -> None:
    msg_h = (ctx.repo_dir / "src" / "msg" / "Message.h").read_text(encoding="utf-8", errors="replace")
    assert_true(
        re.search(r"#\s*define\s+MSG_PGSTATS\s+87\b", msg_h),
        "MSG_PGSTATS (87) must be preserved in src/msg/Message.h",
    )
    assert_true(
        re.search(r"#\s*define\s+MSG_PGSTATSACK\s+88\b", msg_h),
        "MSG_PGSTATSACK (88) must be preserved in src/msg/Message.h",
    )


def t2_scrub_ceph_cli_no_mgr_helpers(ctx: TestContext) -> None:
    ceph_in = (ctx.repo_dir / "src" / "ceph.in").read_text(encoding="utf-8", errors="replace")
    assert_not_in("def mgrids", ceph_in, "src/ceph.in must not define mgrids()")
    assert_not_in("cephadm", ceph_in, "src/ceph.in must not reference cephadm")
    assert_false(
        re.search(r"['\"]tell['\"].*['\"]mgr['\"]|target\s*==\s*['\"]mgr['\"]", ceph_in),
        "src/ceph.in must not contain tell mgr routing",
    )


def t2_scrub_ceph_argparse_no_flag_mgr(ctx: TestContext) -> None:
    argparse_py = (ctx.repo_dir / "src" / "pybind" / "ceph_argparse.py").read_text(
        encoding="utf-8", errors="replace"
    )
    assert_not_in("Flag.MGR", argparse_py, "ceph_argparse.py must not reference Flag.MGR")
    assert_false(
        re.search(r"(?m)^\s*MGR\s*=", argparse_py),
        "ceph_argparse.py must not define Flag.MGR enum member",
    )


# ============================================================================
# Registration
# ============================================================================


def get_tests() -> list[TestCase]:
    return [
        # Area A (5)
        TestCase("t2_bin_mon_invalid_flag", 2, "A.binaries", "ceph-mon rejects invalid CLI flag", t2_bin_mon_invalid_flag),
        TestCase("t2_bin_osd_invalid_flag", 2, "A.binaries", "ceph-osd rejects invalid CLI flag", t2_bin_osd_invalid_flag),
        TestCase("t2_bin_monstore_invalid_subcmd", 2, "A.binaries", "ceph-monstore-tool rejects invalid subcommand", t2_bin_monstore_invalid_subcmd),
        TestCase("t2_bin_exporter_invalid_flag", 2, "A.binaries", "ceph-exporter rejects invalid CLI flag", t2_bin_exporter_invalid_flag),
        TestCase("t2_bin_ceph_missing_conf", 2, "A.binaries", "ceph CLI fails cleanly with missing config path", t2_bin_ceph_missing_conf),
        # Area B (5)
        TestCase("t2_abi_service_update_before_connect_enotconn", 2, "B.librados_abi", "service_daemon_update before connect raises -ENOTCONN", t2_abi_service_update_before_connect_enotconn),
        TestCase("t2_abi_mgr_command_with_target_enotsup", 2, "B.librados_abi", "mgr_command with target returns -ENOTSUP", t2_abi_mgr_command_with_target_enotsup),
        TestCase("t2_abi_mgr_command_malformed_json_enotsup", 2, "B.librados_abi", "mgr_command with empty/malformed JSON returns -ENOTSUP", t2_abi_mgr_command_malformed_json_enotsup),
        TestCase("t2_abi_service_register_invalid_metadata", 2, "B.librados_abi", "service_daemon_register rejects non-dict metadata", t2_abi_service_register_invalid_metadata),
        TestCase("t2_abi_list_inconsistent_pg_nonexistent_pool", 2, "B.librados_abi", "rados list-inconsistent-pg fails cleanly on nonexistent pool", t2_abi_list_inconsistent_pg_nonexistent_pool),
        # Area C (5)
        TestCase("t2_cluster_mgr_dump_rejected", 2, "C.cluster_bootstrap", "ceph mgr dump rejected non-zero without crashing mon", t2_cluster_mgr_dump_rejected),
        TestCase("t2_cluster_tell_mgr_a_rejected", 2, "C.cluster_bootstrap", "ceph tell mgr.a status rejected without crashing mon", t2_cluster_tell_mgr_a_rejected),
        TestCase("t2_cluster_tell_mgr_rejected", 2, "C.cluster_bootstrap", "ceph tell mgr status rejected without crashing mon", t2_cluster_tell_mgr_rejected),
        TestCase("t2_cluster_service_status_rejected", 2, "C.cluster_bootstrap", "ceph service status rejected without crashing mon", t2_cluster_service_status_rejected),
        TestCase("t2_cluster_orch_status_rejected", 2, "C.cluster_bootstrap", "ceph orch status rejected without crashing mon", t2_cluster_orch_status_rejected),
        # Area D (6)
        TestCase("t2_pgstat_invalid_pgid_scrub_repair", 2, "D.pgstat_commands", "Invalid PG ID rejected by pg scrub/repair without crashing mon", t2_pgstat_invalid_pgid_scrub_repair),
        TestCase("t2_pgstat_nonexistent_osd_ok_to_stop_safe_to_destroy", 2, "D.pgstat_commands", "Nonexistent OSD ID handled cleanly by ok-to-stop/safe-to-destroy", t2_pgstat_nonexistent_osd_ok_to_stop_safe_to_destroy),
        TestCase("t2_pgstat_invalid_overload_reweight", 2, "D.pgstat_commands", "Overload <= 100 rejected by osd test-reweight-by-utilization", t2_pgstat_invalid_overload_reweight),
        TestCase("t2_pgstat_nonexistent_pool_stats", 2, "D.pgstat_commands", "osd pool stats rejects nonexistent pool", t2_pgstat_nonexistent_pool_stats),
        TestCase("t2_pgstat_empty_pool_stats_zero", 2, "D.pgstat_commands", "Empty pool reports zero objects and zero bytes in ceph df", t2_pgstat_empty_pool_stats_zero),
        TestCase("t2_pgstat_osd_down_out_stat_zeroing", 2, "D.pgstat_commands", "Stopping and marking OSD out updates osd df status/reweight", t2_pgstat_osd_down_out_stat_zeroing),
        # Area E (5)
        TestCase("t2_io_rados_get_nonexistent_object", 2, "E.storage_io_tools", "rados get on nonexistent object fails cleanly", t2_io_rados_get_nonexistent_object),
        TestCase("t2_io_rbd_info_nonexistent_image", 2, "E.storage_io_tools", "rbd info on nonexistent image fails cleanly", t2_io_rbd_info_nonexistent_image),
        TestCase("t2_io_exporter_non_get_and_bad_path", 2, "E.storage_io_tools", "ceph-exporter returns 405 on POST and 4xx on bad path", t2_io_exporter_non_get_and_bad_path),
        TestCase("t2_io_ceph_volume_drive_group_rejected", 2, "E.storage_io_tools", "ceph-volume drive-group rejected with exit code 2", t2_io_ceph_volume_drive_group_rejected, requires_build=False),
        TestCase("t2_io_ceph_volume_help_excludes_drive_group", 2, "E.storage_io_tools", "ceph-volume --help excludes drive-group", t2_io_ceph_volume_help_excludes_drive_group, requires_build=False),
        # Area F (5)
        TestCase("t2_mig_purge_mgr_without_confirmation_refuses", 2, "F.offline_migration", "purge-mgr without --yes-i-really-mean-it refuses without mutating store", t2_mig_purge_mgr_without_confirmation_refuses),
        TestCase("t2_mig_purge_mgr_idempotent_on_clean_store", 2, "F.offline_migration", "purge-mgr --yes-i-really-mean-it is idempotent on clean store", t2_mig_purge_mgr_idempotent_on_clean_store),
        TestCase("t2_mig_purge_mgr_dry_run_clean_store_zero", 2, "F.offline_migration", "purge-mgr --dry-run on clean store reports zero legacy items", t2_mig_purge_mgr_dry_run_clean_store_zero),
        TestCase("t2_mig_purge_mgr_nonexistent_store_fails", 2, "F.offline_migration", "purge-mgr on nonexistent store path fails cleanly", t2_mig_purge_mgr_nonexistent_store_fails),
        TestCase("t2_mig_purge_mgr_preserves_non_mgr_config_key_and_admin_auth", 2, "F.offline_migration", "purge-mgr preserves non-mgr config-key and client.admin auth", t2_mig_purge_mgr_preserves_non_mgr_config_key_and_admin_auth),
        # Area G (5)
        TestCase("t2_scrub_retired_msg_ids_not_reused", 2, "G.repo_scrub", "Retired message IDs 0x700..0x70b are not reused in Message.h", t2_scrub_retired_msg_ids_not_reused, requires_build=False),
        TestCase("t2_scrub_entity_type_mgr_preserved", 2, "G.repo_scrub", "CEPH_ENTITY_TYPE_MGR (0x10) preserved in src/include/msgr.h", t2_scrub_entity_type_mgr_preserved, requires_build=False),
        TestCase("t2_scrub_mpgstats_ids_preserved", 2, "G.repo_scrub", "MSG_PGSTATS (87) and MSG_PGSTATSACK (88) preserved in Message.h", t2_scrub_mpgstats_ids_preserved, requires_build=False),
        TestCase("t2_scrub_ceph_cli_no_mgr_helpers", 2, "G.repo_scrub", "src/ceph.in has no mgrids, tell mgr, or cephadm", t2_scrub_ceph_cli_no_mgr_helpers, requires_build=False),
        TestCase("t2_scrub_ceph_argparse_no_flag_mgr", 2, "G.repo_scrub", "src/pybind/ceph_argparse.py has no Flag.MGR", t2_scrub_ceph_argparse_no_flag_mgr, requires_build=False),
    ]
