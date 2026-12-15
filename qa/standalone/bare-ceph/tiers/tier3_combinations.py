"""Tier 3: Cross-Feature Combinations / Pairwise E2E tests (7 tests)."""

from __future__ import annotations

import hashlib
import os
import re
import urllib.request

from lib.assertions import (
    TestCase,
    assert_cmd_ok,
    assert_eq,
    assert_false,
    assert_ge,
    assert_gt,
    assert_in,
    assert_not_in,
    assert_true,
    parse_json,
    unwrap_pgmap_json,
    wait_until,
)
from lib.cluster import BareCephCluster, TestContext, assert_no_ceph_mgr_running


def t3_osd_down_up_health_recovery(ctx: TestContext) -> None:
    """OSD stop -> PGStatMonitor/OSDMonitor reports OSD_DOWN -> OSD restart -> active+clean recovery."""
    with BareCephCluster(ctx.tool_env, name="t3_osd_recov", num_mons=1, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        pool = "t3_recov_pool"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", pool, "8"]), "create pool")
        c.wait_pgs_active_clean()
        data_file = c.tmp_dir / "recov_obj.bin"
        data_file.write_bytes(os.urandom(64 * 1024))
        assert_cmd_ok(c.rados(["-p", pool, "put", "recov_key", str(data_file)]), "put object")

        # Stop osd.2 and mark down
        c.stop_osd(2)
        c.ceph(["osd", "down", "2"])

        def _sees_osd_down() -> bool:
            health = c.ceph_json(["health", "detail"])
            checks = health.get("checks", {})
            return "OSD_DOWN" in checks or health.get("status") != "HEALTH_OK"

        wait_until(_sees_osd_down, timeout=30.0, interval=0.5, desc="OSD_DOWN health check")

        # Restart osd.2 and wait for recovery
        c.start_osd(2)
        c.wait_osds_up(expected_count=3)
        c.wait_pgs_active_clean(timeout=60.0)

        def _osd_down_cleared() -> bool:
            health = c.ceph_json(["health", "detail"])
            return "OSD_DOWN" not in health.get("checks", {})

        wait_until(_osd_down_cleared, timeout=30.0, interval=0.5, desc="OSD_DOWN cleared")
        assert_no_ceph_mgr_running()


def t3_rados_io_df_consistency(ctx: TestContext) -> None:
    """RADOS object writes/deletes accurately reflected in PGStatMonitor `ceph df` and `osd pool stats`."""
    with BareCephCluster(ctx.tool_env, name="t3_io_df", num_mons=1, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        pool = "t3_df_pool"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", pool, "8"]), "create pool")
        c.wait_pgs_active_clean()

        payload_file = c.tmp_dir / "payload_64k.bin"
        payload_file.write_bytes(os.urandom(64 * 1024))
        num_objs = 10
        for i in range(num_objs):
            assert_cmd_ok(c.rados(["-p", pool, "put", f"obj_{i}", str(payload_file)]), f"put obj_{i}")

        def _df_shows_objs() -> bool:
            c.flush_pg_stats()
            df = c.ceph_json(["df"])
            for p in df.get("pools", []):
                if p.get("name") == pool:
                    st = p.get("stats", {})
                    if st.get("objects", 0) == num_objs and st.get("bytes_used", 0) > 0:
                        return True
            return False

        wait_until(_df_shows_objs, timeout=45.0, interval=1.0, desc="ceph df reflects 10 objects")

        pool_stats = c.ceph_json(["osd", "pool", "stats"])
        assert_true(isinstance(pool_stats, list), "osd pool stats JSON list")
        assert_in(pool, [p.get("pool_name") for p in pool_stats], "pool in osd pool stats")

        for i in range(num_objs):
            assert_cmd_ok(c.rados(["-p", pool, "rm", f"obj_{i}"]), f"rm obj_{i}")

        def _df_shows_zero() -> bool:
            c.flush_pg_stats()
            df = c.ceph_json(["df"])
            for p in df.get("pools", []):
                if p.get("name") == pool:
                    return p.get("stats", {}).get("objects", -1) == 0
            return False

        wait_until(_df_shows_zero, timeout=45.0, interval=1.0, desc="ceph df drops back to 0 objects")


def t3_mon_failover_pgmap_rebuild(ctx: TestContext) -> None:
    """3-mon quorum leader failover: digest stays available & new leader rebuilds PGMap from OSD MPGStats."""
    with BareCephCluster(ctx.tool_env, name="t3_failover", num_mons=3, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        pool = "t3_failover_pool"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", pool, "8"]), "create pool")
        c.wait_pgs_active_clean()

        old_leader = c.get_mon_leader()
        c.stop_mon(old_leader)

        # Surviving 2-mon quorum elects a new leader
        def _new_leader_elected() -> str:
            qs = c.ceph_json(["quorum_status"])
            leader = qs.get("quorum_leader_name", "")
            if len(qs.get("quorum_names", [])) >= 2 and leader and leader != old_leader:
                return str(leader)
            return ""

        new_leader = wait_until(_new_leader_elected, timeout=45.0, interval=0.5, desc="new mon leader election")
        assert_true(new_leader != old_leader, "new leader must differ from stopped leader")

        # Digest-backed commands remain available immediately
        status = c.ceph_json(["-s"])
        assert_in("pgmap", status, "ceph -s pgmap during failover")
        df = c.ceph_json(["df"])
        assert_in("stats", df, "ceph df during failover")

        # Wait for new leader to rebuild full in-memory PGMap from OSD MPGStats
        def _pgmap_rebuilt() -> bool:
            c.flush_pg_stats()
            raw = c.ceph_json(["pg", "dump"])
            pgmap = unwrap_pgmap_json(raw)
            return len(pgmap.get("pg_stats", [])) >= 8 and len(pgmap.get("osd_stats", [])) >= 3

        wait_until(_pgmap_rebuilt, timeout=45.0, interval=1.0, desc="new leader PGMap rebuild")

        # Bring old leader back and verify 3/3 quorum
        c.start_mon(old_leader)
        c.wait_quorum(expected_count=3, timeout=45.0)
        assert_no_ceph_mgr_running()


def t3_legacy_boot_io_rollback_purge(ctx: TestContext) -> None:
    """Offline legacy store boot -> live RADOS I/O -> verify legacy untouched -> purge-mgr -> clean reboot + data intact."""
    with BareCephCluster(ctx.tool_env, name="t3_mig_io", num_mons=1, num_osds=2, keep_tmp=ctx.keep_tmp) as c:
        seeded = c.seed_legacy_mgr_state("a", include_custom_keep_key=True)
        log_path = c.logs_dir / "mon.a.log"
        if log_path.exists():
            log_path.write_text("", encoding="utf-8")

        # Boot in trial mode
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        c.wait_osds_up(expected_count=2)
        assert_true("mgr" in c.get_mon_log("a").lower(), "expected legacy mgr warning in mon.a.log")

        # Perform live RADOS I/O during trial
        pool = "t3_trial_pool"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", pool, "4"]), "create trial pool")
        c.wait_pgs_active_clean()
        payload = os.urandom(32 * 1024)
        expected_sha = hashlib.sha256(payload).hexdigest()
        in_f = c.tmp_dir / "trial_in.bin"
        out_f = c.tmp_dir / "trial_out.bin"
        in_f.write_bytes(payload)
        assert_cmd_ok(c.rados(["-p", pool, "put", "trial_obj", str(in_f)]), "put trial_obj")

        # Stop mon and verify legacy keys STILL untouched (rollback-ready!)
        c.stop_mon("a")
        for prefix in seeded["prefixes"]:
            assert_gt(len(c.kvstore_list("a", prefix=prefix)), 0, f"prefix {prefix} must survive trial I/O")

        # Permanently purge legacy state
        assert_cmd_ok(c.monstore_tool(["purge-mgr", "--yes-i-really-mean-it"]), "purge-mgr")
        log_path.write_text("", encoding="utf-8")

        # Reboot clean and verify zero warning + RADOS data intact
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        c.wait_osds_up(expected_count=2)
        assert_not_in("purge-mgr", c.get_mon_log("a").lower(), "no legacy warning after purge")
        assert_cmd_ok(c.rados(["-p", pool, "get", "trial_obj", str(out_f)]), "get trial_obj after purge")
        assert_eq(hashlib.sha256(out_f.read_bytes()).hexdigest(), expected_sha, "RADOS data intact after purge")


def t3_ec_pool_pgstat_scrub(ctx: TestContext) -> None:
    """EC pool (k=2, m=1) on 3 OSDs + RADOS I/O + PGStatMonitor df/ls/scrub/list-inconsistent-pg."""
    with BareCephCluster(ctx.tool_env, name="t3_ec_pool", num_mons=1, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        assert_cmd_ok(
            c.ceph([
                "osd", "erasure-code-profile", "set", "t3_ec21",
                "k=2", "m=1", "crush-failure-domain=osd",
            ]),
            "set EC profile k=2 m=1",
        )
        pool = "t3_ec_data"
        assert_cmd_ok(
            c.ceph(["osd", "pool", "create", pool, "8", "8", "erasure", "t3_ec21"]),
            "create EC pool",
        )
        c.wait_pgs_active_clean()

        payload = os.urandom(64 * 1024)
        expected_sha = hashlib.sha256(payload).hexdigest()
        in_f = c.tmp_dir / "ec_in.bin"
        out_f = c.tmp_dir / "ec_out.bin"
        in_f.write_bytes(payload)
        assert_cmd_ok(c.rados(["-p", pool, "put", "ec_obj", str(in_f)]), "EC rados put")
        assert_cmd_ok(c.rados(["-p", pool, "get", "ec_obj", str(out_f)]), "EC rados get")
        assert_eq(hashlib.sha256(out_f.read_bytes()).hexdigest(), expected_sha, "EC SHA-256 match")

        c.flush_pg_stats()
        df = c.ceph_json(["df"])
        assert_in(pool, [p.get("name") for p in df.get("pools", [])], "EC pool in ceph df")

        pg_ls = c.ceph_json(["pg", "ls-by-pool", pool])
        pgs = pg_ls.get("pg_stats", pg_ls) if isinstance(pg_ls, dict) else pg_ls
        assert_ge(len(pgs), 8, "EC pool PGs in pg ls-by-pool")
        assert_cmd_ok(c.ceph(["pg", "scrub", pgs[0]["pgid"]]), "scrub EC PG")

        inc = assert_cmd_ok(c.rados(["list-inconsistent-pg", pool]), "EC list-inconsistent-pg")
        assert_eq(parse_json(inc.stdout, "EC list-inconsistent-pg"), [], "zero inconsistent EC PGs")


def t3_exporter_live_workload_metrics(ctx: TestContext) -> None:
    """RADOS I/O workload paired with ceph-exporter Prometheus scraping shows live mon/osd metrics and zero mgr."""
    with BareCephCluster(ctx.tool_env, name="t3_exporter", num_mons=1, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        pool = "t3_exp_pool"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", pool, "8"]), "create pool")
        c.wait_pgs_active_clean()
        port = c.start_exporter()
        try:
            f = c.tmp_dir / "exp_obj.bin"
            f.write_bytes(os.urandom(32 * 1024))
            for i in range(5):
                assert_cmd_ok(c.rados(["-p", pool, "put", f"exp_{i}", str(f)]), f"put exp_{i}")

            def _has_live_counters() -> str:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as resp:
                    body = resp.read().decode("utf-8", errors="replace")
                if 'ceph_daemon="osd.0"' in body and 'ceph_daemon="mon.a"' in body:
                    return body
                return ""

            body = wait_until(_has_live_counters, timeout=20.0, interval=0.5, desc="exporter mon+osd metrics")
            assert_in("ceph_daemon_socket_up", body)
            assert_not_in('ceph_daemon="mgr.', body, "no mgr daemon metrics")
            assert_not_in("ceph_mgr_", body, "no ceph_mgr_* metrics")
        finally:
            c.stop_exporter()


def t3_scrub_packaging_and_cli_consistency(ctx: TestContext) -> None:
    """Cross-check CLI, vstart.sh, systemd, debian, RPM spec, and SELinux for zero mgr/cephadm/crash leftovers."""
    repo = ctx.repo_dir
    checks = [
        (repo / "src" / "ceph.in", ["def mgrids", "cephadm"]),
        (repo / "src" / "vstart.sh", ["ceph-mgr", "[mgr]"]),
        (repo / "systemd" / "CMakeLists.txt", ["ceph-mgr", "ceph-crash"]),
        (repo / "systemd" / "50-ceph.preset", ["ceph-mgr", "ceph-crash"]),
        (repo / "debian" / "control", ["Package: ceph-mgr", "Package: cephadm", "Package: ceph-crash", "Package: ceph-node-proxy"]),
        (repo / "selinux" / "ceph.fc", ["/usr/bin/ceph-mgr"]),
    ]
    for fpath, forbidden_tokens in checks:
        assert_true(fpath.is_file(), f"expected file missing: {fpath}")
        text = fpath.read_text(encoding="utf-8", errors="replace")
        for tok in forbidden_tokens:
            assert_not_in(tok, text, f"{fpath.relative_to(repo)} must not contain {tok!r}")

    spec = (repo / "ceph.spec.in").read_text(encoding="utf-8", errors="replace")
    assert_false(re.search(r"(?m)^%package\s+(mgr|cephadm|-n\s+cephadm|node-proxy)\b", spec),
                 "ceph.spec.in must not define mgr/cephadm/node-proxy subpackages")


def get_tests() -> list[TestCase]:
    return [
        TestCase("t3_osd_down_up_health_recovery", 3, "C+D.osd_health", "OSD stop -> OSD_DOWN health -> OSD restart -> active+clean recovery", t3_osd_down_up_health_recovery),
        TestCase("t3_rados_io_df_consistency", 3, "D+E.io_df", "RADOS writes/deletes match PGStatMonitor ceph df and osd pool stats", t3_rados_io_df_consistency),
        TestCase("t3_mon_failover_pgmap_rebuild", 3, "C+D.mon_failover", "3-mon leader failover keeps digest up and rebuilds PGMap from OSD MPGStats", t3_mon_failover_pgmap_rebuild),
        TestCase("t3_legacy_boot_io_rollback_purge", 3, "E+F.mig_io", "Legacy store boot -> live RADOS I/O -> legacy untouched -> purge-mgr -> clean reboot", t3_legacy_boot_io_rollback_purge),
        TestCase("t3_ec_pool_pgstat_scrub", 3, "D+E.ec_pgstat", "EC pool k=2 m=1 I/O + PGStatMonitor df/ls/scrub/list-inconsistent-pg", t3_ec_pool_pgstat_scrub),
        TestCase("t3_exporter_live_workload_metrics", 3, "E.exporter_io", "Live RADOS workload + ceph-exporter scrape with mon/osd metrics and zero mgr", t3_exporter_live_workload_metrics),
        TestCase("t3_scrub_packaging_and_cli_consistency", 3, "G.scrub_cross", "Cross-file consistency across CLI, vstart, systemd, debian, RPM spec, SELinux", t3_scrub_packaging_and_cli_consistency, requires_build=False),
    ]
