"""Tier 4: Real-World Application Scenarios / E2E Workloads (5 workloads)."""

from __future__ import annotations

import errno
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
    assert_json_has_keys,
    assert_json_lacks_keys,
    assert_not_in,
    assert_true,
    parse_json,
    unwrap_pgmap_json,
    wait_until,
)
from lib.cluster import BareCephCluster, TestContext, assert_no_ceph_mgr_running


def t4_baremetal_sysadmin_lifecycle(ctx: TestContext) -> None:
    """Workload 1: Full bare-metal sysadmin lifecycle on 3-mon + 3-osd mgr-less cluster."""
    with BareCephCluster(ctx.tool_env, name="t4_sysadmin", num_mons=3, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        assert_no_ceph_mgr_running()

        # 1. Create replicated pool + EC pool (k=2, m=1)
        rep_pool = "prod_rbd"
        ec_pool = "prod_ec"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", rep_pool, "8"]), "create replicated pool")
        assert_cmd_ok(
            c.ceph(["osd", "erasure-code-profile", "set", "ec21", "k=2", "m=1", "crush-failure-domain=osd"]),
            "create ec21 profile",
        )
        assert_cmd_ok(
            c.ceph(["osd", "pool", "create", ec_pool, "8", "8", "erasure", "ec21"]),
            "create EC pool",
        )
        c.wait_pgs_active_clean()

        # 2. RADOS workload on EC pool + RBD workload on replicated pool
        payload = os.urandom(64 * 1024)
        sha = hashlib.sha256(payload).hexdigest()
        in_f = c.tmp_dir / "sysadmin_in.bin"
        out_f = c.tmp_dir / "sysadmin_out.bin"
        in_f.write_bytes(payload)
        assert_cmd_ok(c.rados(["-p", ec_pool, "put", "archive_01", str(in_f)]), "rados put EC")
        assert_cmd_ok(c.rados(["-p", ec_pool, "get", "archive_01", str(out_f)]), "rados get EC")
        assert_eq(hashlib.sha256(out_f.read_bytes()).hexdigest(), sha, "EC object integrity")

        assert_cmd_ok(c.rbd(["pool", "init", rep_pool]), "rbd pool init")
        img = f"{rep_pool}/vm_disk0"
        assert_cmd_ok(c.rbd(["create", "--size", "16M", img]), "rbd create")
        assert_cmd_ok(c.rbd(["bench", "--io-type", "write", "--io-total", "4M", img], timeout=60.0), "rbd bench")

        # 3. Scrub a PG via PGStatMonitor
        pg_ls = c.ceph_json(["pg", "ls-by-pool", rep_pool])
        pgs = pg_ls.get("pg_stats", pg_ls) if isinstance(pg_ls, dict) else pg_ls
        assert_cmd_ok(c.ceph(["pg", "scrub", pgs[0]["pgid"]]), "scrub PG")

        # 4. Planned OSD maintenance: ok-to-stop -> stop -> verify degraded/OSD_DOWN -> restart -> recover
        ok_res = assert_cmd_ok(c.ceph(["osd", "ok-to-stop", "2"], json_out=True), "osd ok-to-stop 2")
        assert_json_has_keys(parse_json(ok_res.stdout, "ok-to-stop"), ["ok_to_stop"], "ok-to-stop")
        c.stop_osd(2)
        c.ceph(["osd", "down", "2"])

        def _osd_down_seen() -> bool:
            h = c.ceph_json(["health", "detail"])
            return "OSD_DOWN" in h.get("checks", {})

        wait_until(_osd_down_seen, timeout=30.0, interval=0.5, desc="OSD_DOWN during maintenance")
        c.start_osd(2)
        c.wait_osds_up(expected_count=3)
        c.wait_pgs_active_clean(timeout=60.0)

        # 5. Prometheus scrape via ceph-exporter
        port = c.start_exporter()
        try:
            def _scrape() -> str:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as resp:
                    body = resp.read().decode("utf-8", errors="replace")
                return body if "ceph_daemon_socket_up" in body else ""

            metrics = wait_until(_scrape, timeout=20.0, interval=0.5, desc="exporter metrics")
            assert_not_in('ceph_daemon="mgr.', metrics)
        finally:
            c.stop_exporter()

        # 6. Final observability verification
        st = c.ceph_json(["-s"])
        assert_json_lacks_keys(st, ["mgrmap", "servicemap"], "ceph -s")
        df = c.ceph_json(["df"])
        assert_ge(len(df.get("pools", [])), 2, "ceph df pools")
        osd_df = c.ceph_json(["osd", "df"])
        assert_eq(len(osd_df.get("nodes", [])), 3, "ceph osd df nodes")
        assert_no_ceph_mgr_running()


def t4_upstream_migration_trial_and_cutover(ctx: TestContext) -> None:
    """Workload 2: Full upstream Ceph -> bare-ceph trial, rollback verification, and permanent cutover."""
    with BareCephCluster(ctx.tool_env, name="t4_migration", num_mons=1, num_osds=2, keep_tmp=ctx.keep_tmp) as c:
        # 1. Seed legacy upstream mgr/cephadm state + non-mgr custom config-key
        seeded = c.seed_legacy_mgr_state("a", include_custom_keep_key=True)
        log_path = c.logs_dir / "mon.a.log"
        if log_path.exists():
            log_path.write_text("", encoding="utf-8")

        # 2. Boot bare-ceph in reversible trial mode
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        c.wait_osds_up(expected_count=2)
        log_trial = c.get_mon_log("a").lower()
        assert_true(
            "legacy" in log_trial and ("mgr" in log_trial or "purge-mgr" in log_trial),
            "trial boot must warn about legacy mgr state",
        )

        # 3. Run real RADOS I/O during trial
        pool = "migration_data"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", pool, "4"]), "create pool")
        c.wait_pgs_active_clean()
        payload = os.urandom(64 * 1024)
        sha = hashlib.sha256(payload).hexdigest()
        in_f = c.tmp_dir / "mig_in.bin"
        out_f = c.tmp_dir / "mig_out.bin"
        in_f.write_bytes(payload)
        assert_cmd_ok(c.rados(["-p", pool, "put", "customer_record", str(in_f)]), "put customer_record")

        # 4. Stop mon and verify ALL legacy state still intact (rollback-safe)
        c.stop_mon("a")
        for prefix in seeded["prefixes"]:
            assert_gt(len(c.kvstore_list("a", prefix=prefix)), 0, f"legacy prefix {prefix} must stay intact")
        ck_keys = {k for _p, k in c.kvstore_list("a", prefix="mon_config_key")}
        for ck in seeded["config_keys"]:
            assert_in(ck, ck_keys, f"legacy config-key {ck} must stay intact")

        # 5. Dry-run purge-mgr (must not mutate)
        assert_cmd_ok(c.monstore_tool(["purge-mgr", "--dry-run"]), "purge-mgr --dry-run")
        for prefix in seeded["prefixes"]:
            assert_gt(len(c.kvstore_list("a", prefix=prefix)), 0, f"dry-run must not remove {prefix}")

        # 6. Permanent cutover via purge-mgr --yes-i-really-mean-it
        assert_cmd_ok(c.monstore_tool(["purge-mgr", "--yes-i-really-mean-it"]), "purge-mgr cutover")
        for prefix in seeded["prefixes"]:
            assert_eq(c.kvstore_list("a", prefix=prefix), [], f"{prefix} must be empty after purge")

        # 7. Clean reboot: zero warning, legacy auth gone, custom config-key + RADOS data intact
        log_path.write_text("", encoding="utf-8")
        c.start_mon("a")
        c.wait_quorum(expected_count=1)
        c.wait_osds_up(expected_count=2)
        assert_not_in("purge-mgr", c.get_mon_log("a").lower(), "no legacy warning after cutover")

        auth_ls = c.ceph_json(["auth", "ls"])
        entities = [e.get("entity") for e in auth_ls.get("auth_dump", [])]
        assert_not_in("mgr.a", entities, "mgr.a removed after cutover")
        assert_in("client.admin", entities, "client.admin preserved after cutover")

        ck_val = assert_cmd_ok(c.ceph(["config-key", "get", "custom/keep_me"]), "get custom/keep_me")
        assert_eq(ck_val.stdout.strip(), "keep-value-123", "custom/keep_me preserved")

        assert_cmd_ok(c.rados(["-p", pool, "get", "customer_record", str(out_f)]), "get customer_record")
        assert_eq(hashlib.sha256(out_f.read_bytes()).hexdigest(), sha, "RADOS data preserved across cutover")


def t4_repo_packaging_audit_workload(ctx: TestContext) -> None:
    """Workload 3: Downstream distro maintainer audit of full repo, packaging, systemd, SELinux, docs, CI, and wire IDs."""
    repo = ctx.repo_dir

    # 1. Deleted trees & files absent
    must_be_absent = [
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
        "src/common/options/mgr.yaml.in",
        "systemd/ceph-mgr@.service.in",
        "systemd/ceph-mgr.target",
        "systemd/ceph-crash.service.in",
        "doc/mgr",
        "doc/cephadm",
        "doc/man/8/cephadm.rst",
    ]
    leftovers = [p for p in must_be_absent if (repo / p).exists()]
    assert_eq(leftovers, [], f"audit found undeleted upstream paths: {leftovers}")

    # 2. Debian packaging & RPM spec clean
    deb_dir = repo / "debian"
    bad_deb_files = [
        p.name for p in deb_dir.iterdir()
        if any(tok in p.name for tok in ("ceph-mgr", "cephadm", "ceph-crash", "ceph-node-proxy"))
    ]
    assert_eq(bad_deb_files, [], f"audit found leftover debian/ files: {bad_deb_files}")

    deb_ctrl = (deb_dir / "control").read_text(encoding="utf-8", errors="replace")
    for pkg in ("Package: ceph-mgr", "Package: cephadm", "Package: ceph-crash", "Package: ceph-node-proxy"):
        assert_not_in(pkg, deb_ctrl, f"debian/control still defines {pkg}")

    spec = (repo / "ceph.spec.in").read_text(encoding="utf-8", errors="replace")
    assert_false(
        re.search(r"(?m)^%package\s+(mgr|cephadm|-n\s+cephadm|node-proxy)\b", spec),
        "ceph.spec.in still defines mgr/cephadm/node-proxy package",
    )

    # 3. systemd, SELinux, CLI, vstart clean
    for rel, bad_toks in [
        ("systemd/CMakeLists.txt", ["ceph-mgr", "ceph-crash"]),
        ("systemd/50-ceph.preset", ["ceph-mgr", "ceph-crash"]),
        ("selinux/ceph.fc", ["/usr/bin/ceph-mgr"]),
        ("src/ceph.in", ["def mgrids", "cephadm"]),
        ("src/pybind/ceph_argparse.py", ["Flag.MGR"]),
        ("src/vstart.sh", ["ceph-mgr", "[mgr]"]),
    ]:
        txt = (repo / rel).read_text(encoding="utf-8", errors="replace")
        for tok in bad_toks:
            assert_not_in(tok, txt, f"{rel} still contains {tok!r}")

    # 4. Wire compatibility invariants preserved
    msgr_h = (repo / "src" / "include" / "msgr.h").read_text(encoding="utf-8", errors="replace")
    assert_true(re.search(r"#\s*define\s+CEPH_ENTITY_TYPE_MGR\s+0x10\b", msgr_h), "CEPH_ENTITY_TYPE_MGR preserved")
    msg_h = (repo / "src" / "msg" / "Message.h").read_text(encoding="utf-8", errors="replace")
    assert_true(re.search(r"#\s*define\s+MSG_PGSTATS\s+87\b", msg_h), "MSG_PGSTATS preserved")
    assert_true(re.search(r"#\s*define\s+MSG_PGSTATSACK\s+88\b", msg_h), "MSG_PGSTATSACK preserved")
    for code in range(0x700, 0x70C):
        assert_false(
            re.search(rf"(?m)^\s*#\s*define\s+MSG_\w+\s+0x{code:x}\b", msg_h, re.IGNORECASE),
            f"retired 0x{code:x} reused in Message.h",
        )


def t4_librados_client_compat_workload(ctx: TestContext) -> None:
    """Workload 4: Upstream librados client compatibility workload over real librados.so."""
    with BareCephCluster(ctx.tool_env, name="t4_librados", num_mons=1, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        pool = "compat_pool"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", pool, "8"]), "create compat_pool")
        c.wait_pgs_active_clean()

        code = (
            "import errno, hashlib, json, os, rados\n"
            f"with rados.Rados(conffile={str(c.conf_path)!r}) as cluster:\n"
            "    # 1. Service daemon register/update are clean no-ops\n"
            "    cluster.service_daemon_register('rgw', 'compat-gw', {'version': '22.0.0'})\n"
            "    cluster.service_daemon_update({'requests': '42'})\n"
            "    # 2. mgr_command returns -ENOTSUP\n"
            "    ret, _out, outs = cluster.mgr_command('{\"prefix\": \"status\"}', b'')\n"
            "    assert ret == -errno.ENOTSUP, f'expected -ENOTSUP, got {ret} ({outs})'\n"
            "    # 3. mon_command status and df work directly via PGStatMonitor\n"
            "    ret, out, outs = cluster.mon_command('{\"prefix\": \"status\", \"format\": \"json\"}', b'')\n"
            "    assert ret == 0, f'mon_command status failed: {ret} {outs}'\n"
            "    st = json.loads(out.decode('utf-8'))\n"
            "    assert 'pgmap' in st and 'mgrmap' not in st\n"
            "    ret, out, outs = cluster.mon_command('{\"prefix\": \"df\", \"format\": \"json\"}', b'')\n"
            "    assert ret == 0, f'mon_command df failed: {ret} {outs}'\n"
            "    # 4. Full object I/O via ioctx\n"
            f"    with cluster.open_ioctx({pool!r}) as ioctx:\n"
            "        data = os.urandom(32768)\n"
            "        ioctx.write_full('compat_obj', data)\n"
            "        size, _mtime = ioctx.stat('compat_obj')\n"
            "        assert size == len(data), f'size mismatch: {size} != {len(data)}'\n"
            "        read_back = ioctx.read('compat_obj', len(data))\n"
            "        assert hashlib.sha256(read_back).digest() == hashlib.sha256(data).digest()\n"
            "        ioctx.remove_object('compat_obj')\n"
            "print('LIBRADOS_COMPAT_OK')\n"
        )
        res = assert_cmd_ok(ctx.tool_env.run_python_rados(code), "librados compat workload")
        assert_in("LIBRADOS_COMPAT_OK", res.stdout)

        # 5. Also verify rados CLI list-inconsistent-pg routes through mon_command
        inc = assert_cmd_ok(c.rados(["list-inconsistent-pg", pool]), "rados list-inconsistent-pg")
        assert_eq(parse_json(inc.stdout, "list-inconsistent-pg"), [], "zero inconsistent PGs")


def t4_multi_mon_quorum_failover_and_reweight_workload(ctx: TestContext) -> None:
    """Workload 5: 3-mon + 3-osd failover under active RADOS/RBD load, PGMap rebuild, and reweight check."""
    with BareCephCluster(ctx.tool_env, name="t4_failover", num_mons=3, num_osds=3, keep_tmp=ctx.keep_tmp) as c:
        pool = "ha_workload"
        assert_cmd_ok(c.ceph(["osd", "pool", "create", pool, "8"]), "create ha_workload pool")
        c.wait_pgs_active_clean()
        assert_cmd_ok(c.rbd(["pool", "init", pool]), "rbd pool init")
        img = f"{pool}/ha_vol"
        assert_cmd_ok(c.rbd(["create", "--size", "16M", img]), "rbd create")
        assert_cmd_ok(c.rbd(["bench", "--io-type", "write", "--io-total", "4M", img], timeout=60.0), "rbd bench")

        # Write RADOS objects
        obj_file = c.tmp_dir / "ha_obj.bin"
        obj_file.write_bytes(os.urandom(32 * 1024))
        for i in range(4):
            assert_cmd_ok(c.rados(["-p", pool, "put", f"ha_{i}", str(obj_file)]), f"put ha_{i}")

        # Kill current mon leader
        old_leader = c.get_mon_leader()
        c.stop_mon(old_leader)

        # Wait for new leader election
        def _elected() -> str:
            qs = c.ceph_json(["quorum_status"])
            ldr = qs.get("quorum_leader_name", "")
            if len(qs.get("quorum_names", [])) >= 2 and ldr and ldr != old_leader:
                return str(ldr)
            return ""

        new_leader = wait_until(_elected, timeout=45.0, interval=0.5, desc="new mon leader")
        assert_true(new_leader != old_leader)

        # Digest-backed commands stay up immediately
        st = c.ceph_json(["-s"])
        assert_json_has_keys(st, ["pgmap"], "ceph -s during failover")
        assert_json_lacks_keys(st, ["mgrmap"], "ceph -s lacks mgrmap")
        df = c.ceph_json(["df"])
        assert_in(pool, [p.get("name") for p in df.get("pools", [])], "ceph df has pool during failover")

        # Wait for new leader PGMap rebuild from OSD MPGStats
        def _rebuilt() -> bool:
            c.flush_pg_stats()
            pgmap = unwrap_pgmap_json(c.ceph_json(["pg", "dump"]))
            return len(pgmap.get("pg_stats", [])) >= 8 and len(pgmap.get("osd_stats", [])) >= 3

        wait_until(_rebuilt, timeout=45.0, interval=1.0, desc="PGMap rebuild on new leader")

        # Verify full PGMap commands + reweight on new leader
        osd_df = c.ceph_json(["osd", "df"])
        assert_eq(len(osd_df.get("nodes", [])), 3, "osd df nodes on new leader")
        osd_perf = c.ceph_json(["osd", "perf"])
        assert_true("osd_perf_infos" in osd_perf or "osdstats" in osd_perf, "osd perf on new leader")
        c.ceph(["config", "set", "mon", "mon_reweight_min_bytes_per_osd", "1"])
        c.ceph(["config", "set", "mon", "mon_reweight_min_pgs_per_osd", "1"])
        rw_res = c.ceph(["osd", "test-reweight-by-utilization", "120"], json_out=True)
        assert_true(
            rw_res.rc == 0 or "no change" in rw_res.combined.lower() or "average" in rw_res.combined.lower(),
            f"reweight on new leader failed (rc={rw_res.rc}): {rw_res.combined}",
        )

        # Restore old mon leader and verify full 3/3 quorum & healthy state
        c.start_mon(old_leader)
        c.wait_quorum(expected_count=3, timeout=45.0)

        def _mon_down_cleared() -> bool:
            h = c.ceph_json(["health", "detail"])
            return "MON_DOWN" not in h.get("checks", {})

        wait_until(_mon_down_cleared, timeout=30.0, interval=0.5, desc="MON_DOWN cleared")
        assert_no_ceph_mgr_running()


def get_tests() -> list[TestCase]:
    return [
        TestCase("t4_baremetal_sysadmin_lifecycle", 4, "W1.sysadmin", "Full 3-mon/3-osd bare-metal sysadmin lifecycle (RADOS, RBD, EC, scrub, OSD maint, exporter)", t4_baremetal_sysadmin_lifecycle),
        TestCase("t4_upstream_migration_trial_and_cutover", 4, "W2.migration", "Full upstream Ceph -> bare-ceph reversible trial, rollback check, and purge-mgr cutover", t4_upstream_migration_trial_and_cutover),
        TestCase("t4_repo_packaging_audit_workload", 4, "W3.audit", "Downstream distro maintainer audit of repo, packaging, systemd, SELinux, docs, CI, wire IDs", t4_repo_packaging_audit_workload, requires_build=False),
        TestCase("t4_librados_client_compat_workload", 4, "W4.librados", "Upstream librados client compatibility (service_daemon no-ops, mgr_command -ENOTSUP, mon_command, I/O)", t4_librados_client_compat_workload),
        TestCase("t4_multi_mon_quorum_failover_and_reweight_workload", 4, "W5.failover", "3-mon/3-osd failover under RADOS/RBD load, PGMap rebuild from MPGStats, and reweight check", t4_multi_mon_quorum_failover_and_reweight_workload),
    ]
