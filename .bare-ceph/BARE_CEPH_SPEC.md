# `bare-ceph` Architectural Specification & Invariants

`bare-ceph` is a hard fork of upstream Ceph (`ceph/ceph`) for system administrators who want to build, operate, and maintain bare-metal Ceph storage clusters from first principles — without `ceph-mgr`, `cephadm`, embedded Python management daemons, container orchestration, or automated root SSH lateral-movement machinery.

This document is the canonical reference of `bare-ceph`'s design invariants for human contributors, automated sync tools, and future LLM conflict-resolution passes.

---

## 1. Guiding Principle

> If a component involves containers, cluster orchestration, background management automation, telemetry phone-home, or automated remote execution (e.g. root SSH lateral movement between nodes), rip it out without breaking core Ceph storage functionality.

---

## 2. Core Architecture (`PGStatMonitor` & Cluster Observability)

- **`ceph-mgr` is completely removed**: No manager daemon, no embedded Python interpreter inside storage daemons, no Python `mgr` modules, no `MgrMonitor`, no `MgrMap`, no `MgrClient`.
- **`PGMap` & `MPGStats` live directly inside `ceph-mon` (pure C++)**:
  - `PGStatMonitor` (`src/mon/PGStatMonitor.h`, `src/mon/PGStatMonitor.cc`) replaces `MgrMonitor` + `MgrStatMonitor` on `PAXOS_PGSTAT` using the fresh RocksDB prefix `"pgstat"`.
  - **SRE stability-first storage model**:
    - `ceph-osd` (and `crimson-osd`) send `MPGStats` directly to `ceph-mon` and handle `MSG_PGSTATSACK` (re-reporting automatically on mon leader failover/reconnect).
    - The leader `ceph-mon` holds the full in-memory `PGMap` and periodically commits only compact `PGMapDigest`, PG health checks, OSD full/nearfull state, and `PoolAvailability` via Paxos (trimmed to the last 5 versions) to prevent RocksDB write amplification and compaction storms during recovery/backfill.
  - **CLI & command routing**:
    - Digest-backed commands (`ceph -s`, `ceph df`, `MStatfs`, `MGetPoolStats`, `OSDMonitor` full/nearfull checks) are served by any `ceph-mon` in quorum.
    - Full-`PGMap` commands (41 C++ commands in `src/mon/MonCommands.h`: `ceph pg ...`, `ceph osd df`, `ceph osd ok-to-stop`, `ceph osd safe-to-destroy`, `ceph osd reweight-by-utilization`, `ceph osd pool stats`, scrub/force-recovery/destroy/purge) are forwarded to and served by the leader `ceph-mon`.
- **Former `mgr` modules & `ServiceMap`**:
  - All Python `mgr` modules (`balancer`, `pg_autoscaler`, `dashboard`, `cephadm`, `orchestrator`, `prometheus`, `crash`, `telemetry`, `volumes`, `rbd_support`, etc.) are permanently dropped. Operators use native C++ tools (`osdmaptool --upmap`, `ceph osd pool set pg_num`, `ceph fs new`, `ceph-exporter`).
  - `ServiceMap` tracking in `ceph-mon` is dropped.

---

## 3. Wire Compatibility, ABI Stability, & Reversible Offline Migration

- **Upstream client wire compatibility (non-negotiable)**:
  - Full wire compatibility with upstream Linux kernel clients (`krbd`, `cephfs`) and upstream `librados`/`librbd` clients.
  - `CEPH_ENTITY_TYPE_MGR` and `MPGStats` / `MPGStatsAck` wire definitions remain intact; retired `MMgr*` message type numbers (`0x700..0x70b`) must **never** be reused for other message types.
  - `librados` public C/C++ ABI remains intact: `service_daemon_*` returns `0` (clean no-op), `mgr_command*` returns `-ENOTSUP`, and `get_inconsistent_pgs()` routes via `mon_command()`.
- **Reversible offline in-place trial from upstream Ceph (non-negotiable)**:
  - `bare-ceph` `ceph-mon` boots cleanly against a stopped upstream Ceph mon RocksDB store without mutating or deleting legacy `"mgr"` / `"mgrstat"` prefixes, `mgr.*` auth entities, `config/mgr/*` options, or `mon_config_key` `mgr/*` entries (including `cephadm` SSH keys).
  - Instead, `ceph-mon` detects legacy state via `src/mon/LegacyMgrState.h` and logs a clear startup warning, allowing operators to trial `bare-ceph` and revert cleanly to upstream Ceph if desired.
  - Because `PGStatMonitor` writes to the fresh `"pgstat"` prefix, upstream `"mgrstat"` data is not corrupted during a trial.
- **Permanent cutover tool**:
  - `ceph-monstore-tool <store-path> purge-mgr [--dry-run] [--yes-i-really-mean-it]` permanently strips legacy `mgr` / `mgrstat` RocksDB prefixes, `mgr.*` auth keys, `config/mgr/*` options, and `mgr/*` config-key secrets (including `mgr/cephadm/*` SSH private keys).

---

## 4. In-Scope vs. Purged Components

### Kept (Drop-in Replacement Naming & Paths)
- **Naming & filesystem paths**: Binary names (`ceph-mon`, `ceph-osd`, `ceph-mds`, `radosgw`, `rbd`, `ceph`, etc.), `/etc/ceph`, `/var/lib/ceph`, and systemd unit names remain identical to upstream.
- **Core storage subsystems**: RADOS (`ceph-mon`, `ceph-osd`/BlueStore), RBD (`librbd`, `rbd`, `rbd-mirror`, `rbd-nbd`), CephFS (`ceph-mds`, `libcephfs`, `ceph-fuse`), RGW (`radosgw`), and optional Crimson / NVMe-oF.
- **Local bare-metal tooling**:
  - `ceph-exporter` (standalone C++ Prometheus exporter scraping local admin sockets, ungated from `WITH_MGR`).
  - `ceph-volume` local provisioning (`lvm`, `raw`, `simple`) with orchestrator `drive_group/` removed.
  - Scrubbed `ceph` CLI (`src/ceph.in`, `src/pybind/ceph_argparse.py`) and `vstart.sh` / `stop.sh`.
  - 4-tier standalone E2E suite in `qa/standalone/bare-ceph/`.

### Permanently Purged (Must Never Resurrect During Upstream Syncs)
- `src/mgr/`, `src/ceph_mgr.cc`, `src/pybind/mgr/`, `src/pybind/ceph_mgr_repl.py`, `src/crimson/mgr/`
- `src/cephadm/`, `src/ceph-node-proxy/`, `src/telemetry/`, `src/ceph-crash.in`, `src/python-common/`
- `src/ceph-volume/ceph_volume/drive_group/`
- `src/mon/MgrMap.*`, `src/mon/MgrMonitor.*`, `src/mon/MgrStatMonitor.*`
- `src/messages/MMgr*.h`, `src/messages/MMonMgrReport.h`, `src/messages/MServiceMap.h`
- `src/common/options/mgr.yaml.in`, `src/osd/DynamicPerfStats.h`, `src/tracing/mgroprequest.*`
- `container/`, `monitoring/`
- `systemd/ceph-mgr@.service.in`, `systemd/ceph-mgr.target`, `systemd/ceph-crash.service.in`
- `debian/ceph-mgr*`, `debian/cephadm*`, `debian/python3-ceph-common.install`, `debian/ceph-grafana-dashboards.install`, `debian/ceph-prometheus-alerts.install`, `debian/cephfs-top.install`
- `doc/mgr/`, `doc/cephadm/`, `doc/monitoring/`, `doc/hardware-monitoring/`, mgr/cephadm man pages
- `qa/suites/orch/`, `qa/suites/ceph-ansible/`, `qa/suites/cephmetrics/`, `src/test/mgr/`, `src/test/test_ceph_crash.py`, `src/test/behave_tests/`
- All `WITH_MGR`, `WITH_CEPHADM`, `WITH_MGR_DASHBOARD_FRONTEND`, `WITH_MGR_ROOK_CLIENT` CMake hooks

---

## 5. Verification Baseline

Any change landing on `bare-main` must preserve:
1. Clean build of core binaries (`ceph-mon`, `ceph-osd`, `ceph-mds`, `radosgw`, `rbd`, `rados`, `ceph-exporter`, `ceph-monstore-tool`, `ceph-kvstore-tool`, `ceph-dencoder`, `osdmaptool`, `librados`, `cython_rados`, `ceph` CLI) with `ceph-mgr` / `cephadm` / `ceph-crash` absent.
2. `ctest` unit suite passing (including `unittest_pgstat_monitor`, `unittest_monstore_purge_mgr`, `unittest_osd_monitor`, `unittest_exporter`, `unittest_mon_pgmap`, `unittest_mon_health_monitor`, `unittest_config_map`, `unittest_config`, `validate-options`, `test_ceph_argparse`).
3. 4-tier E2E suite passing: `./qa/standalone/bare-ceph/run_e2e.sh --tier all --build-dir build` (95 tests across live `mgr`-less clusters, 3-mon leader failover + `PGMap` rebuild, `vstart.sh` `HEALTH_OK`, reversible offline migration, and `purge-mgr`).

---

## 6. Release Packaging & Fork-Owned Coupling

`bare-ceph` keeps release and packaging customizations inside fork-owned files (`.github/workflows/bare-ceph-release.yml`, `.bare-ceph/*`) rather than modifying upstream CMake or Python packaging files, minimizing upstream merge-conflict surface.

- **No bundling of third-party system `.so` libraries:** Release tarballs ship only Ceph's own binaries and shared libraries (linked dynamically against host distro libraries). Host distributions remain responsible for third-party library license compliance (including LGPL CCS) and CVE updates.
- **Multi-CPython bindings (`3.11`, `3.12`, `3.13`, `3.14`):**
  - CMake builds the default runner Python (`3.12`) bindings; `.github/workflows/bare-ceph-release.yml` then builds additional ABI-tagged Cython extensions (`rados`, `rbd`, `cephfs`, `rgw`) for `EXTRA_PYTHON_VERSIONS` (`3.11 3.13 3.14`) out-of-band and places all `*.cpython-3XX-*.so` files side-by-side in `lib/python3/dist-packages/` with relative RPATH `$ORIGIN/../..:$ORIGIN/../../ceph`.
  - `bin/ceph` uses `-DPython3_EXECUTABLE=/usr/bin/python3` so its shebang (`#!/usr/bin/python3`) remains version-agnostic across Debian/Ubuntu hosts.
- **Upstream sync contract to watch:** Although `src/pybind/{rados,rbd,cephfs,rgw}/setup.py` and `cmake/modules/Distutils.cmake` are not modified by `bare-ceph`, `.github/workflows/bare-ceph-release.yml` invokes those `setup.py` scripts directly (`setup.py build_ext --build-lib ... --build-temp ...` with `CEPH_LIBDIR`, `CYTHON_BUILD_DIR`, single-token `CC`/`CXX`, and `CPPFLAGS`/`LDFLAGS`). If an upstream PR refactors `src/pybind/*/setup.py` (e.g., migrates off `distutils` / `setup.py build_ext` or changes `CYTHON_BUILD_DIR`/`CEPH_LIBDIR`), `.github/workflows/bare-ceph-release.yml` must be updated in lockstep.
- **Release verification gate (on tarball jobs):** Before uploading runtime/SDK tarballs or publishing any GitHub Release, the tarball build jobs reconfigure `build/` in-place with `-DWITH_TESTS=ON`, compile the 8 core `bare-ceph` C++ unit test targets, run all 10 core `ctest` suites, and run the full 95-test 4-tier E2E suite (`./qa/standalone/bare-ceph/run_e2e.sh --tier all --build-dir build`).
- **Native distro package bundles (`.deb` / `.rpm`):**
  - Built inside matching distro containers (`debian:trixie` for Debian 13, `rockylinux/rockylinux:9` for EL9, across `amd64` and `arm64`) using native `dpkg-buildpackage` (`-Ppkg.bareceph.lean` in `debian/control` + `debian/rules`) and native `rpmbuild` (lean `%bcond` switches in `ceph.spec.in`, skipping tests/debuginfo since tests run on the tarball jobs).
  - Packaged per `(distro, arch)` into `bare-ceph-<ver>-deb-debian13-{amd64,arm64}.tar.gz` and `bare-ceph-<ver>-rpm-el9-{amd64,arm64}.tar.gz` (each containing the `.deb`/`.rpm` set plus an internal `SHA256SUMS`).


