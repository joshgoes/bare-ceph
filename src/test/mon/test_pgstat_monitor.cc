// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <gtest/gtest.h>

#include <map>
#include <set>
#include <sstream>
#include <string>

#include "common/ceph_json.h"
#include "common/cmdparse.h"
#include "global/global_context.h"
#include "messages/MPGStats.h"
#include "mon/PGMap.h"
#include "mon/PGStatMonitor.h"
#include "osd/OSDMap.h"

class PGStatMonitorLogicTest : public ::testing::Test {
protected:
  OSDMap osdmap;
  PGMap pg_map;
  PGMap::Incremental pending_inc;
  std::map<int64_t, unsigned> existing_pools;
  uuid_d fsid;

  void SetUp() override {
    fsid.generate_random();
    osdmap.build_simple(g_ceph_context, 1, fsid, 3);
    // Mark all 3 OSDs up and in
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    inc.fsid = fsid;
    for (int i = 0; i < 3; ++i) {
      inc.new_state[i] = CEPH_OSD_UP;
      inc.new_weight[i] = CEPH_OSD_IN;
    }
    pg_pool_t pool1;
    pool1.type = pg_pool_t::TYPE_REPLICATED;
    pool1.size = 3;
    pool1.min_size = 2;
    pool1.set_pg_num(2);
    pool1.set_pgp_num(2);
    inc.new_pool_max = 1;
    inc.new_pools.emplace(1, pool1);
    inc.new_pool_names.emplace(1, "rbd");
    osdmap.apply_incremental(inc);

    PGStatMonitor::apply_osdmap_update(
      g_ceph_context, osdmap, &pg_map, &pending_inc, &existing_pools);
  }

  ceph::ref_t<MPGStats> make_pgstats(int osd, epoch_t epoch = 2) {
    auto m = ceph::make_message<MPGStats>(fsid, epoch);
    m->set_src(entity_name_t::OSD(osd));
    m->osd_stat.seq = 10;
    m->osd_stat.statfs.total = 100ULL * 1024 * 1024 * 1024;
    m->osd_stat.statfs.available = 80ULL * 1024 * 1024 * 1024;
    m->osd_stat.statfs.internally_reserved = 0;
    m->osd_stat.num_pgs = 1;
    return m;
  }

  pg_stat_t make_pg_stat(epoch_t rep_epoch, uint32_t rep_seq, uint64_t state) {
    pg_stat_t s;
    s.reported_epoch = rep_epoch;
    s.reported_seq = rep_seq;
    s.state = state;
    s.up = {0, 1, 2};
    s.up_primary = 0;
    s.acting = {0, 1, 2};
    s.acting_primary = 0;
    return s;
  }
};

TEST_F(PGStatMonitorLogicTest, IngestPGStats_Valid)
{
  auto m = make_pgstats(0);
  pg_t pgid(0, 1);
  m->pg_stat[pgid] = make_pg_stat(2, 5, PG_STATE_ACTIVE | PG_STATE_CLEAN);

  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc));
  ASSERT_TRUE(pending_inc.pg_stat_updates.contains(pgid));
  ASSERT_EQ(pending_inc.pg_stat_updates.at(pgid).reported_seq, 5u);
}

TEST_F(PGStatMonitorLogicTest, IngestPGStats_PoolDNE)
{
  auto m = make_pgstats(0);
  pg_t pgid(0, 99); // pool 99 does not exist
  m->pg_stat[pgid] = make_pg_stat(2, 5, PG_STATE_ACTIVE | PG_STATE_CLEAN);

  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc));
  ASSERT_FALSE(pending_inc.pg_stat_updates.contains(pgid));
}

TEST_F(PGStatMonitorLogicTest, IngestPGStats_OutOfRange)
{
  auto m = make_pgstats(0);
  pg_t pgid_oor(2, 1); // pool 1 has pg_num = 2, so ps=2 is out of range
  m->pg_stat[pgid_oor] = make_pg_stat(2, 5, PG_STATE_ACTIVE | PG_STATE_CLEAN);

  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc));
  ASSERT_FALSE(pending_inc.pg_stat_updates.contains(pgid_oor));
}

TEST_F(PGStatMonitorLogicTest, IngestPGStats_StaleReportedSeq)
{
  pg_t pgid(0, 1);
  auto m1 = make_pgstats(0);
  m1->pg_stat[pgid] = make_pg_stat(2, 10, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m1.get(), osdmap, existing_pools, pg_map, &pending_inc));

  // Stale vs pending_inc before apply_delta_stats()
  auto m_stale_pending = make_pgstats(1);
  m_stale_pending->pg_stat[pgid] = make_pg_stat(2, 9, PG_STATE_ACTIVE);
  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 1, m_stale_pending.get(), osdmap, existing_pools, pg_map, &pending_inc));
  ASSERT_EQ(pending_inc.pg_stat_updates.at(pgid).reported_seq, 10u);

  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  // Stale vs already-applied pg_map.pg_stat
  auto m_stale_applied = make_pgstats(0);
  m_stale_applied->pg_stat[pgid] = make_pg_stat(1, 5, PG_STATE_ACTIVE);
  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m_stale_applied.get(), osdmap, existing_pools, pg_map, &pending_inc));
  ASSERT_FALSE(pending_inc.pg_stat_updates.contains(pgid));
}

TEST_F(PGStatMonitorLogicTest, IngestPGStats_RemovedOSD)
{
  pg_t pgid(0, 1);
  auto pgstat = make_pg_stat(2, 5, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  auto m = make_pgstats(0);
  m->pg_stat[pgid] = pgstat;
  m->pool_stat[1] = store_statfs_t();

  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc));
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);
  ASSERT_TRUE(pg_map.osd_stat.contains(0));

  // Remove osd.0 from OSDMap (clear CEPH_OSD_EXISTS + CEPH_OSD_UP)
  OSDMap::Incremental rm_inc(osdmap.get_epoch() + 1);
  rm_inc.fsid = fsid;
  rm_inc.new_state[0] = CEPH_OSD_EXISTS | CEPH_OSD_UP;
  osdmap.apply_incremental(rm_inc);
  ASSERT_FALSE(osdmap.exists(0));

  PGStatMonitor::apply_osdmap_update(
    g_ceph_context, osdmap, &pg_map, &pending_inc, &existing_pools);
  ASSERT_TRUE(pg_map.pg_stat.at(pgid).state & PG_STATE_STALE);
  ASSERT_EQ(pg_map.pg_stat.at(pgid).get_version_pair(), pgstat.get_version_pair());
  ASSERT_FALSE(pg_map.osd_stat.contains(0));

  // Delayed report from removed osd.0 must be rejected completely
  ASSERT_FALSE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc));
  ASSERT_TRUE(pending_inc.pg_stat_updates.empty());
  ASSERT_TRUE(pending_inc.get_osd_stat_updates().empty());
  ASSERT_TRUE(pending_inc.pool_statfs_updates.empty());
}

TEST_F(PGStatMonitorLogicTest, IngestPGStats_OutOSDZeroed)
{
  // Mark osd.1 out (weight = 0)
  OSDMap::Incremental out_inc(osdmap.get_epoch() + 1);
  out_inc.fsid = fsid;
  out_inc.new_weight[1] = CEPH_OSD_OUT;
  osdmap.apply_incremental(out_inc);
  ASSERT_FALSE(osdmap.is_in(1));

  auto m = make_pgstats(1);
  m->osd_stat.seq = 42;
  m->osd_stat.statfs.total = 500ULL * 1024 * 1024;
  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 1, m.get(), osdmap, existing_pools, pg_map, &pending_inc));
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  ASSERT_TRUE(pg_map.osd_stat.contains(1));
  ASSERT_EQ(pg_map.osd_stat.at(1).seq, 42u);
  ASSERT_EQ(pg_map.osd_stat.at(1).statfs.total, 0u);
}

TEST_F(PGStatMonitorLogicTest, IngestPGStats_ReportedEpochBeforeDownAt)
{
  // Mark osd.0 down at epoch 3
  OSDMap::Incremental down_inc(osdmap.get_epoch() + 1);
  down_inc.fsid = fsid;
  down_inc.new_state[0] = CEPH_OSD_UP; // toggle down
  osdmap.apply_incremental(down_inc);
  ASSERT_EQ(osdmap.get_info(0).down_at, 3u);

  // Report produced at epoch 2 (< down_at 3) must be filtered out
  pg_t pgid(0, 1);
  auto m = make_pgstats(0, 2);
  m->pg_stat[pgid] = make_pg_stat(2, 99, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc));
  ASSERT_FALSE(pending_inc.pg_stat_updates.contains(pgid));
}

TEST_F(PGStatMonitorLogicTest, UpdateDeltaStatsAndNotifyOSDMap)
{
  pg_t pgid(0, 1);
  auto m = make_pgstats(0);
  m->pg_stat[pgid] = make_pg_stat(2, 7, PG_STATE_ACTIVE | PG_STATE_CLEAN);

  ASSERT_TRUE(PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc));
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  ASSERT_TRUE(pending_inc.pg_stat_updates.empty());
  ASSERT_TRUE(pg_map.pg_stat.contains(pgid));
  ASSERT_EQ(pg_map.pg_stat.at(pgid).reported_seq, 7u);

  // Add pool 2 with pg_num=4 and verify notify_osdmap updates existing_pools
  pg_pool_t pool2;
  pool2.type = pg_pool_t::TYPE_REPLICATED;
  pool2.size = 3;
  pool2.min_size = 2;
  pool2.set_pg_num(4);
  pool2.set_pgp_num(4);
  OSDMap::Incremental inc(osdmap.get_epoch() + 1);
  inc.fsid = fsid;
  inc.new_pool_max = 2;
  inc.new_pools.emplace(2, pool2);
  inc.new_pool_names.emplace(2, "cephfs_meta");
  osdmap.apply_incremental(inc);

  PGStatMonitor::apply_osdmap_update(
    g_ceph_context, osdmap, &pg_map, &pending_inc, &existing_pools);
  ASSERT_EQ(existing_pools.at(1), 2u);
  ASSERT_EQ(existing_pools.at(2), 4u);
}

TEST_F(PGStatMonitorLogicTest, EncodeDigestAndHealthChecks)
{
  auto m = make_pgstats(0);
  auto st_inconsistent = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_INCONSISTENT);
  st_inconsistent.stats.sum.num_objects = 10;
  m->pg_stat[pg_t(0, 1)] = st_inconsistent;
  m->pg_stat[pg_t(1, 1)] = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);

  PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc);
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  // Encode digest and verify pool sum + osd sum populated
  bufferlist digest_bl;
  pg_map.encode_digest(osdmap, digest_bl, CEPH_FEATURES_ALL);
  PGMapDigest decoded_digest;
  auto p = digest_bl.cbegin();
  decode(decoded_digest, p);
  ASSERT_TRUE(decoded_digest.pg_pool_sum.contains(1));
  ASSERT_EQ(decoded_digest.pg_pool_sum.at(1).stats.sum.num_objects, 10);
  ASSERT_EQ(decoded_digest.osd_sum.statfs.total, 100ULL * 1024 * 1024 * 1024);

  // Health checks should report PG_DAMAGED for inconsistent PG
  health_check_map_t checks;
  pg_map.get_health_checks(g_ceph_context, osdmap, &checks);
  ASSERT_TRUE(checks.checks.contains("PG_DAMAGED"));

  // Transition PG back to active+clean and verify PG_DAMAGED clears
  auto m2 = make_pgstats(0);
  auto st_clean = make_pg_stat(2, 2, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  st_clean.stats.sum.num_objects = 10;
  m2->pg_stat[pg_t(0, 1)] = st_clean;
  PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m2.get(), osdmap, existing_pools, pg_map, &pending_inc);
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  checks.clear();
  pg_map.get_health_checks(g_ceph_context, osdmap, &checks);
  ASSERT_FALSE(checks.checks.contains("PG_DAMAGED"));
}

TEST_F(PGStatMonitorLogicTest, CheckSafeToDestroyAndOkToStop)
{
  auto m = make_pgstats(0);
  m->pg_stat[pg_t(0, 1)] = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  m->pg_stat[pg_t(1, 1)] = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc);
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  // osd.0 is in acting set of both PGs -> NOT safe to destroy (-EBUSY)
  std::set<int> active_osds, missing_stats, stored_pgs, safe_to_destroy;
  int affected_pgs = 0;
  std::ostringstream ss;
  int r = PGStatMonitor::check_safe_to_destroy(
    {0}, osdmap, pg_map, &active_osds, &missing_stats,
    &stored_pgs, &safe_to_destroy, &affected_pgs, &ss);
  ASSERT_EQ(r, -EBUSY);
  ASSERT_TRUE(active_osds.contains(0));
  ASSERT_EQ(affected_pgs, 2);

  // Non-existent osd.99 -> safe to destroy (0)
  ss.str("");
  r = PGStatMonitor::check_safe_to_destroy(
    {99}, osdmap, pg_map, &active_osds, &missing_stats,
    &stored_pgs, &safe_to_destroy, &affected_pgs, &ss);
  ASSERT_EQ(r, 0);
  ASSERT_TRUE(safe_to_destroy.contains(99));

  // ok-to-stop: pool has size=3, min_size=2. Stopping 1 OSD (osd.0) leaves 2 >= min_size -> OK
  offline_pg_report rep1;
  PGStatMonitor::check_offline_pgs(std::set<int>{0}, osdmap, pg_map, &rep1);
  ASSERT_TRUE(rep1.ok_to_stop());
  ASSERT_EQ(rep1.ok.size(), 2u);

  // Stopping 2 OSDs (osd.0, osd.1) leaves 1 < min_size -> NOT OK
  offline_pg_report rep2;
  PGStatMonitor::check_offline_pgs(std::set<int>{0, 1}, osdmap, pg_map, &rep2);
  ASSERT_FALSE(rep2.ok_to_stop());
  ASSERT_EQ(rep2.bad_become_inactive.size(), 2u);
}

TEST(PGStatMonitorLifecycleTest, ShouldResetLeaderState)
{
  epoch_t active_leader_epoch = 0;

  // (a) Entering leadership on epoch 2 -> returns true and records epoch 2
  EXPECT_TRUE(PGStatMonitor::should_reset_leader_state(true, 2, &active_leader_epoch));
  EXPECT_EQ(active_leader_epoch, 2u);

  // (b) Subsequent on_active() calls on the same epoch 2 (after Paxos commits)
  //     -> returns false and preserves active_leader_epoch
  EXPECT_FALSE(PGStatMonitor::should_reset_leader_state(true, 2, &active_leader_epoch));
  EXPECT_FALSE(PGStatMonitor::should_reset_leader_state(true, 2, &active_leader_epoch));
  EXPECT_EQ(active_leader_epoch, 2u);

  // (c) New election epoch 4 while still leader -> returns true and records epoch 4
  EXPECT_TRUE(PGStatMonitor::should_reset_leader_state(true, 4, &active_leader_epoch));
  EXPECT_EQ(active_leader_epoch, 4u);
  EXPECT_FALSE(PGStatMonitor::should_reset_leader_state(true, 4, &active_leader_epoch));

  // (d) Stepping down (is_leader == false) resets active_leader_epoch to 0
  EXPECT_FALSE(PGStatMonitor::should_reset_leader_state(false, 6, &active_leader_epoch));
  EXPECT_EQ(active_leader_epoch, 0u);

  // Re-electing as leader returns true even if epoch matches a prior term or is new
  EXPECT_TRUE(PGStatMonitor::should_reset_leader_state(true, 8, &active_leader_epoch));
  EXPECT_EQ(active_leader_epoch, 8u);
}

TEST_F(PGStatMonitorLogicTest, BadCmdGetThrowsOnMismatchedTypes)
{
  std::stringstream ss;
  bufferlist rdata;

  // threshold must be int64_t, passing string must throw bad_cmd_get
  cmdmap_t bad_threshold;
  bad_threshold["prefix"] = std::string("pg dump_stuck");
  bad_threshold["threshold"] = std::string("not_an_int");
  EXPECT_THROW(
    process_pg_map_command("pg dump_stuck", bad_threshold, pg_map, osdmap,
                           nullptr, &ss, &rdata),
    ceph::common::bad_cmd_get);

  // debugop must be string, passing int64_t must throw bad_cmd_get
  cmdmap_t bad_debugop;
  bad_debugop["prefix"] = std::string("pg debug");
  bad_debugop["debugop"] = int64_t(123);
  EXPECT_THROW(
    process_pg_map_command("pg debug", bad_debugop, pg_map, osdmap,
                           nullptr, &ss, &rdata),
    ceph::common::bad_cmd_get);
}

TEST_F(PGStatMonitorLogicTest, MaximizeOkToStopSet)
{
  // Build a 4-OSD map in a single CRUSH host/root bucket with pool size=3, min_size=2:
  //   PG 1.0 on {0, 1, 2}
  //   PG 1.1 on {1, 2, 3}
  // Stopping {0} is OK; expanding to sibling {0, 3} is also OK (leaves {1, 2} >= min_size=2
  // for both PGs); adding osd.1 or osd.2 would drop a PG below min_size=2.
  OSDMap osdmap4;
  PGMap pg_map4;
  PGMap::Incremental inc4;
  std::map<int64_t, unsigned> pools4;
  uuid_d fsid4;
  fsid4.generate_random();
  osdmap4.build_simple(g_ceph_context, 1, fsid4, 4);
  {
    OSDMap::Incremental oinc(osdmap4.get_epoch() + 1);
    oinc.fsid = fsid4;
    for (int i = 0; i < 4; ++i) {
      oinc.new_state[i] = CEPH_OSD_UP;
      oinc.new_weight[i] = CEPH_OSD_IN;
    }
    pg_pool_t p;
    p.type = pg_pool_t::TYPE_REPLICATED;
    p.size = 3;
    p.min_size = 2;
    p.set_pg_num(2);
    p.set_pgp_num(2);
    oinc.new_pool_max = 1;
    oinc.new_pools.emplace(1, p);
    oinc.new_pool_names.emplace(1, "rbd");
    osdmap4.apply_incremental(oinc);
  }
  PGStatMonitor::apply_osdmap_update(
    g_ceph_context, osdmap4, &pg_map4, &inc4, &pools4);

  auto m = ceph::make_message<MPGStats>(fsid4, 2);
  m->set_src(entity_name_t::OSD(0));
  pg_stat_t s0 = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  s0.up = {0, 1, 2};
  s0.acting = {0, 1, 2};
  s0.up_primary = 0;
  s0.acting_primary = 0;
  pg_stat_t s1 = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  s1.up = {1, 2, 3};
  s1.acting = {1, 2, 3};
  s1.up_primary = 1;
  s1.acting_primary = 1;
  m->pg_stat[pg_t(0, 1)] = s0;
  m->pg_stat[pg_t(1, 1)] = s1;
  PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap4, pools4, pg_map4, &inc4);
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map4, &inc4);

  // Empty orig_osds with healthy PGs (ok_to_stop() == true) must not crash on *osds.begin()
  offline_pg_report empty_rep;
  PGStatMonitor::maximize_ok_to_stop_set({}, 4, osdmap4, pg_map4, &empty_rep);
  EXPECT_TRUE(empty_rep.ok_to_stop());
  EXPECT_TRUE(std::get<std::set<int>>(empty_rep.osds).empty());

  // max=1: stays at {0}
  offline_pg_report rep_max1;
  PGStatMonitor::maximize_ok_to_stop_set({0}, 1, osdmap4, pg_map4, &rep_max1);
  ASSERT_TRUE(rep_max1.ok_to_stop());
  EXPECT_EQ(std::get<std::set<int>>(rep_max1.osds), (std::set<int>{0}));

  // max=2: expands to CRUSH sibling osd.3 -> {0, 3}
  offline_pg_report rep_max2;
  PGStatMonitor::maximize_ok_to_stop_set({0}, 2, osdmap4, pg_map4, &rep_max2);
  ASSERT_TRUE(rep_max2.ok_to_stop());
  EXPECT_EQ(std::get<std::set<int>>(rep_max2.osds), (std::set<int>{0, 3}));

  // Large max: stops at {0, 3} because adding 1 or 2 drops below min_size=2
  offline_pg_report rep_large;
  PGStatMonitor::maximize_ok_to_stop_set({0}, 1000000u, osdmap4, pg_map4, &rep_large);
  ASSERT_TRUE(rep_large.ok_to_stop());
  EXPECT_EQ(std::get<std::set<int>>(rep_large.osds), (std::set<int>{0, 3}));
}

TEST_F(PGStatMonitorLogicTest, MaximizeOkToUpgradeSet_ZeroAndHugeMax)
{
  auto m = make_pgstats(0);
  m->pg_stat[pg_t(0, 1)] = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  m->pg_stat[pg_t(1, 1)] = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc);
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  auto old_ver = [](int) -> std::optional<std::string> {
    return std::string("20.0.0-1-gabcdef0");
  };
  std::ostringstream ss;

  // max == 0 must terminate immediately (regression test for infinite loop deadlock)
  upgrade_osd_report osd_rep_zero;
  offline_pg_report pg_rep_zero;
  PGStatMonitor::maximize_ok_to_upgrade_set(
    {0, 1, 2}, 0, osdmap, pg_map, "21.0.0-1-g1234567",
    old_ver, &osd_rep_zero, &pg_rep_zero, &ss);
  EXPECT_FALSE(osd_rep_zero.ok_to_upgrade());
  EXPECT_TRUE(osd_rep_zero.ok_upgrade.empty());

  // Huge max (1 billion) must NOT OOM/over-reserve and must return 1 safe OSD
  upgrade_osd_report osd_rep_huge;
  offline_pg_report pg_rep_huge;
  PGStatMonitor::maximize_ok_to_upgrade_set(
    {0, 1, 2}, 1000000000u, osdmap, pg_map, "21.0.0-1-g1234567",
    old_ver, &osd_rep_huge, &pg_rep_huge, &ss);
  EXPECT_TRUE(osd_rep_huge.ok_to_upgrade());
  EXPECT_EQ(osd_rep_huge.ok_upgrade.size(), 1u);
}

TEST_F(PGStatMonitorLogicTest, DispatchPGMapCommand_JsonAndBinaryFormats)
{
  auto m = make_pgstats(0);
  m->pg_stat[pg_t(0, 1)] = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  m->pg_stat[pg_t(1, 1)] = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
  PGStatMonitor::ingest_pgstats_into(
    g_ceph_context, 0, m.get(), osdmap, existing_pools, pg_map, &pending_inc);
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  // 1. pg dump_json without explicit format=json must produce valid JSON
  {
    cmdmap_t cmdmap;
    cmdmap["prefix"] = std::string("pg dump_json");
    std::stringstream ss;
    bufferlist rdata;
    int r = PGStatMonitor::dispatch_pg_map_command(
      "pg dump_json", cmdmap, pg_map, osdmap, true, "plain", &ss, &rdata);
    ASSERT_EQ(r, 0);
    JSONParser parser;
    std::string out = rdata.to_str();
    ASSERT_TRUE(parser.parse(out.c_str(), out.size())) << "invalid JSON: " << out;
    EXPECT_NE(parser.find_obj("pg_ready"), nullptr);
    EXPECT_NE(parser.find_obj("pg_map"), nullptr);
  }

  // 2. pg dump_pools_json without explicit format=json must produce valid JSON
  {
    cmdmap_t cmdmap;
    cmdmap["prefix"] = std::string("pg dump_pools_json");
    std::stringstream ss;
    bufferlist rdata;
    int r = PGStatMonitor::dispatch_pg_map_command(
      "pg dump_pools_json", cmdmap, pg_map, osdmap, true, "plain", &ss, &rdata);
    ASSERT_EQ(r, 0);
    JSONParser parser;
    std::string out = rdata.to_str();
    ASSERT_TRUE(parser.parse(out.c_str(), out.size())) << "invalid JSON: " << out;
    EXPECT_NE(parser.find_obj("pg_ready"), nullptr);
    EXPECT_NE(parser.find_obj("pool_stats"), nullptr);
  }

  // 3. pg debug with format=json must emit clean FALSE (no appended {"pg_ready":...})
  {
    cmdmap_t cmdmap;
    cmdmap["prefix"] = std::string("pg debug");
    cmdmap["debugop"] = std::string("unfound_objects_exist");
    std::stringstream ss;
    bufferlist rdata;
    int r = PGStatMonitor::dispatch_pg_map_command(
      "pg debug", cmdmap, pg_map, osdmap, true, "json", &ss, &rdata);
    ASSERT_EQ(r, 0);
    EXPECT_EQ(rdata.to_str(), "FALSE\n");
  }

  // 4. pg getmap with format=json must decode cleanly with zero trailing bytes
  {
    cmdmap_t cmdmap;
    cmdmap["prefix"] = std::string("pg getmap");
    std::stringstream ss;
    bufferlist rdata;
    int r = PGStatMonitor::dispatch_pg_map_command(
      "pg getmap", cmdmap, pg_map, osdmap, true, "json", &ss, &rdata);
    ASSERT_EQ(r, 0);
    PGMap decoded;
    auto it = rdata.cbegin();
    ASSERT_NO_THROW(decoded.decode(it));
    EXPECT_TRUE(it.end());
    EXPECT_EQ(decoded.version, pg_map.version);
  }
}

TEST_F(PGStatMonitorLogicTest, CheckSafeToDestroy_UnknownMissingAndStored)
{
  std::set<int> active_osds, missing_stats, stored_pgs, safe_to_destroy;
  int affected_pgs = 0;
  std::ostringstream ss;

  // 1. num_pg_unknown > 0 -> returns -EAGAIN
  {
    PGMap pg_map_unknown = pg_map;
    pg_map_unknown.num_pg_unknown = 1;
    int r = PGStatMonitor::check_safe_to_destroy(
      {0}, osdmap, pg_map_unknown, &active_osds, &missing_stats,
      &stored_pgs, &safe_to_destroy, &affected_pgs, &ss);
    EXPECT_EQ(r, -EAGAIN);
  }

  // Seed PG 1.0 as degraded and PG 1.1 as active+clean on {0, 1} so
  // num_pg_unknown == 0, num_active_clean < pg_map.num_pg, and osd.2 has 0 mapped PGs
  {
    auto m0 = make_pgstats(0);
    pg_stat_t degraded = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_DEGRADED);
    degraded.up = {0, 1};
    degraded.acting = {0, 1};
    pg_stat_t clean = make_pg_stat(2, 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
    clean.up = {0, 1};
    clean.acting = {0, 1};
    m0->pg_stat[pg_t(0, 1)] = degraded;
    m0->pg_stat[pg_t(1, 1)] = clean;
    PGStatMonitor::ingest_pgstats_into(
      g_ceph_context, 0, m0.get(), osdmap, existing_pools, pg_map, &pending_inc);

    // osd.2 reports num_pgs = 1 even though 0 PGs are mapped to it
    auto m2 = make_pgstats(2);
    m2->osd_stat.num_pgs = 1;
    PGStatMonitor::ingest_pgstats_into(
      g_ceph_context, 2, m2.get(), osdmap, existing_pools, pg_map, &pending_inc);
    PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);
  }

  // 2. Up OSD with stored PGs (osd_stat.num_pgs > 0, 0 mapped PGs) -> stored_pgs, -EBUSY
  {
    ss.str("");
    int r = PGStatMonitor::check_safe_to_destroy(
      {2}, osdmap, pg_map, &active_osds, &missing_stats,
      &stored_pgs, &safe_to_destroy, &affected_pgs, &ss);
    EXPECT_EQ(r, -EBUSY);
    EXPECT_TRUE(stored_pgs.contains(2));
    EXPECT_TRUE(missing_stats.empty());
  }

  // 3. Down OSD with 0 mapped PGs while not all PGs are active+clean -> missing_stats, -EAGAIN
  {
    OSDMap::Incremental down_inc(osdmap.get_epoch() + 1);
    down_inc.fsid = fsid;
    down_inc.new_state[2] = CEPH_OSD_UP; // toggle down
    osdmap.apply_incremental(down_inc);
    ASSERT_FALSE(osdmap.is_up(2));

    ss.str("");
    int r = PGStatMonitor::check_safe_to_destroy(
      {2}, osdmap, pg_map, &active_osds, &missing_stats,
      &stored_pgs, &safe_to_destroy, &affected_pgs, &ss);
    EXPECT_EQ(r, -EAGAIN);
    EXPECT_TRUE(missing_stats.contains(2));
    EXPECT_TRUE(stored_pgs.empty());
  }
}

TEST_F(PGStatMonitorLogicTest, ComputeReweight)
{
  // Increase pool 1 pg_num to 36 (12 PGs/OSD >= mon_reweight_min_pgs_per_osd=10)
  {
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    inc.fsid = fsid;
    pg_pool_t p = *osdmap.get_pg_pool(1);
    p.set_pg_num(36);
    p.set_pgp_num(36);
    inc.new_pools.emplace(1, p);
    osdmap.apply_incremental(inc);
    PGStatMonitor::apply_osdmap_update(
      g_ceph_context, osdmap, &pg_map, &pending_inc, &existing_pools);
  }

  // Populate uneven OSD utilization and PG counts across osd.0, osd.1, osd.2:
  // osd.0 gets 24 PGs (80% used), osd.1 gets 6 PGs (10% used), osd.2 gets 6 PGs (10% used)
  for (int osd = 0; osd < 3; ++osd) {
    auto m = make_pgstats(osd, osdmap.get_epoch());
    m->osd_stat.statfs.total = 100ULL * 1024 * 1024 * 1024;
    uint64_t avail_gb = (osd == 0) ? 20ULL : 90ULL;
    m->osd_stat.statfs.available = avail_gb * 1024 * 1024 * 1024;
    m->osd_stat.num_pgs = (osd == 0) ? 24 : 6;
    int start_ps = (osd == 0) ? 0 : (osd == 1 ? 24 : 30);
    int end_ps = (osd == 0) ? 24 : (osd == 1 ? 30 : 36);
    for (int ps = start_ps; ps < end_ps; ++ps) {
      auto s = make_pg_stat(osdmap.get_epoch(), 1, PG_STATE_ACTIVE | PG_STATE_CLEAN);
      s.up = {osd};
      s.acting = {osd};
      s.up_primary = osd;
      s.acting_primary = osd;
      m->pg_stat[pg_t(ps, 1)] = s;
    }
    PGStatMonitor::ingest_pgstats_into(
      g_ceph_context, osd, m.get(), osdmap, existing_pools, pg_map, &pending_inc);
  }
  PGStatMonitor::apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);

  // 1. Invalid oload <= 100 -> -EINVAL
  {
    mempool::osdmap::map<int32_t, uint32_t> new_weights;
    std::stringstream ss;
    std::string out_str;
    int r = PGStatMonitor::compute_reweight(
      osdmap, pg_map, /*oload=*/100, /*max_change=*/0.05, /*max_osds=*/4,
      /*by_pg=*/false, nullptr, /*no_increasing=*/false,
      &new_weights, &ss, &out_str, nullptr);
    EXPECT_EQ(r, -EINVAL);
  }

  // 2. by_pg = false (reweight by utilization)
  {
    mempool::osdmap::map<int32_t, uint32_t> new_weights;
    std::stringstream ss;
    std::string out_str;
    int r = PGStatMonitor::compute_reweight(
      osdmap, pg_map, /*oload=*/120, /*max_change=*/0.05, /*max_osds=*/4,
      /*by_pg=*/false, nullptr, /*no_increasing=*/false,
      &new_weights, &ss, &out_str, nullptr);
    EXPECT_GE(r, 0);
    EXPECT_TRUE(new_weights.contains(0));
  }

  // 3. by_pg = true (reweight by PG count)
  {
    mempool::osdmap::map<int32_t, uint32_t> new_weights;
    std::stringstream ss;
    std::string out_str;
    int r = PGStatMonitor::compute_reweight(
      osdmap, pg_map, /*oload=*/120, /*max_change=*/0.05, /*max_osds=*/4,
      /*by_pg=*/true, nullptr, /*no_increasing=*/false,
      &new_weights, &ss, &out_str, nullptr);
    EXPECT_GE(r, 0);
    EXPECT_TRUE(new_weights.contains(0));
  }
}

TEST_F(PGStatMonitorLogicTest, CollectPoolScrubTargetsSkipsUnassignedPrimary)
{
  const int64_t pool_id = 1;
  const int pool_pg_num = osdmap.get_pg_num(pool_id);
  ASSERT_EQ(pool_pg_num, 2);

  // (b) OSDs are up -> returns valid primary >= 0 entries covering all pool PGs with zero -1 keys
  {
    auto targets = PGStatMonitor::collect_pool_scrub_targets(osdmap, pool_id, pool_pg_num);
    EXPECT_FALSE(targets.empty());
    EXPECT_FALSE(targets.contains(-1));
    std::set<pg_t> covered_pgs;
    for (const auto& [primary, spgs] : targets) {
      EXPECT_GE(primary, 0);
      EXPECT_FALSE(spgs.empty());
      for (const auto& spg : spgs) {
        covered_pgs.insert(spg.pgid);
      }
    }
    EXPECT_EQ(covered_pgs.size(), static_cast<size_t>(pool_pg_num));
    for (int i = 0; i < pool_pg_num; ++i) {
      EXPECT_TRUE(covered_pgs.contains(pg_t(i, pool_id)));
    }
  }

  // (a) All OSDs are down (primary == -1 for all PGs) -> returns empty map (never contains -1)
  {
    OSDMap::Incremental down_inc(osdmap.get_epoch() + 1);
    down_inc.fsid = fsid;
    for (int i = 0; i < 3; ++i) {
      down_inc.new_state[i] = CEPH_OSD_UP; // toggle down
    }
    osdmap.apply_incremental(down_inc);
    for (int i = 0; i < 3; ++i) {
      ASSERT_FALSE(osdmap.is_up(i));
    }

    // Verify OSDMap::get_primary_shard actually returns true with primary == -1 for replicated pool
    int raw_primary = 0;
    spg_t raw_spg;
    EXPECT_TRUE(osdmap.get_primary_shard(pg_t(0, pool_id), &raw_primary, &raw_spg));
    EXPECT_EQ(raw_primary, -1);

    auto targets = PGStatMonitor::collect_pool_scrub_targets(osdmap, pool_id, pool_pg_num);
    EXPECT_TRUE(targets.empty());
    EXPECT_FALSE(targets.contains(-1));
  }
}

