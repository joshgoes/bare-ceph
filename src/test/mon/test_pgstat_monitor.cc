// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <gtest/gtest.h>

#include <map>
#include <set>
#include <sstream>
#include <string>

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
