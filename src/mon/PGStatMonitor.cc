// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "PGStatMonitor.h"

#include <algorithm>
#include <iterator>
#include <list>
#include <memory>
#include <regex>
#include <tuple>

#include <fmt/format.h>

#include "mon/OSDMonitor.h"
#include "mon/Monitor.h"
#include "mon/MonMap.h"
#include "mon/PGMap.h"
#include "crush/CrushWrapper.h"
#include "osd/OSDMap.h"
#include "messages/MGetPoolStats.h"
#include "messages/MGetPoolStatsReply.h"
#include "messages/MMonCommand.h"
#include "messages/MOSDForceRecovery.h"
#include "messages/MOSDScrub2.h"
#include "messages/MPGStats.h"
#include "messages/MRoute.h"
#include "messages/MStatfs.h"
#include "messages/MStatfsReply.h"
#include "common/cmdparse.h"
#include "common/debug.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon)

using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;
using ceph::JSONFormatter;

namespace {
constexpr double UPGRADE_CHECK_CONVERGENCE_FACTOR = 0.8;
}

static ostream& _prefix(std::ostream *_dout, Monitor &mon) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
                << "(" << mon.get_state_name()
                << ").pgstat ";
}

void upgrade_osd_report::dump(Formatter *f) const {
  f->dump_bool("ok_to_upgrade", ok_to_upgrade());
  f->dump_bool("all_osds_upgraded", all_osds_upgraded());

  f->open_array_section("osds_in_crush_bucket");
  for (auto o : osds) {
    f->dump_int("osd", o);
  }
  f->close_section();

  f->open_array_section("osds_ok_to_upgrade");
  for (auto o : ok_upgrade) {
    f->dump_int("ok_upgrade", o);
  }
  f->close_section();

  f->open_array_section("osds_upgraded");
  for (auto o : ok_upgraded) {
    f->dump_int("ok_upgraded", o);
  }
  f->close_section();

  f->open_array_section("bad_no_version");
  for (auto o : bad_no_version) {
    f->dump_int("bad_no_version", o);
  }
  f->close_section();
}

PGStatMonitor::PGStatMonitor(Monitor &mn, Paxos &p, const string& service_name)
  : PaxosService(mn, p, service_name)
{
  g_conf().add_observer(this);
}

PGStatMonitor::~PGStatMonitor()
{
  g_conf().remove_observer(this);
}

std::vector<std::string> PGStatMonitor::get_tracked_keys() const noexcept
{
  return {
    "enable_availability_tracking",
    "pool_availability_update_interval",
  };
}

void PGStatMonitor::handle_conf_change(
  const ConfigProxy& conf,
  const std::set<std::string>& changed)
{
  if (changed.count("enable_availability_tracking")) {
    std::scoped_lock l(lock);
    bool oldval = enable_availability_tracking;
    bool newval = g_conf().get_val<bool>("enable_availability_tracking");
    dout(10) << __func__ << " enable_availability_tracking config option is changed from "
             << oldval << " to " << newval
             << dendl;

    if (newval > oldval) {
      utime_t now = ceph_clock_now();
      for (const auto& i : pending_pool_availability) {
        const auto& poolid = i.first;
        pending_pool_availability[poolid].last_downtime = now;
        pending_pool_availability[poolid].last_uptime = now;
      }
      dout(20) << __func__ << " reset last_uptime and last_downtime to "
               << now << dendl;
    }
    enable_availability_tracking = newval;
  }

  if (changed.count("pool_availability_update_interval")) {
    std::scoped_lock l(lock);
    dout(10) << __func__ << " pool_availability_update_interval config changed from "
             << pool_availability_update_interval << " to "
             << g_conf().get_val<double>("pool_availability_update_interval")
             << dendl;

    pool_availability_update_interval =
      g_conf().get_val<double>("pool_availability_update_interval");
  }
}

void PGStatMonitor::create_initial()
{
  dout(10) << __func__ << dendl;
  version = 0;
  pending_digest = PGMapDigest();
  pending_health_checks.clear();
  pending_pool_availability.clear();
}

void PGStatMonitor::clear_pool_availability(int64_t poolid)
{
  dout(20) << __func__ << dendl;
  std::scoped_lock l(lock);
  auto pool_itr = pending_pool_availability.find(poolid);
  if (pool_itr != pending_pool_availability.end()) {
    pool_itr->second = PoolAvailability();
    if (auto live_itr = pool_availability.find(poolid);
        live_itr != pool_availability.end()) {
      live_itr->second = PoolAvailability();
    }
    digest_dirty = true;
  } else {
    dout(1) << "failed to clear a non-existing pool: " << poolid << dendl;
    return;
  }
  dout(20) << __func__ << " cleared availability score for pool: " << poolid << dendl;
}

bool PGStatMonitor::should_calc_pool_availability()
{
  dout(20) << __func__ << dendl;
  std::scoped_lock l(lock);

  utime_t now = ceph_clock_now();
  if ((now - pool_availability_last_updated) >= pool_availability_update_interval) {
    return true;
  }
  return false;
}

void PGStatMonitor::calc_pool_availability()
{
  dout(20) << __func__ << dendl;
  std::scoped_lock l(lock);

  if (!enable_availability_tracking) {
    dout(20) << __func__ << " tracking availability score is disabled" << dendl;
    return;
  }

  // Add new pools from digest
  for ([[maybe_unused]] const auto& [poolid, _] : digest.pool_pg_unavailable_map) {
    if (!pool_availability.contains(poolid)) {
      pool_availability.emplace(poolid, PoolAvailability{});
      dout(20) << fmt::format("{}: Adding pool: {}", __func__, poolid) << dendl;
    }
  }

  // Remove unavailable pools not in digest or not in osdmap
  std::erase_if(pool_availability, [&](const auto& kv) {
    const auto& poolid = kv.first;

    if (!digest.pool_pg_unavailable_map.contains(poolid)) {
      dout(20) << fmt::format("{}: Deleting pool (not in digest): {}",
                              __func__, poolid) << dendl;
      return true;
    }
    if (!mon.osdmon()->osdmap.have_pg_pool(poolid)) {
      dout(20) << fmt::format("{}: Deleting pool (not in osdmap): {}",
                              __func__, poolid) << dendl;
      return true;
    }
    return false;
  });

  utime_t now(ceph_clock_now());
  for (auto& [poolid, avail] : pool_availability) {
    avail.pool_name = mon.osdmon()->osdmap.get_pool_name(poolid);

    auto it = digest.pool_pg_unavailable_map.find(poolid);
    const bool currently_avail = (it != digest.pool_pg_unavailable_map.end()) &&
                                 it->second.empty();

    if (avail.is_avail) {
      if (!currently_avail) {
        dout(20) << fmt::format("{}: Pool {} status: Available to Unavailable",
                                __func__, poolid) << dendl;
        avail.is_avail = false;
        ++avail.num_failures;
        avail.last_downtime = now;
        avail.uptime += now - avail.last_uptime;
      } else {
        dout(20) << fmt::format("{}: Pool {} status: Available to Available",
                                __func__, poolid) << dendl;
        avail.uptime += now - avail.last_uptime;
        avail.last_uptime = now;
      }
    } else {
      if (currently_avail) {
        dout(20) << fmt::format("{}: Pool {} status: Unavailable to Available",
                                __func__, poolid) << dendl;
        avail.is_avail = true;
        avail.last_uptime = now;
        avail.uptime += now - avail.last_downtime;
      } else {
        dout(20) << fmt::format("{}: Pool {} status: Unavailable to Unavailable",
                                __func__, poolid) << dendl;
        avail.downtime += now - avail.last_downtime;
        avail.last_downtime = now;
      }
    }
  }
  pending_pool_availability = pool_availability;
  pool_availability_last_updated = now;
}

void PGStatMonitor::update_from_paxos(bool *need_bootstrap)
{
  version = get_last_committed();
  dout(10) << " " << version << dendl;
  bufferlist bl;
  get_version(version, bl);
  if (version) {
    ceph_assert(bl.length());
    try {
      auto p = bl.cbegin();
      decode(digest, p);
      if (!p.end()) {
        decode(pool_availability, p);
      }
      dout(10) << __func__ << " v" << version
               << " " << pool_availability.size() << " pools availability tracked"
               << dendl;
    } catch (ceph::buffer::error& e) {
      derr << "failed to decode pgstat state: " << e.what() << dendl;
    }
  }
  update_logger();
  mon.osdmon()->notify_new_pg_digest();

  if (mon.is_leader() && should_calc_pool_availability()) {
    calc_pool_availability();
    digest_dirty = true;
  }
}

void PGStatMonitor::update_logger()
{
  dout(20) << __func__ << dendl;

  mon.cluster_logger->set(l_cluster_osd_bytes, digest.osd_sum.statfs.total);
  mon.cluster_logger->set(l_cluster_osd_bytes_used,
                          digest.osd_sum.statfs.get_used_raw());
  mon.cluster_logger->set(l_cluster_osd_bytes_avail,
                          digest.osd_sum.statfs.available);

  mon.cluster_logger->set(l_cluster_num_pool, digest.pg_pool_sum.size());
  uint64_t num_pg = 0;
  for (auto i : digest.num_pg_by_pool) {
    num_pg += i.second;
  }
  mon.cluster_logger->set(l_cluster_num_pg, num_pg);

  unsigned active = 0, active_clean = 0, peering = 0;
  for (auto p = digest.num_pg_by_state.begin();
       p != digest.num_pg_by_state.end();
       ++p) {
    if (p->first & PG_STATE_ACTIVE) {
      active += p->second;
      if (p->first & PG_STATE_CLEAN)
        active_clean += p->second;
    }
    if (p->first & PG_STATE_PEERING)
      peering += p->second;
  }
  mon.cluster_logger->set(l_cluster_num_pg_active_clean, active_clean);
  mon.cluster_logger->set(l_cluster_num_pg_active, active);
  mon.cluster_logger->set(l_cluster_num_pg_peering, peering);

  mon.cluster_logger->set(l_cluster_num_object, digest.pg_sum.stats.sum.num_objects);
  mon.cluster_logger->set(l_cluster_num_object_degraded, digest.pg_sum.stats.sum.num_objects_degraded);
  mon.cluster_logger->set(l_cluster_num_object_misplaced, digest.pg_sum.stats.sum.num_objects_misplaced);
  mon.cluster_logger->set(l_cluster_num_object_unfound, digest.pg_sum.stats.sum.num_objects_unfound);
  mon.cluster_logger->set(l_cluster_num_bytes, digest.pg_sum.stats.sum.num_bytes);
}

void PGStatMonitor::create_pending()
{
  dout(10) << " " << version << dendl;
  pending_digest = digest;
  std::scoped_lock l(lock);
  pending_pool_availability = pool_availability;
}

void PGStatMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  ++version;
  dout(10) << " " << version << dendl;
  bufferlist bl;
  encode(pending_digest, bl, mon.get_quorum_con_features());
  {
    auto& m = get_health_checks_pending_writeable();
    m = pending_health_checks;
  }
  {
    std::scoped_lock l(lock);
    encode(pending_pool_availability, bl);
  }
  put_version(t, version, bl);
  put_last_committed(t, version);
}

version_t PGStatMonitor::get_trim_to() const
{
  if (version > 5) {
    return version - 5;
  }
  return 0;
}

// =========================================================================
// Pure static PGMap state management helpers (production + unit testable)
// =========================================================================

bool PGStatMonitor::ingest_pgstats_into(
  CephContext *cct,
  int from,
  const MPGStats *stats,
  const OSDMap& osdmap,
  const std::map<int64_t, unsigned>& existing_pools,
  const PGMap& pg_map,
  PGMap::Incremental *pending_inc)
{
  const bool exists = osdmap.exists(from);
  if (!exists) {
    lgeneric_subdout(cct, mon, 10) << "pgstat: ignoring pg stats from osd." << from
                                   << ": not in the OSDMap" << dendl;
    return false;
  }

  const bool is_in = osdmap.is_in(from);
  const epoch_t stale_before = osdmap.get_info(from).down_at;

  if (is_in) {
    pending_inc->update_stat(from, stats->osd_stat);
  } else {
    osd_stat_t empty_stat;
    empty_stat.seq = stats->osd_stat.seq;
    pending_inc->update_stat(from, std::move(empty_stat));
  }

  const auto existing_pools_end_it = existing_pools.end();
  const auto pg_map_pg_stat_end_it = pg_map.pg_stat.end();
  for (const auto& p : stats->pg_stat) {
    pg_t pgid = p.first;
    const auto& pg_stats = p.second;

    auto r = existing_pools.find(pgid.pool());
    if (r == existing_pools_end_it) {
      lgeneric_subdout(cct, mon, 15) << "pgstat: got " << pgid
                                     << " reported at " << pg_stats.reported_epoch << ":"
                                     << pg_stats.reported_seq
                                     << " state " << pg_state_string(pg_stats.state)
                                     << " but pool not in " << existing_pools
                                     << dendl;
      continue;
    }
    if (pgid.ps() >= r->second) {
      lgeneric_subdout(cct, mon, 15) << "pgstat: got " << pgid
                                     << " reported at " << pg_stats.reported_epoch << ":"
                                     << pg_stats.reported_seq
                                     << " state " << pg_state_string(pg_stats.state)
                                     << " but > pg_num " << r->second
                                     << dendl;
      continue;
    }
    if (pg_stats.reported_epoch < stale_before) {
      lgeneric_subdout(cct, mon, 15) << "pgstat: got " << pgid << " reported at "
                                     << pg_stats.reported_epoch << ":" << pg_stats.reported_seq
                                     << " but osd." << from << " was marked down at e"
                                     << stale_before << dendl;
      continue;
    }
    const auto q = pg_map.pg_stat.find(pgid);
    if (q != pg_map_pg_stat_end_it &&
        q->second.get_version_pair() > pg_stats.get_version_pair()) {
      lgeneric_subdout(cct, mon, 15) << "pgstat: had " << pgid << " from "
                                     << q->second.reported_epoch << ":"
                                     << q->second.reported_seq << dendl;
      continue;
    }
    if (const auto pq = pending_inc->pg_stat_updates.find(pgid);
        pq != pending_inc->pg_stat_updates.end() &&
        pq->second.get_version_pair() > pg_stats.get_version_pair()) {
      lgeneric_subdout(cct, mon, 15) << "pgstat: got " << pgid << " reported at "
                                     << pg_stats.reported_epoch << ":" << pg_stats.reported_seq
                                     << " but already pending "
                                     << pq->second.reported_epoch << ":"
                                     << pq->second.reported_seq << dendl;
      continue;
    }

    pending_inc->pg_stat_updates.insert_or_assign(pgid, pg_stats);
  }

  for (const auto& p : stats->pool_stat) {
    pending_inc->pool_statfs_updates.insert_or_assign(
      std::make_pair(p.first, from), p.second);
  }
  return true;
}

void PGStatMonitor::apply_delta_stats(
  CephContext *cct,
  PGMap *pg_map,
  PGMap::Incremental *pending_inc)
{
  pending_inc->stamp = ceph_clock_now();
  pending_inc->version = pg_map->version + 1;
  pg_map->apply_incremental(cct, *pending_inc);
  *pending_inc = PGMap::Incremental();
}

void PGStatMonitor::apply_osdmap_update(
  CephContext *cct,
  const OSDMap& osdmap,
  PGMap *pg_map,
  PGMap::Incremental *pending_inc,
  std::map<int64_t, unsigned> *existing_pools)
{
  pending_inc->stamp = ceph_clock_now();
  pending_inc->version = pg_map->version + 1;

  PGMapUpdater::check_osd_map(cct, osdmap, *pg_map, pending_inc);

  existing_pools->clear();
  for (const auto& p : osdmap.get_pools()) {
    (*existing_pools)[p.first] = p.second.get_pg_num();
  }

  set<int> need_check_down_pg_osds;
  PGMapUpdater::check_down_pgs(osdmap, *pg_map, true,
                               need_check_down_pg_osds, pending_inc);

  pg_map->apply_incremental(cct, *pending_inc);
  *pending_inc = PGMap::Incremental();
}

int PGStatMonitor::check_safe_to_destroy(
  const std::set<int>& osds,
  const OSDMap& osdmap,
  const PGMap& pg_map,
  std::set<int> *active_osds,
  std::set<int> *missing_stats,
  std::set<int> *stored_pgs,
  std::set<int> *safe_to_destroy,
  int *affected_pgs,
  std::ostream *ss)
{
  active_osds->clear();
  missing_stats->clear();
  stored_pgs->clear();
  safe_to_destroy->clear();
  *affected_pgs = 0;

  if (pg_map.num_pg_unknown > 0) {
    if (ss) {
      *ss << pg_map.num_pg_unknown << " pgs have unknown state; cannot draw"
          << " any conclusions";
    }
    return -EAGAIN;
  }

  int num_active_clean = 0;
  for (const auto& p : pg_map.num_pg_by_state) {
    unsigned want = PG_STATE_ACTIVE | PG_STATE_CLEAN;
    if ((p.first & want) == want) {
      num_active_clean += p.second;
    }
  }

  for (auto osd : osds) {
    if (!osdmap.exists(osd)) {
      safe_to_destroy->insert(osd);
      continue;
    }
    auto q = pg_map.num_pg_by_osd.find(osd);
    if (q != pg_map.num_pg_by_osd.end()) {
      if (q->second.acting > 0 || q->second.up_not_acting > 0) {
        active_osds->insert(osd);
        *affected_pgs += q->second.acting + q->second.up_not_acting;
        continue;
      }
    }
    if (num_active_clean < pg_map.num_pg) {
      auto p = pg_map.osd_stat.find(osd);
      if (p == pg_map.osd_stat.end() || !osdmap.is_up(osd)) {
        missing_stats->insert(osd);
        continue;
      } else if (p->second.num_pgs > 0) {
        stored_pgs->insert(osd);
        continue;
      }
    }
    safe_to_destroy->insert(osd);
  }

  if (!active_osds->empty() || !missing_stats->empty() || !stored_pgs->empty()) {
    if (ss) {
      if (!safe_to_destroy->empty()) {
        *ss << "OSD(s) " << *safe_to_destroy
            << " are safe to destroy without reducing data durability. ";
      }
      if (!active_osds->empty()) {
        *ss << "OSD(s) " << *active_osds << " have " << *affected_pgs
            << " pgs currently mapped to them. ";
      }
      if (!missing_stats->empty()) {
        *ss << "OSD(s) " << *missing_stats << " have no reported stats, and not all"
            << " PGs are active+clean; we cannot draw any conclusions. ";
      }
      if (!stored_pgs->empty()) {
        *ss << "OSD(s) " << *stored_pgs << " last reported they still store some PG"
            << " data, and not all PGs are active+clean; we cannot be sure they"
            << " aren't still needed.";
      }
    }
    if (!active_osds->empty() || !stored_pgs->empty()) {
      return -EBUSY;
    }
    return -EAGAIN;
  }

  return 0;
}

int PGStatMonitor::compute_reweight(
  const OSDMap& osdmap,
  const PGMap& pg_map,
  int oload,
  double max_change,
  int max_osds,
  bool by_pg,
  const std::set<int64_t> *pools,
  bool no_increasing,
  mempool::osdmap::map<int32_t, uint32_t> *new_weights,
  std::stringstream *ss,
  std::string *out_str,
  ceph::Formatter *f)
{
  return reweight::by_utilization(
    osdmap, pg_map,
    oload,
    max_change,
    max_osds,
    by_pg,
    pools,
    no_increasing,
    new_weights,
    ss, out_str, f);
}

void PGStatMonitor::check_offline_pgs(
  const offline_pg_report::ContainerType& osds,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  offline_pg_report *report)
{
  *report = offline_pg_report();
  report->osds = osds;

  auto in_set = [&osds](int osd) -> bool {
    return std::visit([osd](auto& container) -> bool {
      using T = std::decay_t<decltype(container)>;
      if constexpr (std::is_same_v<T, std::set<int>>) {
        return container.count(osd) > 0;
      } else if constexpr (std::is_same_v<T, std::vector<int>>) {
        return std::find(container.begin(), container.end(), osd) !=
               container.end();
      } else {
        return false;
      }
    }, osds);
  };

  for (const auto& q : pgmap.pg_stat) {
    std::set<int32_t> pg_acting;
    bool found = false;
    if (q.second.state == 0) {
      report->unknown.insert(q.first);
      continue;
    }
    if (q.second.state & PG_STATE_DEGRADED) {
      for (const auto& anm : q.second.avail_no_missing) {
        if (in_set(anm.osd)) {
          found = true;
          continue;
        }
        if (anm.osd != CRUSH_ITEM_NONE) {
          pg_acting.insert(anm.osd);
        }
      }
    } else {
      for (const auto& a : q.second.acting) {
        if (in_set(a)) {
          found = true;
          continue;
        }
        if (a != CRUSH_ITEM_NONE) {
          pg_acting.insert(a);
        }
      }
    }
    if (!found) {
      continue;
    }
    const pg_pool_t *pi = osdmap.get_pg_pool(q.first.pool());
    bool dangerous = false;
    if (!pi) {
      report->bad_no_pool.insert(q.first);
      dangerous = true;
    }
    if (!(q.second.state & PG_STATE_ACTIVE)) {
      report->bad_already_inactive.insert(q.first);
      dangerous = true;
    }
    bool below_min_size = pi && osdmap.num_acting_below_min_size(
      *pi, std::vector<int>(pg_acting.begin(), pg_acting.end()));
    if (below_min_size) {
      report->bad_become_inactive.insert(q.first);
      dangerous = true;
    }
    if (dangerous) {
      report->not_ok.insert(q.first);
    } else {
      report->ok.insert(q.first);
      if (q.second.state & PG_STATE_DEGRADED) {
        report->ok_become_more_degraded.insert(q.first);
      } else {
        report->ok_become_degraded.insert(q.first);
      }
    }
  }
}

void PGStatMonitor::maximize_ok_to_stop_set(
  const std::set<int>& orig_osds,
  unsigned max,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  offline_pg_report *out_report)
{
  check_offline_pgs(orig_osds, osdmap, pgmap, out_report);
  if (orig_osds.empty()) {
    return;
  }
  if (!out_report->ok_to_stop()) {
    return;
  }
  if (orig_osds.size() >= max) {
    return;
  }

  offline_pg_report report;
  std::set<int> osds = orig_osds;
  int parent = *osds.begin();
  std::set<int> children;

  while (true) {
    int r = osdmap.crush->get_immediate_parent_id(parent, &parent);
    if (r < 0) {
      return;
    }

    children.clear();
    r = osdmap.crush->get_all_children(parent, &children);
    if (r < 0) {
      return;
    }

    int failed = 0;
    for (auto o : children) {
      if (o >= 0 && osdmap.is_up(o) && osds.count(o) == 0) {
        osds.insert(o);
        check_offline_pgs(osds, osdmap, pgmap, &report);
        if (!report.ok_to_stop()) {
          osds.erase(o);
          ++failed;
          continue;
        }
        *out_report = report;
        if (osds.size() == max) {
          return;
        }
      }
    }

    if (failed) {
      return;
    }
  }
}

void PGStatMonitor::_update_upgraded_osds(
  const std::vector<int>& orig_osds,
  const std::vector<int>& to_upgrade,
  const std::vector<int>& upgraded,
  const std::vector<int>& version_unknown,
  upgrade_osd_report *report)
{
  *report = upgrade_osd_report();
  report->osds = orig_osds;
  report->ok_upgrade = to_upgrade;
  report->ok_upgraded = upgraded;
  report->bad_no_version = version_unknown;
}

bool PGStatMonitor::_valid_bucket_type_for_upgrade_check(
  std::string_view bucket_type_str)
{
  if (bucket_type_str.empty()) {
    return false;
  }
  return (bucket_type_str == "rack" || bucket_type_str == "chassis" ||
          bucket_type_str == "host" || bucket_type_str == "osd");
}

int PGStatMonitor::_populate_crush_bucket_osds(
  const int item_id,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  std::vector<int>& crush_bucket_osds,
  std::ostream *ss)
{
  int r = 0;
  int btype = osdmap.crush->get_bucket_type(item_id);
  if (btype < 0) {
    btype = 0;
  }
  std::string item_name = osdmap.crush->get_item_name(item_id);
  std::string bucket_type_str = osdmap.crush->get_type_name(btype);
  if (!_valid_bucket_type_for_upgrade_check(bucket_type_str)) {
    ostringstream os;
    os << "crush bucket \"" << item_name << "\" of type "
       << "\"" << bucket_type_str << "\" is incompatible for "
       << "upgradability check; valid types are: 'rack', 'chassis', "
       << "'host' and 'osd'";
    if (ss) {
      *ss << os.str();
    }
    return -ENOTSUP;
  }

  std::vector<std::string> bucket_names;
  if (bucket_type_str == "rack" || bucket_type_str == "chassis") {
    std::list<int> crush_bucket_children;
    if (osdmap.crush->get_children(item_id, &crush_bucket_children) <= 0) {
      ostringstream os;
      os << "crush bucket \"" << item_name << "\" of type: "
         << bucket_type_str << " has no children!";
      if (ss) {
        *ss << os.str();
      }
      return -ENOENT;
    }
    for (const auto& child : crush_bucket_children) {
      bucket_names.push_back(osdmap.crush->get_item_name(child));
    }
  } else if (bucket_type_str == "host" || bucket_type_str == "osd") {
    bucket_names.push_back(item_name);
  }

  struct pgs_per_osd {
    int osd_id;
    size_t num_pgs;
  };
  std::vector<pgs_per_osd> child_bucket_pgs_per_osd;
  for (const auto& name : bucket_names) {
    std::set<int> tmp_bucket_osds;
    r = osdmap.get_osds_by_bucket_name(name, &tmp_bucket_osds);
    if (r < 0) {
      ostringstream os;
      os << "cannot parse crush bucket:\"" << name
         << "\" of type: " << bucket_type_str << ". "
         << "got error code: " << r;
      if (ss) {
        *ss << os.str();
      }
      return r;
    }
    for (const auto& osd : tmp_bucket_osds) {
      child_bucket_pgs_per_osd.push_back({osd, pgmap.get_num_pg_by_osd(osd)});
    }
  }

  std::sort(child_bucket_pgs_per_osd.begin(), child_bucket_pgs_per_osd.end(),
            [](const pgs_per_osd& a, const pgs_per_osd& b) {
    return std::tie(a.num_pgs, a.osd_id) < std::tie(b.num_pgs, b.osd_id);
  });
  crush_bucket_osds.reserve(
    crush_bucket_osds.size() + child_bucket_pgs_per_osd.size());
  for (const auto& item : child_bucket_pgs_per_osd) {
    crush_bucket_osds.push_back(item.osd_id);
  }
  return r;
}

std::optional<std::string> PGStatMonitor::get_osd_metadata(
  const std::string& name,
  int osd)
{
  std::map<std::string, std::string> meta;
  if (mon.osdmon()->load_metadata(osd, meta, nullptr) < 0) {
    return std::nullopt;
  }
  auto p = meta.find(name);
  if (p != meta.end() && !p->second.empty()) {
    return p->second;
  }
  return std::nullopt;
}

void PGStatMonitor::maximize_ok_to_upgrade_set(
  const std::vector<int>& orig_osds,
  unsigned max,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  std::string_view ceph_version_new,
  const std::function<std::optional<std::string>(int)>& get_osd_version,
  upgrade_osd_report *out_osd_report,
  offline_pg_report *out_pg_report,
  std::ostream *ss)
{
  std::vector<int> to_upgrade;
  std::vector<int> upgraded;
  std::vector<int> version_unknown;

  for (const auto& osd : orig_osds) {
    auto ver = get_osd_version(osd);
    if (ver.has_value()) {
      if (*ver != ceph_version_new) {
        to_upgrade.push_back(osd);
      } else {
        upgraded.push_back(osd);
      }
    } else {
      lgeneric_derr(g_ceph_context) << "couldn't determine 'ceph_version_short' for osd." << osd << dendl;
      version_unknown.push_back(osd);
    }
  }

  _update_upgraded_osds(orig_osds, to_upgrade, upgraded,
                        version_unknown, out_osd_report);
  if (!out_osd_report->bad_no_version.empty() ||
      out_osd_report->all_osds_upgraded()) {
    return;
  }
  if (max == 0) {
    _update_upgraded_osds(orig_osds, {}, upgraded,
                          version_unknown, out_osd_report);
    return;
  }

  size_t osd_subset_count = to_upgrade.size();
  std::vector<int> osds = to_upgrade;
  while (true) {
    *out_pg_report = offline_pg_report();
    check_offline_pgs(osds, osdmap, pgmap, out_pg_report);
    if (out_pg_report->ok_to_stop()) {
      if (osd_subset_count > max) {
        osd_subset_count = max;
        osds.resize(osd_subset_count);
        continue;
      }
      _update_upgraded_osds(orig_osds, osds, upgraded,
                            version_unknown, out_osd_report);
      if (out_osd_report->ok_to_upgrade()) {
        break;
      }
    }
    if (osd_subset_count == 1) {
      osds.clear();
      _update_upgraded_osds(orig_osds, osds, upgraded,
                            version_unknown, out_osd_report);
      return;
    }
    osd_subset_count = std::max<size_t>(
      1, static_cast<size_t>(osd_subset_count * UPGRADE_CHECK_CONVERGENCE_FACTOR));
    osds.resize(osd_subset_count);
  }

  if (osds.size() == max) {
    return;
  }

  if (osds.size() < max && osds.size() < to_upgrade.size()) {
    osds.reserve(std::min<size_t>(max, to_upgrade.size()));
    for (size_t i = osd_subset_count;
         i < to_upgrade.size() && osds.size() < max;
         ++i) {
      int candidate = to_upgrade[i];
      osds.push_back(candidate);
      offline_pg_report _pg_report;
      check_offline_pgs(osds, osdmap, pgmap, &_pg_report);
      if (_pg_report.ok_to_stop()) {
        upgrade_osd_report _osd_report;
        _update_upgraded_osds(orig_osds, osds, upgraded,
                              version_unknown, &_osd_report);
        if (_osd_report.ok_to_upgrade()) {
          *out_pg_report = std::move(_pg_report);
          *out_osd_report = std::move(_osd_report);
          continue;
        }
      }
      osds.pop_back();
    }
  }
}

void PGStatMonitor::_maximize_ok_to_upgrade_set(
  const std::vector<int>& orig_osds,
  unsigned max,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  std::string_view ceph_version_new,
  upgrade_osd_report *out_osd_report,
  offline_pg_report *out_pg_report,
  std::ostream *ss)
{
  maximize_ok_to_upgrade_set(
    orig_osds, max, osdmap, pgmap, ceph_version_new,
    [this](int osd) { return get_osd_metadata("ceph_version_short", osd); },
    out_osd_report, out_pg_report, ss);
}

// =========================================================================
// Leader lifecycle, OSDMap notification, and periodic digest commits
// =========================================================================

bool PGStatMonitor::should_reset_leader_state(
  bool is_leader,
  epoch_t current_epoch,
  epoch_t *active_leader_epoch)
{
  if (!is_leader) {
    *active_leader_epoch = 0;
    return false;
  }
  if (*active_leader_epoch != current_epoch) {
    *active_leader_epoch = current_epoch;
    return true;
  }
  return false;
}

void PGStatMonitor::on_active()
{
  update_logger();
  if (!should_reset_leader_state(mon.is_leader(), mon.get_epoch(),
                                 &active_leader_epoch)) {
    return;
  }
  pgmap_ready = false;
  reported_osds.clear();
  osd_mon_rank.clear();
  active_since = ceph_clock_now();
  last_digest_propose = utime_t();
  pg_map = PGMap();
  pending_inc = PGMap::Incremental();
  existing_pools.clear();

  notify_osdmap(mon.osdmon()->osdmap);

  std::set<int32_t> up_osds;
  mon.osdmon()->osdmap.get_up_osds(up_osds);
  if (up_osds.empty()) {
    pgmap_ready = true;
  }
}

void PGStatMonitor::on_restart()
{
  active_leader_epoch = 0;
}

void PGStatMonitor::notify_osdmap(const OSDMap& osdmap)
{
  if (!mon.is_leader()) {
    return;
  }
  dout(10) << __func__ << " osdmap e" << osdmap.get_epoch() << dendl;
  apply_osdmap_update(g_ceph_context, osdmap, &pg_map, &pending_inc, &existing_pools);
  digest_dirty = true;
}

void PGStatMonitor::update_delta_stats()
{
  apply_delta_stats(g_ceph_context, &pg_map, &pending_inc);
}

void PGStatMonitor::maybe_ready(int32_t osd_id)
{
  if (pgmap_ready) {
    return;
  }
  reported_osds.insert(osd_id);
  std::set<int32_t> up_osds;
  mon.osdmon()->osdmap.get_up_osds(up_osds);

  std::set<int32_t> unreported;
  std::set_difference(up_osds.begin(), up_osds.end(),
                      reported_osds.begin(), reported_osds.end(),
                      std::inserter(unreported, unreported.begin()));
  if (unreported.empty()) {
    dout(4) << __func__ << " all " << up_osds.size()
            << " up OSDs have reported; PGMap is ready" << dendl;
    pgmap_ready = true;
    reported_osds.clear();
    maybe_propose_digest();
  }
}

void PGStatMonitor::maybe_propose_digest()
{
  if (!mon.is_leader() || !is_writeable()) {
    return;
  }

  update_delta_stats();

  const OSDMap& osdmap = mon.osdmon()->osdmap;
  pg_map.get_rules_avail(osdmap, &pg_map.avail_space_by_rule);
  pg_map.calc_osd_sum_by_class(osdmap);
  pg_map.calc_purged_snaps();
  pg_map.get_unavailable_pg_in_pool_map(osdmap);
  pending_digest = static_cast<const PGMapDigest&>(pg_map);

  pending_health_checks.clear();
  pg_map.get_health_checks(g_ceph_context, osdmap, &pending_health_checks);

  if (should_calc_pool_availability()) {
    calc_pool_availability();
  }

  mon.clog->debug() << "pgmap v" << pg_map.version << ": " << pg_map;
  digest_dirty = false;
  last_digest_propose = ceph_clock_now();
  propose_pending();
}

void PGStatMonitor::tick()
{
  if (!mon.is_leader()) {
    return;
  }
  if (!pgmap_ready) {
    double report_interval = g_conf().get_val<double>("osd_mon_report_interval");
    double grace = std::max(20.0, report_interval * 4.0);
    if (ceph_clock_now() - active_since > grace) {
      dout(1) << "Giving up on OSDs that haven't reported yet, committing potentially incomplete PG digest"
              << dendl;
      pgmap_ready = true;
      reported_osds.clear();
    } else {
      return;
    }
  }

  bool avail_due = should_calc_pool_availability();
  bool has_updates = !pending_inc.empty() || digest_dirty || avail_due;
  if (has_updates && is_writeable()) {
    maybe_propose_digest();
  }
}

bool PGStatMonitor::send_to_osd(int osd, Message *m)
{
  int hint_rank = -1;
  auto it = osd_mon_rank.find(osd);
  if (it != osd_mon_rank.end()) {
    hint_rank = it->second;
  }
  return mon.send_to_osd(osd, m, hint_rank);
}

// =========================================================================
// Message dispatch (preprocess_query / prepare_update)
// =========================================================================

bool PGStatMonitor::preprocess_query(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_PGSTATS:
    return preprocess_pg_stats(op);
  case CEPH_MSG_STATFS:
    return preprocess_statfs(op);
  case MSG_GETPOOLSTATS:
    return preprocess_getpoolstats(op);
  case MSG_MON_COMMAND:
    try {
      return preprocess_command(op);
    } catch (const bad_cmd_get& e) {
      mon.reply_command(op, -EINVAL, e.what(), get_last_committed());
      return true;
    }
  default:
    mon.no_reply(op);
    derr << "Unhandled message type " << m->get_type() << dendl;
    return true;
  }
}

bool PGStatMonitor::prepare_update(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  mon.no_reply(op);
  derr << "Unexpected message type in prepare_update: " << m->get_type() << dendl;
  return false;
}

bool PGStatMonitor::preprocess_pg_stats(MonOpRequestRef op)
{
  op->mark_pgmon_event(__func__);
  auto m = op->get_req<MPGStats>();
  auto session = op->get_session();
  if (!session) {
    mon.no_reply(op);
    return true;
  }
  if (!session->is_capable("pg", MON_CAP_W)) {
    dout(0) << "MPGStats received from entity with insufficient caps "
            << session->caps << dendl;
    mon.no_reply(op);
    return true;
  }
  if (!m->get_orig_source().is_osd()) {
    dout(0) << "MPGStats received from non-osd " << m->get_orig_source() << dendl;
    mon.no_reply(op);
    return true;
  }
  if (m->fsid != mon.monmap->fsid) {
    dout(0) << __func__ << " on fsid "
            << m->fsid << " != " << mon.monmap->fsid << dendl;
    mon.no_reply(op);
    return true;
  }

  if (!mon.is_leader()) {
    mon.forward_request_leader(op);
    return true;
  }

  const int from = m->get_orig_source().num();
  if (ingest_pgstats_into(g_ceph_context, from, m, mon.osdmon()->osdmap,
                          existing_pools, pg_map, &pending_inc)) {
    if (session->proxy_con) {
      int r = mon.monmap->get_rank(session->proxy_con->get_peer_addrs());
      if (r >= 0) {
        osd_mon_rank[from] = r;
      }
    } else {
      osd_mon_rank[from] = mon.rank;
    }
    digest_dirty = true;
    maybe_ready(from);
  }

  // Always notify forwarding peon to clean up routed_requests
  mon.no_reply(op);
  return true;
}

bool PGStatMonitor::preprocess_getpoolstats(MonOpRequestRef op)
{
  op->mark_pgmon_event(__func__);
  auto m = op->get_req<MGetPoolStats>();
  auto session = op->get_session();
  if (!session)
    return true;
  if (!session->is_capable("pg", MON_CAP_R)) {
    dout(0) << "MGetPoolStats received from entity with insufficient caps "
            << session->caps << dendl;
    return true;
  }
  if (m->fsid != mon.monmap->fsid) {
    dout(0) << __func__ << " on fsid "
            << m->fsid << " != " << mon.monmap->fsid << dendl;
    return true;
  }
  epoch_t ver = get_last_committed();
  auto reply = new MGetPoolStatsReply(m->fsid, m->get_tid(), ver);
  reply->per_pool = digest.use_per_pool_stats();
  for (const auto& pool_name : m->pools) {
    const auto pool_id = mon.osdmon()->osdmap.lookup_pg_pool_name(pool_name);
    if (pool_id == -ENOENT)
      continue;
    auto pool_stat = get_pool_stat(pool_id);
    if (!pool_stat)
      continue;
    reply->pool_stats[pool_name] = *pool_stat;
  }
  mon.send_reply(op, reply);
  return true;
}

bool PGStatMonitor::preprocess_statfs(MonOpRequestRef op)
{
  op->mark_pgmon_event(__func__);
  auto statfs = op->get_req<MStatfs>();
  auto session = op->get_session();

  if (!session)
    return true;
  if (!session->is_capable("pg", MON_CAP_R)) {
    dout(0) << "MStatfs received from entity with insufficient privileges "
            << session->caps << dendl;
    return true;
  }
  if (statfs->fsid != mon.monmap->fsid) {
    dout(0) << __func__ << " on fsid " << statfs->fsid
            << " != " << mon.monmap->fsid << dendl;
    return true;
  }
  const auto& pool = statfs->data_pool;
  if (pool && !mon.osdmon()->osdmap.have_pg_pool(*pool)) {
    dout(1) << __func__ << " on removed pool " << *pool << dendl;
    return true;
  }
  dout(10) << __func__ << " " << *statfs
           << " from " << statfs->get_orig_source() << dendl;
  epoch_t ver = get_last_committed();
  auto reply = new MStatfsReply(statfs->fsid, statfs->get_tid(), ver);
  reply->h.st = get_statfs(mon.osdmon()->osdmap, pool);
  mon.send_reply(op, reply);
  return true;
}

// =========================================================================
// Full-PGMap command handlers (leader only; peons forward to leader)
// =========================================================================

bool PGStatMonitor::preprocess_command(MonOpRequestRef op)
{
  if (!mon.is_leader()) {
    mon.forward_request_leader(op);
    return true;
  }

  auto m = op->get_req<MMonCommand>();
  cmdmap_t cmdmap;
  stringstream ss;
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
    return true;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);
  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  std::unique_ptr<Formatter> f(Formatter::create(format));

  // Ensure pending_inc is applied before reading pg_map for up-to-date answers
  if (!pending_inc.empty()) {
    update_delta_stats();
  }

  const OSDMap& osdmap = mon.osdmon()->osdmap;
  bufferlist rdata;
  int r = 0;

  if (prefix == "pg scrub" ||
      prefix == "pg repair" ||
      prefix == "pg deep-scrub") {
    string scrubop = prefix.substr(3, string::npos);
    pg_t pgid;
    spg_t spgid;
    string pgidstr;
    cmd_getval(cmdmap, "pgid", pgidstr);
    if (!pgid.parse(pgidstr.c_str())) {
      ss << "invalid pgid '" << pgidstr << "'";
      mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
      return true;
    }
    if (!osdmap.pg_exists(pgid)) {
      ss << "pg " << pgid << " does not exist";
      mon.reply_command(op, -ENOENT, ss.str(), get_last_committed());
      return true;
    }
    int acting_primary = -1;
    epoch_t epoch = osdmap.get_epoch();
    if (!osdmap.get_primary_shard(pgid, &acting_primary, &spgid) ||
        acting_primary == -1) {
      ss << "pg " << pgid << " has no primary osd";
      mon.reply_command(op, -EAGAIN, ss.str(), get_last_committed());
      return true;
    }
    std::vector<spg_t> pgs = { spgid };
    auto msg = new MOSDScrub2(mon.monmap->fsid, epoch, pgs,
                              scrubop == "repair", scrubop == "deep-scrub");
    if (!send_to_osd(acting_primary, msg)) {
      ss << "pg " << pgid << " primary osd." << acting_primary
         << " is not currently connected";
      mon.reply_command(op, -EAGAIN, ss.str(), get_last_committed());
      return true;
    }
    ss << "instructing pg " << spgid << " on osd." << acting_primary
       << " to " << scrubop;
    mon.reply_command(op, 0, ss.str(), get_last_committed());
    return true;
  } else if (prefix == "osd scrub" ||
             prefix == "osd deep-scrub" ||
             prefix == "osd repair") {
    string whostr;
    cmd_getval(cmdmap, "who", whostr);
    std::vector<string> pvec;
    get_str_vec(prefix, pvec);

    std::set<int> osds;
    if (whostr == "*" || whostr == "all" || whostr == "any") {
      for (int i = 0; i < osdmap.get_max_osd(); i++) {
        if (osdmap.is_up(i)) {
          osds.insert(i);
        }
      }
    } else {
      long osd = parse_osd_id(whostr.c_str(), &ss);
      if (osd < 0) {
        ss << "invalid osd '" << whostr << "'";
        mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
        return true;
      }
      if (osdmap.is_up(osd)) {
        osds.insert(osd);
      }
      if (osds.empty()) {
        ss << "osd." << osd << " is not up";
        mon.reply_command(op, -EAGAIN, ss.str(), get_last_committed());
        return true;
      }
    }

    if (osds.empty()) {
      ss << "no up osds to " << pvec.back();
      mon.reply_command(op, 0, ss.str(), get_last_committed());
      return true;
    }

    std::set<int> sent_osds, failed_osds;
    epoch_t epoch = osdmap.get_epoch();
    for (auto osd : osds) {
      std::vector<spg_t> spgs;
      auto p = pg_map.pg_by_osd.find(osd);
      if (p != pg_map.pg_by_osd.end()) {
        for (auto pgid : p->second) {
          int primary = -1;
          spg_t spg;
          if (osdmap.get_primary_shard(pgid, &primary, &spg) &&
              primary == osd) {
            spgs.push_back(spg);
          }
        }
      }
      auto msg = new MOSDScrub2(mon.monmap->fsid, epoch, spgs,
                                pvec.back() == "repair",
                                pvec.back() == "deep-scrub");
      if (!send_to_osd(osd, msg)) {
        failed_osds.insert(osd);
      } else {
        sent_osds.insert(osd);
      }
    }
    if (failed_osds.size() == osds.size()) {
      ss << "failed to instruct osd(s) " << osds << " to " << pvec.back()
         << " (not connected)";
      r = -EAGAIN;
    } else {
      ss << "instructed osd(s) " << sent_osds << " to " << pvec.back();
      if (!failed_osds.empty()) {
        ss << "; osd(s) " << failed_osds << " were not connected";
      }
      r = 0;
    }
    mon.reply_command(op, r, ss.str(), get_last_committed());
    return true;
  } else if (prefix == "osd pool scrub" ||
             prefix == "osd pool deep-scrub" ||
             prefix == "osd pool repair") {
    std::vector<string> pool_names;
    cmd_getval(cmdmap, "who", pool_names);
    if (pool_names.empty()) {
      ss << "must specify one or more pool names";
      mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
      return true;
    }
    epoch_t epoch = osdmap.get_epoch();
    std::map<int32_t, std::vector<spg_t>> spgs_by_primary;
    for (const auto& pool_name : pool_names) {
      auto pool_id = osdmap.lookup_pg_pool_name(pool_name);
      if (pool_id < 0) {
        ss << "unrecognized pool '" << pool_name << "'";
        mon.reply_command(op, -ENOENT, ss.str(), get_last_committed());
        return true;
      }
      auto pool_targets = collect_pool_scrub_targets(
        osdmap, pool_id, osdmap.get_pg_num(pool_id));
      for (auto& [primary, spgs] : pool_targets) {
        auto& dst = spgs_by_primary[primary];
        dst.insert(dst.end(), spgs.begin(), spgs.end());
      }
    }
    if (spgs_by_primary.empty()) {
      std::string_view op_name = (prefix == "osd pool repair") ? "repair" :
                                 (prefix == "osd pool deep-scrub") ? "deep-scrub" : "scrub";
      ss << "no acting osds to " << op_name << " in pool(s) " << pool_names;
      mon.reply_command(op, 0, ss.str(), get_last_committed());
      return true;
    }
    for (auto& it : spgs_by_primary) {
      auto primary = it.first;
      auto msg = new MOSDScrub2(mon.monmap->fsid, epoch, it.second,
                                prefix == "osd pool repair",
                                prefix == "osd pool deep-scrub");
      if (!send_to_osd(primary, msg)) {
        ss << "osd." << primary << " is not currently connected";
        mon.reply_command(op, -EAGAIN, ss.str(), get_last_committed());
        return true;
      }
    }
    mon.reply_command(op, 0, "", get_last_committed());
    return true;
  } else if (prefix == "osd test-reweight-by-pg" ||
             prefix == "osd test-reweight-by-utilization") {
    bool by_pg = (prefix == "osd test-reweight-by-pg");
    int64_t oload = cmd_getval_or<int64_t>(cmdmap, "oload", 120);
    std::set<int64_t> pools;
    std::vector<string> poolnames;
    cmd_getval(cmdmap, "pools", poolnames);
    for (const auto& poolname : poolnames) {
      int64_t pool = osdmap.lookup_pg_pool_name(poolname);
      if (pool < 0) {
        ss << "pool '" << poolname << "' does not exist";
        mon.reply_command(op, -ENOENT, ss.str(), get_last_committed());
        return true;
      }
      pools.insert(pool);
    }
    double max_change = g_conf().get_val<double>("mon_reweight_max_change");
    cmd_getval(cmdmap, "max_change", max_change);
    if (max_change <= 0.0) {
      ss << "max_change " << max_change << " must be positive";
      mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
      return true;
    }
    int64_t max_osds = g_conf().get_val<int64_t>("mon_reweight_max_osds");
    cmd_getval(cmdmap, "max_osds", max_osds);
    if (max_osds <= 0) {
      ss << "max_osds " << max_osds << " must be positive";
      mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
      return true;
    }
    bool no_increasing = false;
    cmd_getval_compat_cephbool(cmdmap, "no_increasing", no_increasing);
    string out_str;
    mempool::osdmap::map<int32_t, uint32_t> new_weights;
    r = compute_reweight(osdmap, oload, max_change, max_osds, by_pg,
                         pools.empty() ? nullptr : &pools,
                         no_increasing, &new_weights, &ss, &out_str, f.get());
    if (f) {
      f->flush(rdata);
    } else {
      rdata.append(out_str);
    }
    if (r < 0) {
      ss << "FAILED " << (by_pg ? "reweight-by-pg" : "reweight-by-utilization");
      mon.reply_command(op, r, ss.str(), rdata, get_last_committed());
    } else {
      ss << "no change";
      mon.reply_command(op, 0, ss.str(), rdata, get_last_committed());
    }
    return true;
  } else if (prefix == "osd df") {
    string method, filter;
    cmd_getval(cmdmap, "output_method", method);
    cmd_getval(cmdmap, "filter", filter);
    stringstream rs;
    if (!filter.empty() &&
        osdmap.lookup_pg_pool_name(filter) < 0 &&
        !osdmap.crush->class_exists(filter) &&
        !osdmap.crush->name_exists(filter)) {
      rs << "'" << filter << "' not a pool, crush node or device class name";
      mon.reply_command(op, -EINVAL, rs.str(), get_last_committed());
      return true;
    }
    print_osd_utilization(osdmap, pg_map, ss, f.get(), method == "tree", filter);
    rdata.append(ss);
    mon.reply_command(op, 0, rs.str(), rdata, get_last_committed());
    return true;
  } else if (prefix == "osd pool stats") {
    string pool_name;
    cmd_getval(cmdmap, "pool_name", pool_name);
    int64_t poolid = -ENOENT;
    bool one_pool = false;
    if (!pool_name.empty()) {
      poolid = osdmap.lookup_pg_pool_name(pool_name);
      if (poolid < 0) {
        ss << "unrecognized pool '" << pool_name << "'";
        mon.reply_command(op, -ENOENT, ss.str(), get_last_committed());
        return true;
      }
      one_pool = true;
    }
    stringstream rs;
    if (f) {
      f->open_array_section("pool_stats");
    } else if (osdmap.get_pools().empty()) {
      ss << "there are no pools!";
      mon.reply_command(op, 0, ss.str(), rdata, get_last_committed());
      return true;
    }
    for (const auto& p : osdmap.get_pools()) {
      if (!one_pool) {
        poolid = p.first;
      }
      pg_map.dump_pool_stats_and_io_rate(poolid, osdmap, f.get(), &rs);
      if (one_pool) {
        break;
      }
    }
    if (f) {
      f->close_section();
      f->flush(rdata);
    } else {
      rdata.append(rs.str());
    }
    mon.reply_command(op, 0, ss.str(), rdata, get_last_committed());
    return true;
  } else if (prefix == "osd safe-to-destroy") {
    std::vector<string> ids;
    cmd_getval(cmdmap, "ids", ids);
    std::set<int> osds;
    r = osdmap.parse_osd_id_list(ids, &osds, &ss);
    if (!r && osds.empty()) {
      ss << "must specify one or more OSDs";
      r = -EINVAL;
    }
    if (r < 0) {
      mon.reply_command(op, r, ss.str(), get_last_committed());
      return true;
    }
    std::set<int> active_osds, missing_stats, stored_pgs, safe_to_destroy;
    int affected_pgs = 0;
    r = check_safe_to_destroy(osds, osdmap, &active_osds, &missing_stats,
                              &stored_pgs, &safe_to_destroy, &affected_pgs, &ss);
    if (r == -EAGAIN && pg_map.num_pg_unknown > 0) {
      mon.reply_command(op, r, ss.str(), get_last_committed());
      return true;
    }
    if (!r) {
      ss << "OSD(s) " << osds << " are safe to destroy without reducing data"
         << " durability.";
    }
    if (f) {
      f->open_object_section("osd_status");
      f->open_array_section("safe_to_destroy");
      for (auto i : safe_to_destroy)
        f->dump_int("osd", i);
      f->close_section();
      f->open_array_section("active");
      for (auto i : active_osds)
        f->dump_int("osd", i);
      f->close_section();
      f->open_array_section("missing_stats");
      for (auto i : missing_stats)
        f->dump_int("osd", i);
      f->close_section();
      f->open_array_section("stored_pgs");
      for (auto i : stored_pgs)
        f->dump_int("osd", i);
      f->close_section();
      f->close_section();
      f->flush(rdata);
      r = 0;
      ss.str("");
    }
    mon.reply_command(op, r, ss.str(), rdata, get_last_committed());
    return true;
  } else if (prefix == "osd ok-to-stop") {
    std::vector<string> ids;
    cmd_getval(cmdmap, "ids", ids);
    std::set<int> osds;
    int64_t max = 1;
    cmd_getval(cmdmap, "max", max);
    r = osdmap.parse_osd_id_list(ids, &osds, &ss);
    if (!r && osds.empty()) {
      ss << "must specify one or more OSDs";
      r = -EINVAL;
    }
    if (max < static_cast<int64_t>(osds.size())) {
      max = static_cast<int64_t>(osds.size());
    }
    int64_t max_possible = std::max<int64_t>(osds.size(), osdmap.get_max_osd());
    if (max > max_possible) {
      max = max_possible;
    }
    if (static_cast<uint64_t>(max) > std::numeric_limits<unsigned>::max()) {
      max = std::numeric_limits<unsigned>::max();
    }
    if (r < 0) {
      mon.reply_command(op, r, ss.str(), get_last_committed());
      return true;
    }
    offline_pg_report out_report;
    maximize_ok_to_stop_set(osds, static_cast<unsigned>(max), osdmap, pg_map, &out_report);
    if (!f) {
      f.reset(Formatter::create("json"));
    }
    f->dump_object("ok_to_stop", out_report);
    f->flush(rdata);
    rdata.append("\n");
    if (!out_report.unknown.empty()) {
      ss << out_report.unknown.size() << " pgs have unknown state; "
         << "cannot draw any conclusions";
      mon.reply_command(op, -EAGAIN, ss.str(), rdata, get_last_committed());
      return true;
    }
    if (!out_report.ok_to_stop()) {
      ss << "unsafe to stop osd(s) at this time (" << out_report.not_ok.size()
         << " PGs are or would become offline)";
      mon.reply_command(op, -EBUSY, ss.str(), rdata, get_last_committed());
    } else {
      mon.reply_command(op, 0, ss.str(), rdata, get_last_committed());
    }
    return true;
  } else if (prefix == "osd ok-to-upgrade") {
    std::string crush_bucket_name;
    cmd_getval(cmdmap, "crush_bucket", crush_bucket_name);
    std::string ceph_version;
    cmd_getval(cmdmap, "ceph_version", ceph_version);
    int64_t max = 0;
    cmd_getval(cmdmap, "max", max);
    if (max < 0) {
      ss << "Invalid 'max' value: " << max << ". 'max' must be non-negative.";
      mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
      return true;
    }
    std::regex ceph_version_pattern(
      R"(^(\d+)\.(\d+)\.(\d+)-(\d+)(-g[0-9a-f]+|\.el\d+[a-z]+)$)");
    std::smatch matches;
    if (!std::regex_match(ceph_version, matches, ceph_version_pattern)) {
      ss << "Invalid Ceph version (short) format. The format to use is the"
         << " same as 'ceph_version_short' found in OSD metadata."
         << " Examples: \"20.3.0-3803-g63ca1ffb5a2\", \"20.1.0-144.el9cp\".";
      mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
      return true;
    }
    if (!osdmap.crush->name_exists(crush_bucket_name)) {
      ss << "\"" << crush_bucket_name << "\" does not exist";
      mon.reply_command(op, -ENOENT, ss.str(), get_last_committed());
      return true;
    }
    int id = osdmap.crush->get_item_id(crush_bucket_name);
    std::vector<int> osds_in_crush_bucket;
    r = _populate_crush_bucket_osds(id, osdmap, pg_map, osds_in_crush_bucket, &ss);
    if (r < 0) {
      mon.reply_command(op, r, ss.str(), get_last_committed());
      return true;
    }
    if (osds_in_crush_bucket.empty()) {
      ss << "no osds found in crush bucket: \"" << crush_bucket_name << "\"";
      mon.reply_command(op, -ENOENT, ss.str(), get_last_committed());
      return true;
    }
    if (max == 0 || static_cast<uint64_t>(max) > osds_in_crush_bucket.size()) {
      max = static_cast<int64_t>(osds_in_crush_bucket.size());
    }
    upgrade_osd_report osd_upgrade_report;
    offline_pg_report pg_offline_report;
    _maximize_ok_to_upgrade_set(
      osds_in_crush_bucket, static_cast<unsigned>(max), osdmap, pg_map, ceph_version,
      &osd_upgrade_report, &pg_offline_report, &ss);
    if (!f) {
      f.reset(Formatter::create("json"));
    }
    f->dump_object("ok_to_upgrade", osd_upgrade_report);
    f->flush(rdata);
    rdata.append("\n");
    if (!osd_upgrade_report.ok_to_upgrade()) {
      if (!pg_offline_report.unknown.empty()) {
        ss << pg_offline_report.unknown.size() << " pgs have unknown state; "
           << "cannot draw any conclusions at this time; re-try after pgs "
           << "transition to known states";
        mon.reply_command(op, -EBUSY, ss.str(), rdata, get_last_committed());
      } else if (!osd_upgrade_report.bad_no_version.empty()) {
        ss << osd_upgrade_report.bad_no_version.size()
           << " osds have unknown version; cannot draw any conclusions";
        mon.reply_command(op, -EAGAIN, ss.str(), rdata, get_last_committed());
      } else if (osd_upgrade_report.all_osds_upgraded()) {
        ss << "all " << osds_in_crush_bucket.size()
           << " osd(s) are running the new Ceph version("
           << ceph_version << ")";
        mon.reply_command(op, 0, ss.str(), rdata, get_last_committed());
      } else {
        ss << "unsafe to upgrade OSD(s) at this time (one or more"
           << " PG(s) will become offline if any OSD out of the "
           << osds_in_crush_bucket.size() << " in CRUSH bucket '"
           << crush_bucket_name << "' is stopped)";
        mon.reply_command(op, -EBUSY, ss.str(), rdata, get_last_committed());
      }
    } else {
      mon.reply_command(op, 0, ss.str(), rdata, get_last_committed());
    }
    return true;
  } else if (prefix == "pg force-recovery" ||
             prefix == "pg force-backfill" ||
             prefix == "pg cancel-force-recovery" ||
             prefix == "pg cancel-force-backfill" ||
             prefix == "osd pool force-recovery" ||
             prefix == "osd pool force-backfill" ||
             prefix == "osd pool cancel-force-recovery" ||
             prefix == "osd pool cancel-force-backfill") {
    std::vector<string> vs;
    get_str_vec(prefix, vs);
    auto& granularity = vs.front();
    auto& forceop = vs.back();
    std::vector<pg_t> pgs;

    int actual_op = 0;
    if (forceop == "force-recovery") {
      actual_op = OFR_RECOVERY;
    } else if (forceop == "force-backfill") {
      actual_op = OFR_BACKFILL;
    } else if (forceop == "cancel-force-backfill") {
      actual_op = OFR_BACKFILL | OFR_CANCEL;
    } else if (forceop == "cancel-force-recovery") {
      actual_op = OFR_RECOVERY | OFR_CANCEL;
    }

    std::set<pg_t> candidates;
    if (granularity == "pg") {
      std::vector<string> pgids;
      cmd_getval(cmdmap, "pgid", pgids);
      for (const auto& i : pgids) {
        pg_t pgid;
        if (!pgid.parse(i.c_str())) {
          ss << "invalid pgid '" << i << "'; ";
          r = -EINVAL;
          continue;
        }
        candidates.insert(pgid);
      }
    } else {
      std::vector<string> pool_names;
      cmd_getval(cmdmap, "who", pool_names);
      if (pool_names.empty()) {
        ss << "must specify one or more pool names";
        mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
        return true;
      }
      for (const auto& pool_name : pool_names) {
        auto pool_id = osdmap.lookup_pg_pool_name(pool_name);
        if (pool_id < 0) {
          ss << "unrecognized pool '" << pool_name << "'";
          mon.reply_command(op, -ENOENT, ss.str(), get_last_committed());
          return true;
        }
        auto pool_pg_num = osdmap.get_pg_num(pool_id);
        for (int i = 0; i < pool_pg_num; i++) {
          candidates.insert({(unsigned int)i, (uint64_t)pool_id});
        }
      }
    }

    for (const auto& i : candidates) {
      auto it = pg_map.pg_stat.find(i);
      if (it == pg_map.pg_stat.end()) {
        ss << "pg " << i << " does not exist; ";
        r = -ENOENT;
        continue;
      }
      auto state = it->second.state;
      switch (actual_op) {
      case OFR_RECOVERY:
        if ((state & (PG_STATE_DEGRADED |
                      PG_STATE_RECOVERY_WAIT |
                      PG_STATE_RECOVERING)) == 0) {
          ss << "pg " << i << " doesn't require recovery; ";
          continue;
        } else if (state & PG_STATE_FORCED_RECOVERY) {
          ss << "pg " << i << " recovery already forced; ";
          r = -EINVAL;
          continue;
        }
        break;
      case OFR_BACKFILL:
        if ((state & (PG_STATE_DEGRADED |
                      PG_STATE_BACKFILL_WAIT |
                      PG_STATE_BACKFILLING)) == 0) {
          ss << "pg " << i << " doesn't require backfilling; ";
          continue;
        } else if (state & PG_STATE_FORCED_BACKFILL) {
          ss << "pg " << i << " backfill already forced; ";
          r = -EINVAL;
          continue;
        }
        break;
      case OFR_BACKFILL | OFR_CANCEL:
        if ((state & PG_STATE_FORCED_BACKFILL) == 0) {
          ss << "pg " << i << " backfill not forced; ";
          continue;
        }
        break;
      case OFR_RECOVERY | OFR_CANCEL:
        if ((state & PG_STATE_FORCED_RECOVERY) == 0) {
          ss << "pg " << i << " recovery not forced; ";
          continue;
        }
        break;
      default:
        ceph_abort_msg("actual_op value is not supported");
      }
      pgs.push_back(i);
    }

    if (!pgs.empty()) {
      r = 0;
    }

    std::map<int, std::vector<spg_t>> osdpgs;
    for (const auto& pgid : pgs) {
      int primary;
      spg_t spg;
      if (osdmap.get_primary_shard(pgid, &primary, &spg)) {
        osdpgs[primary].push_back(spg);
      }
    }
    for (auto& i : osdpgs) {
      if (osdmap.is_up(i.first)) {
        auto msg = new MOSDForceRecovery(mon.monmap->fsid, i.second, actual_op);
        if (!send_to_osd(i.first, msg)) {
          ss << "osd." << i.first << " is not currently connected; ";
          r = -EAGAIN;
          continue;
        }
        ss << "instructing pg(s) " << i.second << " on osd." << i.first
           << " to " << forceop << "; ";
      }
    }
    mon.reply_command(op, r, ss.str(), get_last_committed());
    return true;
  } else {
    r = dispatch_pg_map_command(prefix, cmdmap, pg_map, osdmap,
                                pgmap_ready, format, &ss, &rdata);
    if (r != -EOPNOTSUPP) {
      mon.reply_command(op, r, ss.str(), rdata, get_last_committed());
      return true;
    }
  }

  ss << "No handler found for '" << prefix << "'";
  mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
  return true;
}

int PGStatMonitor::dispatch_pg_map_command(
  const std::string& prefix,
  const cmdmap_t& cmdmap,
  const PGMap& pg_map,
  const OSDMap& osdmap,
  bool pgmap_ready,
  const std::string& format,
  std::stringstream *ss,
  bufferlist *rdata)
{
  std::unique_ptr<Formatter> f(Formatter::create(format));
  if ((prefix == "pg dump_json" || prefix == "pg dump_pools_json") && !f) {
    f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
  }
  const bool skip_pg_info_wrapper =
    (prefix == "pg debug" || prefix == "pg getmap");

  if (!pgmap_ready) {
    *ss << "Warning: due to ceph-mon restart/failover, some PG states may not be up to date\n";
  }
  if (f && !skip_pg_info_wrapper) {
    f->open_object_section("pg_info");
    f->dump_bool("pg_ready", pgmap_ready);
  }

  int r = process_pg_map_command(prefix, cmdmap, pg_map, osdmap,
                                 f.get(), ss, rdata);

  if (f && !skip_pg_info_wrapper) {
    f->close_section();
  }
  if (r != -EOPNOTSUPP && f && !skip_pg_info_wrapper) {
    f->flush(*rdata);
  }
  return r;
}

std::map<int32_t, std::vector<spg_t>> PGStatMonitor::collect_pool_scrub_targets(
  const OSDMap& osdmap,
  int64_t pool_id,
  int pool_pg_num)
{
  std::map<int32_t, std::vector<spg_t>> spgs_by_primary;
  for (int i = 0; i < pool_pg_num; i++) {
    pg_t pg(i, pool_id);
    int primary = -1;
    spg_t spg;
    if (osdmap.get_primary_shard(pg, &primary, &spg) && primary >= 0) {
      spgs_by_primary[primary].push_back(spg);
    }
  }
  return spgs_by_primary;
}

