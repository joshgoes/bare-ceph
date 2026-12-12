// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <map>
#include <optional>
#include <ostream>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "common/ceph_mutex.h"
#include "common/Formatter.h"
#include "include/Context.h"
#include "mon/PaxosService.h"
#include "mon/PGMap.h"

class MPGStats;
class OSDMap;

struct offline_pg_report {
  using ContainerType = std::variant<std::vector<int>, std::set<int>>;
  ContainerType osds;
  std::set<pg_t> ok, not_ok, unknown;
  std::set<pg_t> ok_become_degraded, ok_become_more_degraded;            // ok
  std::set<pg_t> bad_no_pool, bad_already_inactive, bad_become_inactive; // not ok

  bool ok_to_stop() const {
    return not_ok.empty() && unknown.empty();
  }

  void dump(ceph::Formatter *f) const {
    f->dump_bool("ok_to_stop", ok_to_stop());
    f->open_array_section("osds");
    std::visit([&f](auto&& container) {
      for (const auto& o : container) {
        f->dump_int("osd", o);
      }
    }, osds);
    f->close_section();
    f->dump_unsigned("num_ok_pgs", ok.size());
    f->dump_unsigned("num_not_ok_pgs", not_ok.size());

    if (!unknown.empty()) {
      f->open_array_section("unknown_pgs");
      for (auto pg : unknown) {
        f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
    if (!bad_no_pool.empty()) {
      f->open_array_section("bad_no_pool_pgs");
      for (auto pg : bad_no_pool) {
        f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
    if (!bad_already_inactive.empty()) {
      f->open_array_section("bad_already_inactive");
      for (auto pg : bad_already_inactive) {
        f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
    if (!bad_become_inactive.empty()) {
      f->open_array_section("bad_become_inactive");
      for (auto pg : bad_become_inactive) {
        f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
    if (!ok_become_degraded.empty()) {
      f->open_array_section("ok_become_degraded");
      for (auto pg : ok_become_degraded) {
        f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
    if (!ok_become_more_degraded.empty()) {
      f->open_array_section("ok_become_more_degraded");
      for (auto pg : ok_become_more_degraded) {
        f->dump_stream("pg") << pg;
      }
      f->close_section();
    }
  }
};

struct upgrade_osd_report {
  std::vector<int> osds;
  std::vector<int> ok_upgrade, ok_upgraded, bad_no_version;

  bool ok_to_upgrade() const {
    return !ok_upgrade.empty() && bad_no_version.empty();
  }

  bool all_osds_upgraded() const {
    return ((osds.size() == ok_upgraded.size()) &&
            ok_upgrade.empty() && bad_no_version.empty());
  }

  void dump(ceph::Formatter *f) const;
};

class PGStatMonitor : public PaxosService,
                      public md_config_obs_t {
  // live replicated version (compact digest + pool availability)
  version_t version = 0;
  PGMapDigest digest;
  std::map<uint64_t, PoolAvailability> pool_availability;

  // pending Paxos commit (leader only)
  PGMapDigest pending_digest;
  health_check_map_t pending_health_checks;
  std::map<uint64_t, PoolAvailability> pending_pool_availability;

  // leader-only in-memory full PGMap state
  PGMap pg_map;
  PGMap::Incremental pending_inc;
  std::map<int64_t, unsigned> existing_pools;
  bool pgmap_ready = false;
  std::set<int32_t> reported_osds;
  utime_t active_since;
  utime_t last_digest_propose;
  bool digest_dirty = false;
  std::map<int32_t, int> osd_mon_rank;
  epoch_t active_leader_epoch = 0;

  bool send_to_osd(int osd, Message *m);
  void maybe_ready(int32_t osd_id);
  void maybe_propose_digest();
  void update_delta_stats();

  bool preprocess_pg_stats(MonOpRequestRef op);
  bool preprocess_getpoolstats(MonOpRequestRef op);
  bool preprocess_statfs(MonOpRequestRef op);
  bool preprocess_command(MonOpRequestRef op);

  std::optional<std::string> get_osd_metadata(const std::string& name, int osd);

  static void _update_upgraded_osds(
    const std::vector<int>& orig_osds,
    const std::vector<int>& to_upgrade,
    const std::vector<int>& upgraded,
    const std::vector<int>& version_unknown,
    upgrade_osd_report *report);
  static bool _valid_bucket_type_for_upgrade_check(std::string_view bucket_type_str);
  static int _populate_crush_bucket_osds(
    const int item_id,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    std::vector<int>& crush_bucket_osds,
    std::ostream *ss);
  void _maximize_ok_to_upgrade_set(
    const std::vector<int>& orig_osds,
    unsigned max,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    std::string_view ceph_version_new,
    upgrade_osd_report *out_osd_report,
    offline_pg_report *out_pg_report,
    std::ostream *ss);

public:
  PGStatMonitor(Monitor &mn, Paxos &p, const std::string& service_name);
  ~PGStatMonitor() override;

  ceph::mutex lock = ceph::make_mutex("PGStatMonitor::lock");

  bool enable_availability_tracking =
    g_conf().get_val<bool>("enable_availability_tracking");
  double pool_availability_update_interval =
    g_conf().get_val<double>("pool_availability_update_interval");
  utime_t pool_availability_last_updated = ceph_clock_now();

  void init() override {}
  void on_shutdown() override {}

  void create_initial() override;
  void update_from_paxos(bool *need_bootstrap) override;
  void create_pending() override;
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  version_t get_trim_to() const override;
  void encode_full(MonitorDBStore::TransactionRef t) override {}

  bool preprocess_query(MonOpRequestRef op) override;
  bool prepare_update(MonOpRequestRef op) override;

  void on_active() override;
  void on_restart() override;
  void tick() override;

  void notify_osdmap(const OSDMap& osdmap);

  // Pool availability tracking
  void calc_pool_availability();
  void clear_pool_availability(int64_t poolid);
  bool should_calc_pool_availability();

  // Digest-backed accessors (safe on any mon in quorum)
  bool definitely_converted_snapsets() const {
    return digest.definitely_converted_snapsets();
  }

  uint64_t get_last_osd_stat_seq(int osd) {
    return digest.get_last_osd_stat_seq(osd);
  }

  void update_logger();

  const pool_stat_t* get_pool_stat(int64_t poolid) const {
    auto i = digest.pg_pool_sum.find(poolid);
    if (i != digest.pg_pool_sum.end()) {
      return &i->second;
    }
    return nullptr;
  }

  const PGMapDigest& get_digest() const {
    return digest;
  }

  const std::map<uint64_t, PoolAvailability>& get_pool_availability() const {
    return pool_availability;
  }

  ceph_statfs get_statfs(OSDMap& osdmap,
                         std::optional<int64_t> data_pool) const {
    return digest.get_statfs(osdmap, data_pool);
  }

  void print_summary(ceph::Formatter *f, std::ostream *out) const {
    digest.print_summary(f, out);
  }

  void dump_info(ceph::Formatter *f) const {
    digest.dump(f);
    f->dump_unsigned("pgstat_first_committed", get_first_committed());
    f->dump_unsigned("pgstat_last_committed", get_last_committed());
  }

  void dump_cluster_stats(std::stringstream *ss,
                          ceph::Formatter *f,
                          bool verbose) const {
    digest.dump_cluster_stats(ss, f, verbose);
  }

  void dump_pool_stats(const OSDMap& osdm,
                       std::stringstream *ss,
                       ceph::Formatter *f,
                       bool verbose) const {
    digest.dump_pool_stats_full(osdm, ss, f, verbose);
  }

  // Leader-side PGMap helpers for OSDMonitor
  bool is_pgmap_ready() const {
    return pgmap_ready;
  }

  const PGMap& get_pg_map() const {
    return pg_map;
  }

  int check_safe_to_destroy(
    const std::set<int>& osds,
    const OSDMap& osdmap,
    std::set<int> *active_osds,
    std::set<int> *missing_stats,
    std::set<int> *stored_pgs,
    std::set<int> *safe_to_destroy,
    int *affected_pgs,
    std::ostream *ss) {
    if (!pending_inc.empty()) {
      update_delta_stats();
    }
    return check_safe_to_destroy(
      osds, osdmap, pg_map, active_osds, missing_stats,
      stored_pgs, safe_to_destroy, affected_pgs, ss);
  }

  int compute_reweight(
    const OSDMap& osdmap,
    int oload,
    double max_change,
    int max_osds,
    bool by_pg,
    const std::set<int64_t> *pools,
    bool no_increasing,
    mempool::osdmap::map<int32_t, uint32_t> *new_weights,
    std::stringstream *ss,
    std::string *out_str,
    ceph::Formatter *f) {
    if (!pending_inc.empty()) {
      update_delta_stats();
    }
    return compute_reweight(
      osdmap, pg_map, oload, max_change, max_osds, by_pg,
      pools, no_increasing, new_weights, ss, out_str, f);
  }

  // Pure static helpers (used both in production and unit tests)
  static bool should_reset_leader_state(
    bool is_leader,
    epoch_t current_epoch,
    epoch_t *active_leader_epoch);
  static bool ingest_pgstats_into(
    CephContext *cct,
    int from,
    const MPGStats *stats,
    const OSDMap& osdmap,
    const std::map<int64_t, unsigned>& existing_pools,
    const PGMap& pg_map,
    PGMap::Incremental *pending_inc);

  static void apply_delta_stats(
    CephContext *cct,
    PGMap *pg_map,
    PGMap::Incremental *pending_inc);

  static void apply_osdmap_update(
    CephContext *cct,
    const OSDMap& osdmap,
    PGMap *pg_map,
    PGMap::Incremental *pending_inc,
    std::map<int64_t, unsigned> *existing_pools);

  static int check_safe_to_destroy(
    const std::set<int>& osds,
    const OSDMap& osdmap,
    const PGMap& pg_map,
    std::set<int> *active_osds,
    std::set<int> *missing_stats,
    std::set<int> *stored_pgs,
    std::set<int> *safe_to_destroy,
    int *affected_pgs,
    std::ostream *ss);

  static int compute_reweight(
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
    ceph::Formatter *f);

  static void check_offline_pgs(
    const offline_pg_report::ContainerType& osds,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    offline_pg_report *report);

  static void maximize_ok_to_stop_set(
    const std::set<int>& orig_osds,
    unsigned max,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    offline_pg_report *out_report);

  static void maximize_ok_to_upgrade_set(
    const std::vector<int>& orig_osds,
    unsigned max,
    const OSDMap& osdmap,
    const PGMap& pgmap,
    std::string_view ceph_version_new,
    const std::function<std::optional<std::string>(int)>& get_osd_version,
    upgrade_osd_report *out_osd_report,
    offline_pg_report *out_pg_report,
    std::ostream *ss);

  static int dispatch_pg_map_command(
    const std::string& prefix,
    const cmdmap_t& cmdmap,
    const PGMap& pg_map,
    const OSDMap& osdmap,
    bool pgmap_ready,
    const std::string& format,
    std::stringstream *ss,
    bufferlist *rdata);

  static std::map<int32_t, std::vector<spg_t>> collect_pool_scrub_targets(
    const OSDMap& osdmap,
    int64_t pool_id,
    int pool_pg_num);

  // config observer
  std::vector<std::string> get_tracked_keys() const noexcept override;
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override;
};
