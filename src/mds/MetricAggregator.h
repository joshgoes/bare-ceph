// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_METRIC_AGGREGATOR_H
#define CEPH_MDS_METRIC_AGGREGATOR_H

#include <chrono>
#include <deque>
#include <limits>
#include <map>
#include <shared_mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "msg/Dispatcher.h"
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"

#include "mds/MDSPerfMetricTypes.h"

#include "MDSPinger.h"
#include "mdstypes.h" // for struct SubvolumeMetric

struct entity_inst_t;
class MDSMap;
class MDSRank;
class MMDSMetrics;
struct Metrics;
namespace TOPNSPC::common { class PerfCounters; }

// all latencies are converted to millisec during the aggregation
struct AggregatedSubvolumeMetric {
  std::string subvolume_path;

  uint64_t read_iops = 0;
  uint64_t write_iops = 0;
  uint64_t read_tpBs = 0;
  uint64_t write_tBps = 0;
  uint64_t quota_bytes = 0;
  uint64_t used_bytes = 0;

  uint64_t min_read_latency = std::numeric_limits<uint64_t>::max();
  uint64_t max_read_latency = 0;
  uint64_t avg_read_latency = 0;

  uint64_t min_write_latency = std::numeric_limits<uint64_t>::max();
  uint64_t max_write_latency = 0;
  uint64_t avg_write_latency = 0;

  uint64_t time_window_last_end_sec = 0;
  uint64_t time_window_last_dur_sec = 0;
};

template <typename T>
class SlidingWindowTracker {
public:
  using TimePoint = std::chrono::steady_clock::time_point;
  using Duration = std::chrono::steady_clock::duration;

  struct DataPoint {
    TimePoint timestamp;
    T value;
  };

  explicit SlidingWindowTracker(uint64_t window_duration_seconds)
    : window_duration(std::chrono::seconds(window_duration_seconds))
  {}

  void add_value(const T& value, TimePoint timestamp = std::chrono::steady_clock::now()) {
    std::unique_lock lock(data_lock);
    data_points.push_back({timestamp, value});
  }

  void update() {
    std::unique_lock lock(data_lock);
    prune_old_data(std::chrono::steady_clock::now());
  }

  template <typename Fn>
  void for_each_value(Fn&& fn) const {
    std::shared_lock lock(data_lock);
    for (const auto& dp : data_points) {
      fn(dp.value);
    }
  }

  uint64_t get_current_window_duration_sec() const {
    std::shared_lock lock(data_lock);
    if (data_points.size() < 2) {
      return 0;
    }
    auto duration = data_points.back().timestamp - data_points.front().timestamp;
    return std::chrono::duration_cast<std::chrono::seconds>(duration).count();
  }

  bool is_empty() const {
    std::shared_lock lock(data_lock);
    return data_points.empty();
  }

  uint64_t get_time_from_last_sample() const {
    std::shared_lock lock(data_lock);
    if (data_points.empty()) {
      return std::numeric_limits<uint64_t>::max();
    }
    auto duration = std::chrono::steady_clock::now() - data_points.back().timestamp;
    return std::chrono::duration_cast<std::chrono::seconds>(duration).count();
  }

private:
  void prune_old_data(TimePoint now) {
    TimePoint window_start = now - window_duration;
    while (!data_points.empty() && data_points.front().timestamp < window_start) {
      data_points.pop_front();
    }
  }

  mutable std::shared_mutex data_lock;
  std::deque<DataPoint> data_points;
  Duration window_duration;
};

class MetricAggregator : public Dispatcher {
public:
  MetricAggregator(CephContext *cct, MDSRank *mds);

  int init();
  void shutdown();

  void notify_mdsmap(const MDSMap &mdsmap);

  Dispatcher::dispatch_result_t ms_dispatch2(const ref_t<Message> &m) override;

  void ms_handle_connect(Connection *c) override {
  }
  bool ms_handle_reset(Connection *c) override {
    return false;
  }
  void ms_handle_remote_reset(Connection *c) override {
  }
  bool ms_handle_refused(Connection *c) override {
    return false;
  }

private:
  // drop this lock when calling ->send_message_mds() else mds might
  // deadlock
  ceph::mutex lock = ceph::make_mutex("MetricAggregator::lock");
  CephContext *m_cct;
  MDSRank *mds;

  // maintain a map of rank to list of clients so that when a rank
  // goes away we cull metrics of clients connected to that rank.
  std::map<mds_rank_t, std::unordered_set<entity_inst_t>> clients_by_rank;

  MDSPinger mds_pinger;
  std::thread pinger;

  std::map<mds_rank_t, entity_addrvec_t> active_rank_addrs;

  bool stopping = false;

  TOPNSPC::common::PerfCounters *m_perf_counters;
  std::map<std::pair<entity_inst_t, mds_rank_t>, TOPNSPC::common::PerfCounters*> client_perf_counters;
  uint64_t subv_window_sec = 0;
  std::unordered_map<std::string, SlidingWindowTracker<SubvolumeMetric>> subvolume_aggregated_metrics;
  std::map<std::string, PerfCounters*> subvolume_perf_counters;
  std::map<mds_rank_t, PerfCounters*> rank_perf_counters;

  void handle_mds_metrics(const cref_t<MMDSMetrics> &m);

  void refresh_metrics_for_rank(const entity_inst_t &client, mds_rank_t rank,
                                const Metrics &metrics);
  void refresh_subvolume_metrics_for_rank(mds_rank_t rank, const std::vector<SubvolumeMetric> &metrics);
  void remove_metrics_for_rank(const entity_inst_t &client, mds_rank_t rank, bool remove);
  void update_rank_perf_metrics(mds_rank_t rank, const RankPerfMetrics& metrics);
  void remove_rank_perf_metrics_for_rank(mds_rank_t rank);

  void cull_metrics_for_rank(mds_rank_t rank);

  void ping_all_active_ranks();
};

#endif // CEPH_MDS_METRIC_AGGREGATOR_H
