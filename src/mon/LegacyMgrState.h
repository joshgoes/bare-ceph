// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <memory>
#include <ostream>
#include <string>
#include <string_view>
#include <vector>

#include "auth/cephx/CephxKeyServer.h"
#include "common/entity_name.h"
#include "common/errno.h"
#include "include/ceph_features.h"
#include "include/encoding.h"
#include "mon/AuthMonitor.h"
#include "mon/MonitorDBStore.h"

namespace mon_legacy_mgr {

inline const std::vector<std::string> LEGACY_MGR_PREFIXES = {
  "mgr",
  "mgr_metadata",
  "mgr_command_descs",
  "mgrstat",
};

inline bool is_legacy_mgr_config_key(std::string_view key) {
  // 1. mgr/* (e.g. mgr/cephadm/ssh_identity_key, mgr/dashboard/..., mgr/balancer/...)
  if (key.starts_with("mgr/")) {
    return true;
  }
  if (!key.starts_with("config/")) {
    return false;
  }
  std::string_view rest = key.substr(7); // strip "config/"
  // 2. config/mgr/*
  if (rest.starts_with("mgr/")) {
    return true;
  }
  // 3. config/mgr.*/* (e.g. config/mgr.a/bar)
  if (rest.starts_with("mgr.") && rest.find('/') != std::string_view::npos) {
    return true;
  }
  // 4. config/*/mgr/* (e.g. config/global/mgr/baz, config/mon.a/mgr/foo, config/global/host=n1/mgr/baz)
  if (rest.find("/mgr/") != std::string_view::npos) {
    return true;
  }
  // 5. config/*/mgr_* (e.g. config/global/mgr_initial_modules, config/mon/mgr_standby_modules)
  auto last_slash = rest.rfind('/');
  if (last_slash != std::string_view::npos &&
      rest.substr(last_slash + 1).starts_with("mgr_")) {
    return true;
  }
  return false;
}

struct LegacyMgrScanResult {
  std::map<std::string, uint64_t> prefix_key_counts; // prefix -> key count (non-zero only)
  std::vector<std::string> config_keys;              // matching keys in "mon_config_key"
  std::vector<EntityName> mgr_auth_entities;         // active mgr.* entities in "auth"
  version_t auth_last_committed = 0;

  uint64_t total_prefix_keys() const {
    uint64_t n = 0;
    for (const auto& [p, c] : prefix_key_counts) {
      n += c;
    }
    return n;
  }

  bool empty() const {
    return total_prefix_keys() == 0 &&
           config_keys.empty() &&
           mgr_auth_entities.empty();
  }
};

inline int reconstruct_auth_keyserver(
  MonitorDBStore& st,
  CephContext* cct,
  KeyServer* ks,
  version_t* out_last_committed,
  std::ostream* err)
{
  using ceph::bufferlist;
  using ceph::decode;

  version_t last_committed = st.get("auth", "last_committed");
  if (out_last_committed) {
    *out_last_committed = last_committed;
  }
  if (last_committed == 0) {
    return 0;
  }

  version_t keys_ver = 0;
  version_t latest_full = st.get("auth", st.combine_strings("full", "latest"));
  try {
    if (latest_full > 0) {
      bufferlist latest_bl;
      int r = st.get("auth", st.combine_strings("full", latest_full), latest_bl);
      if (r < 0 || latest_bl.length() == 0) {
        if (err) {
          *err << "error loading auth full version " << latest_full << ": "
               << cpp_strerror(r) << std::endl;
        }
        return r < 0 ? r : -EINVAL;
      }
      auto p = latest_bl.cbegin();
      __u8 struct_v;
      uint64_t max_global_id;
      decode(struct_v, p);
      decode(max_global_id, p);
      decode(*ks, p);
      ks->set_ver(latest_full);
      keys_ver = latest_full;
    }

    version_t first_committed = st.get("auth", "first_committed");
    if (keys_ver == 0 && first_committed > 1) {
      keys_ver = first_committed - 1;
    }

    while (last_committed > keys_ver) {
      bufferlist bl;
      int r = st.get("auth", keys_ver + 1, bl);
      if (r < 0 || bl.length() == 0) {
        if (err) {
          *err << "error loading auth incremental version " << (keys_ver + 1)
               << ": " << cpp_strerror(r) << std::endl;
        }
        return r < 0 ? r : -EINVAL;
      }
      if (keys_ver == 0) {
        ks->clear_secrets();
      }
      auto p = bl.cbegin();
      __u8 v;
      decode(v, p);
      while (!p.end()) {
        AuthMonitor::Incremental inc;
        decode(inc, p);
        if (inc.inc_type == AuthMonitor::AUTH_DATA) {
          KeyServerData::Incremental auth_inc;
          auto iter = inc.auth_data.cbegin();
          decode(auth_inc, iter);
          ks->apply_data_incremental(auth_inc);
        }
      }
      ++keys_ver;
      ks->set_ver(keys_ver);
    }
  } catch (const ceph::buffer::error& e) {
    if (err) {
      *err << "error decoding auth state: " << e.what() << std::endl;
    }
    return -EINVAL;
  }
  return 0;
}

inline int scan_legacy_mgr_state(
  MonitorDBStore& st,
  CephContext* cct,
  LegacyMgrScanResult* out,
  std::ostream* err = nullptr)
{
  *out = LegacyMgrScanResult();

  // Step A: Legacy RocksDB prefixes
  for (const auto& prefix : LEGACY_MGR_PREFIXES) {
    uint64_t count = 0;
    for (auto it = st.get_iterator(prefix); it->valid(); it->next()) {
      ++count;
    }
    if (count > 0) {
      out->prefix_key_counts[prefix] = count;
    }
  }

  // Step B: Legacy mon_config_key entries
  for (auto it = st.get_iterator("mon_config_key"); it->valid(); it->next()) {
    std::string key = it->key();
    if (is_legacy_mgr_config_key(key)) {
      out->config_keys.push_back(std::move(key));
    }
  }

  // Step C: Legacy auth mgr.* entities
  KeyServer ks(cct, nullptr);
  int r = reconstruct_auth_keyserver(st, cct, &ks, &out->auth_last_committed, err);
  if (r < 0) {
    return r;
  }
  for (const auto& [entity, auth] : ks.get_secrets()) {
    if (entity.is_mgr()) {
      out->mgr_auth_entities.push_back(entity);
    }
  }
  return 0;
}

inline int purge_legacy_mgr_state(
  MonitorDBStore& st,
  CephContext* cct,
  bool dry_run,
  LegacyMgrScanResult* out,
  std::ostream* err = nullptr)
{
  using ceph::bufferlist;
  using ceph::encode;

  int r = scan_legacy_mgr_state(st, cct, out, err);
  if (r < 0) {
    return r;
  }
  if (dry_run || out->empty()) {
    return 0;
  }

  auto t = std::make_shared<MonitorDBStore::Transaction>();

  // 1. Erase all keys in legacy prefixes atomically
  for (const auto& [prefix, count] : out->prefix_key_counts) {
    for (auto it = st.get_iterator(prefix); it->valid(); it->next()) {
      t->erase(prefix, it->key());
    }
  }

  // 2. Erase matching mon_config_key entries
  MonitorDBStore::Transaction paxos_payload;
  for (const auto& key : out->config_keys) {
    t->erase("mon_config_key", key);
    paxos_payload.erase("mon_config_key", key);
  }

  // 3. Append auth AUTH_INC_DEL version ONLY if mgr.* entities exist
  if (!out->mgr_auth_entities.empty()) {
    bufferlist bl;
    __u8 v = 1;
    encode(v, bl);
    for (const auto& entity : out->mgr_auth_entities) {
      KeyServerData::Incremental auth_inc;
      auth_inc.op = KeyServerData::AUTH_INC_DEL;
      auth_inc.name = entity;

      AuthMonitor::Incremental inc;
      inc.inc_type = AuthMonitor::AUTH_DATA;
      encode(auth_inc, inc.auth_data);
      inc.auth_type = CEPH_AUTH_CEPHX;
      inc.encode(bl, CEPH_FEATURES_ALL);
    }
    version_t next_ver = out->auth_last_committed + 1;
    t->put("auth", next_ver, bl);
    t->put("auth", "last_committed", next_ver);
    paxos_payload.put("auth", next_ver, bl);
    paxos_payload.put("auth", "last_committed", next_ver);
    if (st.get("auth", "first_committed") == 0) {
      t->put("auth", "first_committed", next_ver);
      paxos_payload.put("auth", "first_committed", next_ver);
    }
  }

  // 4. Append pending Paxos proposal if Paxos history exists and replicated keys changed
  version_t paxos_last = st.get("paxos", "last_committed");
  if (paxos_last > 0 && !paxos_payload.empty()) {
    version_t pending_v = paxos_last + 1;
    bufferlist pbl;
    paxos_payload.encode(pbl);
    t->put("paxos", pending_v, pbl);
    t->put("paxos", "pending_v", pending_v);
    version_t pending_pn = (st.get("paxos", "accepted_pn") / 100 + 4) * 100 + 1;
    t->put("paxos", "pending_pn", pending_pn);
  }

  r = st.apply_transaction(t);
  if (r < 0 && err) {
    *err << "failed to apply purge-mgr transaction: " << cpp_strerror(r) << std::endl;
  }
  return r;
}

} // namespace mon_legacy_mgr
