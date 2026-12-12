// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <sstream>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

#include "auth/cephx/CephxKeyServer.h"
#include "global/global_context.h"
#include "mon/AuthMonitor.h"
#include "mon/LegacyMgrState.h"
#include "mon/MonitorDBStore.h"

namespace fs = std::filesystem;

namespace {

bufferlist make_auth_inc_bl(const std::vector<std::pair<EntityName, KeyServerData::IncrementalOp>>& ops)
{
  using ceph::encode;
  bufferlist bl;
  __u8 v = 1;
  encode(v, bl);
  for (const auto& [name, op] : ops) {
    KeyServerData::Incremental auth_inc;
    auth_inc.op = op;
    auth_inc.name = name;
    if (op == KeyServerData::AUTH_INC_ADD) {
      auth_inc.auth.key.create(g_ceph_context, CEPH_CRYPTO_AES);
    }

    AuthMonitor::Incremental inc;
    inc.inc_type = AuthMonitor::AUTH_DATA;
    encode(auth_inc, inc.auth_data);
    inc.auth_type = CEPH_AUTH_CEPHX;
    inc.encode(bl, CEPH_FEATURES_ALL);
  }
  return bl;
}

int run_cmd(const std::string& cmd)
{
  int status = std::system(cmd.c_str());
  if (status == -1) {
    return -1;
  }
  if (WIFEXITED(status)) {
    return WEXITSTATUS(status);
  }
  return -1;
}

} // namespace

class MonstorePurgeMgrTest : public ::testing::Test {
protected:
  std::string tmpdir;

  void SetUp() override {
    std::string tmpl = "/tmp/test_purge_mgr_XXXXXX";
    char* dir = ::mkdtemp(tmpl.data());
    ASSERT_NE(dir, nullptr);
    tmpdir = dir;
  }

  void TearDown() override {
    if (!tmpdir.empty()) {
      std::error_code ec;
      fs::remove_all(tmpdir, ec);
    }
  }

  void seed_legacy_store(MonitorDBStore& st) {
    auto t = std::make_shared<MonitorDBStore::Transaction>();
    bufferlist dummy;
    dummy.append("payload");

    // 4 legacy mgr prefixes
    t->put("mgr", 1, dummy);
    t->put("mgr", "last_committed", 1);
    t->put("mgr_metadata", "a", dummy);
    t->put("mgr_command_descs", "", dummy);
    t->put("mgrstat", 1, dummy);
    t->put("mgrstat", "last_committed", 1);
    t->put("mgrstat", "health", dummy);

    // Non-mgr prefixes that MUST survive
    t->put("monmap", 1, dummy);
    t->put("monmap", "last_committed", 1);
    t->put("osdmap", "full_1", dummy);
    t->put("osdmap", "last_committed", 1);
    t->put("paxos", "first_committed", 1);
    t->put("paxos", "last_committed", 1);
    t->put("paxos", "accepted_pn", 100);

    // 5 legacy mon_config_key entries that MUST be removed
    t->put("mon_config_key", "mgr/cephadm/ssh_identity_key", dummy);
    t->put("mon_config_key", "config/mgr/foo", dummy);
    t->put("mon_config_key", "config/mgr.a/bar", dummy);
    t->put("mon_config_key", "config/global/mgr/baz", dummy);
    t->put("mon_config_key", "config/global/mgr_initial_modules", dummy);

    // 5 non-mgr mon_config_key entries that MUST survive
    t->put("mon_config_key", "config/global/osd_pool_default_size", dummy);
    t->put("mon_config_key", "config/mon/mon_allow_pool_delete", dummy);
    t->put("mon_config_key", "config/osd.0/osd_memory_target", dummy);
    t->put("mon_config_key", "daemon-private/osd.0/v1/dmcrypt", dummy);
    t->put("mon_config_key", "custom/app/my_mgr_setting", dummy);

    // auth v1 with mgr.a (MUST be removed) + client.admin (MUST survive)
    EntityName mgr_a;
    ASSERT_TRUE(mgr_a.from_str("mgr.a"));
    EntityName client_admin;
    ASSERT_TRUE(client_admin.from_str("client.admin"));
    bufferlist auth_bl = make_auth_inc_bl({
      {mgr_a, KeyServerData::AUTH_INC_ADD},
      {client_admin, KeyServerData::AUTH_INC_ADD},
    });
    t->put("auth", "first_committed", 1);
    t->put("auth", "last_committed", 1);
    t->put("auth", 1, auth_bl);

    ASSERT_EQ(st.apply_transaction(t), 0);
  }
};

TEST_F(MonstorePurgeMgrTest, KeyPatternMatching)
{
  // Positive matches
  EXPECT_TRUE(mon_legacy_mgr::is_legacy_mgr_config_key("mgr/cephadm/ssh_identity_key"));
  EXPECT_TRUE(mon_legacy_mgr::is_legacy_mgr_config_key("mgr/dashboard/crt"));
  EXPECT_TRUE(mon_legacy_mgr::is_legacy_mgr_config_key("config/mgr/foo"));
  EXPECT_TRUE(mon_legacy_mgr::is_legacy_mgr_config_key("config/mgr.a/bar"));
  EXPECT_TRUE(mon_legacy_mgr::is_legacy_mgr_config_key("config/global/mgr/baz"));
  EXPECT_TRUE(mon_legacy_mgr::is_legacy_mgr_config_key("config/mon.a/mgr/foo"));
  EXPECT_TRUE(mon_legacy_mgr::is_legacy_mgr_config_key("config/global/mgr_initial_modules"));
  EXPECT_TRUE(mon_legacy_mgr::is_legacy_mgr_config_key("config/mon/mgr_standby_modules"));

  // Negative matches (must survive)
  EXPECT_FALSE(mon_legacy_mgr::is_legacy_mgr_config_key("config/global/osd_pool_default_size"));
  EXPECT_FALSE(mon_legacy_mgr::is_legacy_mgr_config_key("config/mon/mon_allow_pool_delete"));
  EXPECT_FALSE(mon_legacy_mgr::is_legacy_mgr_config_key("config/osd.0/osd_memory_target"));
  EXPECT_FALSE(mon_legacy_mgr::is_legacy_mgr_config_key("daemon-private/osd.0/v1/dmcrypt"));
  EXPECT_FALSE(mon_legacy_mgr::is_legacy_mgr_config_key("custom/app/my_mgr_setting"));
  EXPECT_FALSE(mon_legacy_mgr::is_legacy_mgr_config_key("mgr_not_a_prefix"));
}

TEST_F(MonstorePurgeMgrTest, DryRunDoesNotMutate)
{
  MonitorDBStore st(tmpdir);
  ASSERT_EQ(st.create_and_open(std::cerr), 0);
  seed_legacy_store(st);

  mon_legacy_mgr::LegacyMgrScanResult res;
  ASSERT_EQ(mon_legacy_mgr::purge_legacy_mgr_state(st, g_ceph_context, /*dry_run=*/true, &res, &std::cerr), 0);

  EXPECT_EQ(res.prefix_key_counts.size(), 4u);
  EXPECT_EQ(res.total_prefix_keys(), 7u);
  EXPECT_EQ(res.config_keys.size(), 5u);
  EXPECT_EQ(res.mgr_auth_entities.size(), 1u);
  EXPECT_EQ(res.mgr_auth_entities[0].to_str(), "mgr.a");

  // Verify zero mutation
  EXPECT_TRUE(st.exists("mgr", "last_committed"));
  EXPECT_TRUE(st.exists("mgrstat", "health"));
  EXPECT_TRUE(st.exists("mon_config_key", "mgr/cephadm/ssh_identity_key"));
  EXPECT_EQ(st.get("auth", "last_committed"), 1u);
  EXPECT_EQ(st.get("paxos", "pending_v"), 0u);
  st.close();
}

TEST_F(MonstorePurgeMgrTest, PurgeRemovesLegacyAndPreservesNonMgrAndIsIdempotent)
{
  MonitorDBStore st(tmpdir);
  ASSERT_EQ(st.create_and_open(std::cerr), 0);
  seed_legacy_store(st);

  // First purge
  mon_legacy_mgr::LegacyMgrScanResult res;
  ASSERT_EQ(mon_legacy_mgr::purge_legacy_mgr_state(st, g_ceph_context, /*dry_run=*/false, &res, &std::cerr), 0);
  EXPECT_EQ(res.prefix_key_counts.size(), 4u);
  EXPECT_EQ(res.config_keys.size(), 5u);
  EXPECT_EQ(res.mgr_auth_entities.size(), 1u);

  // All 4 legacy prefixes must be empty
  for (const auto& pfx : mon_legacy_mgr::LEGACY_MGR_PREFIXES) {
    auto it = st.get_iterator(pfx);
    EXPECT_FALSE(it->valid()) << "prefix " << pfx << " still has keys";
  }

  // All 5 legacy mon_config_key entries must be gone
  EXPECT_FALSE(st.exists("mon_config_key", "mgr/cephadm/ssh_identity_key"));
  EXPECT_FALSE(st.exists("mon_config_key", "config/mgr/foo"));
  EXPECT_FALSE(st.exists("mon_config_key", "config/mgr.a/bar"));
  EXPECT_FALSE(st.exists("mon_config_key", "config/global/mgr/baz"));
  EXPECT_FALSE(st.exists("mon_config_key", "config/global/mgr_initial_modules"));

  // All 5 non-mgr mon_config_key entries + monmap/osdmap MUST survive
  EXPECT_TRUE(st.exists("mon_config_key", "config/global/osd_pool_default_size"));
  EXPECT_TRUE(st.exists("mon_config_key", "config/mon/mon_allow_pool_delete"));
  EXPECT_TRUE(st.exists("mon_config_key", "config/osd.0/osd_memory_target"));
  EXPECT_TRUE(st.exists("mon_config_key", "daemon-private/osd.0/v1/dmcrypt"));
  EXPECT_TRUE(st.exists("mon_config_key", "custom/app/my_mgr_setting"));
  EXPECT_TRUE(st.exists("monmap", "last_committed"));
  EXPECT_TRUE(st.exists("osdmap", "full_1"));

  // auth must have v2 deleting mgr.a while keeping client.admin
  EXPECT_EQ(st.get("auth", "last_committed"), 2u);
  EXPECT_EQ(st.get("paxos", "pending_v"), 2u);

  KeyServer ks(g_ceph_context, nullptr);
  ASSERT_EQ(mon_legacy_mgr::reconstruct_auth_keyserver(st, g_ceph_context, &ks, nullptr, &std::cerr), 0);
  EntityName mgr_a, client_admin;
  ASSERT_TRUE(mgr_a.from_str("mgr.a"));
  ASSERT_TRUE(client_admin.from_str("client.admin"));
  EXPECT_FALSE(ks.get_secrets().contains(mgr_a));
  EXPECT_TRUE(ks.get_secrets().contains(client_admin));

  // Idempotent 2nd run: must report empty and NOT increment auth or paxos
  mon_legacy_mgr::LegacyMgrScanResult res2;
  ASSERT_EQ(mon_legacy_mgr::purge_legacy_mgr_state(st, g_ceph_context, /*dry_run=*/false, &res2, &std::cerr), 0);
  EXPECT_TRUE(res2.empty());
  EXPECT_EQ(st.get("auth", "last_committed"), 2u);
  EXPECT_EQ(st.get("paxos", "pending_v"), 2u);
  st.close();
}

TEST_F(MonstorePurgeMgrTest, EmptyStoreSucceedsWithNoWrites)
{
  MonitorDBStore st(tmpdir);
  ASSERT_EQ(st.create_and_open(std::cerr), 0);

  mon_legacy_mgr::LegacyMgrScanResult res;
  ASSERT_EQ(mon_legacy_mgr::purge_legacy_mgr_state(st, g_ceph_context, /*dry_run=*/false, &res, &std::cerr), 0);
  EXPECT_TRUE(res.empty());
  EXPECT_EQ(st.get("auth", "last_committed"), 0u);
  st.close();
}

TEST_F(MonstorePurgeMgrTest, AuthFullSnapshotPlusIncrementals)
{
  MonitorDBStore st(tmpdir);
  ASSERT_EQ(st.create_and_open(std::cerr), 0);

  // Build full snapshot at v5 containing mgr.a + client.admin
  KeyServer ks_init(g_ceph_context, nullptr);
  EntityName mgr_a, mgr_b, client_admin;
  ASSERT_TRUE(mgr_a.from_str("mgr.a"));
  ASSERT_TRUE(mgr_b.from_str("mgr.b"));
  ASSERT_TRUE(client_admin.from_str("client.admin"));

  EntityAuth auth_a, auth_admin;
  auth_a.key.create(g_ceph_context, CEPH_CRYPTO_AES);
  auth_admin.key.create(g_ceph_context, CEPH_CRYPTO_AES);
  ks_init.add_auth(mgr_a, auth_a);
  ks_init.add_auth(client_admin, auth_admin);
  ks_init.set_ver(5);

  bufferlist full_bl;
  __u8 struct_v = 1;
  uint64_t max_global_id = 10000;
  ceph::encode(struct_v, full_bl);
  ceph::encode(max_global_id, full_bl);
  encode(ks_init, full_bl);

  // Incremental v6 adds mgr.b
  bufferlist inc6_bl = make_auth_inc_bl({{mgr_b, KeyServerData::AUTH_INC_ADD}});

  auto t = std::make_shared<MonitorDBStore::Transaction>();
  t->put("auth", st.combine_strings("full", "latest"), 5);
  t->put("auth", st.combine_strings("full", 5), full_bl);
  t->put("auth", 6, inc6_bl);
  t->put("auth", "first_committed", 5);
  t->put("auth", "last_committed", 6);
  ASSERT_EQ(st.apply_transaction(t), 0);

  mon_legacy_mgr::LegacyMgrScanResult res;
  ASSERT_EQ(mon_legacy_mgr::purge_legacy_mgr_state(st, g_ceph_context, /*dry_run=*/false, &res, &std::cerr), 0);
  EXPECT_EQ(res.mgr_auth_entities.size(), 2u);
  EXPECT_EQ(st.get("auth", "last_committed"), 7u);

  KeyServer ks_after(g_ceph_context, nullptr);
  ASSERT_EQ(mon_legacy_mgr::reconstruct_auth_keyserver(st, g_ceph_context, &ks_after, nullptr, &std::cerr), 0);
  EXPECT_FALSE(ks_after.get_secrets().contains(mgr_a));
  EXPECT_FALSE(ks_after.get_secrets().contains(mgr_b));
  EXPECT_TRUE(ks_after.get_secrets().contains(client_admin));
  st.close();
}

TEST_F(MonstorePurgeMgrTest, CliRefusalDryRunAndPurge)
{
  // Locate ceph-monstore-tool next to this test binary
  std::error_code ec;
  fs::path self = fs::read_symlink("/proc/self/exe", ec);
  fs::path tool = self.parent_path() / "ceph-monstore-tool";
  if (!fs::exists(tool)) {
    GTEST_SKIP() << "ceph-monstore-tool binary not found at " << tool;
  }

  {
    MonitorDBStore st(tmpdir);
    ASSERT_EQ(st.create_and_open(std::cerr), 0);
    seed_legacy_store(st);
    st.close();
  }

  // 1. Without flags -> must refuse (non-zero exit) and NOT mutate store
  int rc = run_cmd(tool.string() + " " + tmpdir + " purge-mgr >/dev/null 2>&1");
  EXPECT_NE(rc, 0);

  // 2. With --dry-run (no '--' separator) -> exit 0 and NOT mutate store
  rc = run_cmd(tool.string() + " " + tmpdir + " purge-mgr --dry-run >/dev/null 2>&1");
  EXPECT_EQ(rc, 0);
  {
    MonitorDBStore st(tmpdir);
    ASSERT_EQ(st.open(std::cerr), 0);
    EXPECT_TRUE(st.exists("mgr", "last_committed"));
    EXPECT_TRUE(st.exists("mon_config_key", "mgr/cephadm/ssh_identity_key"));
    EXPECT_EQ(st.get("auth", "last_committed"), 1u);
    st.close();
  }

  // 2b. With typo flag alongside --yes-i-really-mean-it -> must reject (non-zero) and NOT mutate store
  rc = run_cmd(tool.string() + " " + tmpdir + " purge-mgr --yes-i-really-mean-it --dry-ru >/dev/null 2>&1");
  EXPECT_NE(rc, 0);
  {
    MonitorDBStore st(tmpdir);
    ASSERT_EQ(st.open(std::cerr), 0);
    EXPECT_TRUE(st.exists("mgr", "last_committed"));
    EXPECT_TRUE(st.exists("mon_config_key", "mgr/cephadm/ssh_identity_key"));
    EXPECT_EQ(st.get("auth", "last_committed"), 1u);
    st.close();
  }

  // 2c. With both --dry-run and --yes-i-really-mean-it -> --dry-run wins, exit 0 and NOT mutate store
  rc = run_cmd(tool.string() + " " + tmpdir + " purge-mgr --dry-run --yes-i-really-mean-it >/dev/null 2>&1");
  EXPECT_EQ(rc, 0);
  {
    MonitorDBStore st(tmpdir);
    ASSERT_EQ(st.open(std::cerr), 0);
    EXPECT_TRUE(st.exists("mgr", "last_committed"));
    EXPECT_TRUE(st.exists("mon_config_key", "mgr/cephadm/ssh_identity_key"));
    EXPECT_EQ(st.get("auth", "last_committed"), 1u);
    st.close();
  }

  // 3. With --yes-i-really-mean-it (no '--' separator) -> exit 0 and purge store
  rc = run_cmd(tool.string() + " " + tmpdir + " purge-mgr --yes-i-really-mean-it >/dev/null 2>&1");
  EXPECT_EQ(rc, 0);
  {
    MonitorDBStore st(tmpdir);
    ASSERT_EQ(st.open(std::cerr), 0);
    EXPECT_FALSE(st.exists("mgr", "last_committed"));
    EXPECT_FALSE(st.exists("mon_config_key", "mgr/cephadm/ssh_identity_key"));
    EXPECT_TRUE(st.exists("mon_config_key", "config/global/osd_pool_default_size"));
    EXPECT_EQ(st.get("auth", "last_committed"), 2u);
    st.close();
  }

  // 4. Second run -> idempotent exit 0, auth/last_committed still 2
  rc = run_cmd(tool.string() + " " + tmpdir + " purge-mgr --yes-i-really-mean-it >/dev/null 2>&1");
  EXPECT_EQ(rc, 0);
  {
    MonitorDBStore st(tmpdir);
    ASSERT_EQ(st.open(std::cerr), 0);
    EXPECT_EQ(st.get("auth", "last_committed"), 2u);
    st.close();
  }
}

TEST_F(MonstorePurgeMgrTest, CorruptAuthReturnsEinvalWithoutMutation)
{
  // Subcase 1: corrupt/truncated auth incremental
  {
    MonitorDBStore st(tmpdir);
    ASSERT_EQ(st.create_and_open(std::cerr), 0);
    seed_legacy_store(st);

    bufferlist corrupt;
    corrupt.append("\x01\xff\xff", 3); // version=1 followed by truncated incremental
    auto t = std::make_shared<MonitorDBStore::Transaction>();
    t->put("auth", 1, corrupt);
    ASSERT_EQ(st.apply_transaction(t), 0);

    mon_legacy_mgr::LegacyMgrScanResult res;
    std::ostringstream err;
    EXPECT_EQ(mon_legacy_mgr::scan_legacy_mgr_state(st, g_ceph_context, &res, &err), -EINVAL);
    EXPECT_EQ(mon_legacy_mgr::purge_legacy_mgr_state(st, g_ceph_context, /*dry_run=*/false, &res, &err), -EINVAL);

    // Store must remain completely untouched
    EXPECT_TRUE(st.exists("mgr", "last_committed"));
    EXPECT_TRUE(st.exists("mon_config_key", "mgr/cephadm/ssh_identity_key"));
    EXPECT_EQ(st.get("auth", "last_committed"), 1u);
    st.close();
  }

  // Subcase 2: corrupt/truncated auth full snapshot
  {
    std::string sub2 = tmpdir + "_full";
    ASSERT_TRUE(fs::create_directory(sub2));
    MonitorDBStore st(sub2);
    ASSERT_EQ(st.create_and_open(std::cerr), 0);
    seed_legacy_store(st);

    bufferlist corrupt_full;
    corrupt_full.append("\x01\x02", 2); // truncated full snapshot
    auto t = std::make_shared<MonitorDBStore::Transaction>();
    t->put("auth", st.combine_strings("full", "latest"), 5);
    t->put("auth", st.combine_strings("full", 5), corrupt_full);
    t->put("auth", "first_committed", 5);
    t->put("auth", "last_committed", 5);
    ASSERT_EQ(st.apply_transaction(t), 0);

    mon_legacy_mgr::LegacyMgrScanResult res;
    std::ostringstream err;
    EXPECT_EQ(mon_legacy_mgr::scan_legacy_mgr_state(st, g_ceph_context, &res, &err), -EINVAL);
    EXPECT_EQ(mon_legacy_mgr::purge_legacy_mgr_state(st, g_ceph_context, /*dry_run=*/false, &res, &err), -EINVAL);

    EXPECT_TRUE(st.exists("mgr", "last_committed"));
    EXPECT_TRUE(st.exists("mon_config_key", "mgr/cephadm/ssh_identity_key"));
    EXPECT_EQ(st.get("auth", "last_committed"), 5u);
    st.close();
    std::error_code ec;
    fs::remove_all(sub2, ec);
  }
}
