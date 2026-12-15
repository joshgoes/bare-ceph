# `bare-ceph` Perpetual Upstream Sync Architecture

This document captures the agreed design for perpetually syncing `bare-ceph` against upstream `ceph/ceph` while preserving commit-level tag alignment, SRE-grade verification, and strict control over LLM-authored conflict resolutions.

---

## 1. High-Level Split Topology

The sync system is deliberately split into two loosely coupled layers:

1. **Upstream Mirror (`.github/workflows/bare-ceph-mirror.yml`)** — lightweight scheduled GitHub Action (~15 seconds, zero C++ compilation):
   - Fetches configured upstream branches from `https://github.com/ceph/ceph.git` (currently `main`; parameterized via `.bare-ceph/sync-config.yml`).
   - Fast-forwards each tracked upstream branch on `origin` (never force-pushes).
   - Discovers post-fork upstream `v*` tags reachable from each tracked upstream branch (descendants of `fork_base_commit`) and mirrors them onto `origin` strictly under **`refs/tags/upstream/v*`** (never raw `refs/tags/v*`).
   - Emits a step summary showing how many first-parent PR merges each tracked upstream branch is ahead of its paired `bare-*` branch, plus any newly mirrored `upstream/v*` tags.

2. **Standalone Sync Engine (`bare-ceph-sync`, to be implemented next)** — environment-agnostic CLI running against a persistent workspace with warm `build/` + `ccache`:
   - Can be invoked on-demand locally or inside an Antigravity session today, and deployed on a persistent Linux VM / self-hosted runner cron later with zero code rewrite.
   - Reads `.bare-ceph/sync-config.yml`, `.bare-ceph/purge-manifest.yml`, and `.bare-ceph/BARE_CEPH_SPEC.md`.
   - Keeps GitHub Actions' 10 GB cache budget dedicated to `.github/workflows/bare-ceph-release.yml` (`linux-amd64` + `linux-arm64` release builds).

---

## 2. Branch & Tag Semantics

### Branch-Pair Parameterization
- Configured in `.bare-ceph/sync-config.yml` as `(upstream_branch, bare_branch)` pairs.
- Starts with `main` → `bare-main`.
- When upstream later cuts a new stable release branch off `main` (e.g. `umbrella`), fork `bare-umbrella` from the corresponding synced `bare-main` commit and add one entry to `.bare-ceph/sync-config.yml` to track point-release tags (`v21.2.0`, `v21.2.1`, ...).

### Tag Namespace Ownership
- **`refs/tags/v*` is owned exclusively by `bare-ceph`** (`bare-main` and future `bare-<release>` branches).
  - Synced upstream tags keep clean upstream names (e.g. `v21.0.0`) so release tarballs are `bare-ceph-v21.0.0-linux-{amd64,arm64}.tar.gz`.
  - Fork-only hotfixes on top of an upstream tag use **`vX.Y.Z-bare.N`** (`.github/workflows/bare-ceph-release.yml` treats `-bare.N` as a normal release while continuing to mark `-rc*`/`-alpha*`/`-beta*` as prereleases).
- **`refs/tags/upstream/v*` tracks post-fork upstream tags** pointing to the exact upstream commits on `main` (or tracked release branches). Raw upstream `v*` tags are never pushed to `origin`, preventing namespace collisions and accidental release-workflow triggers.

---

## 3. Hybrid Sync State Machine (Optimistic Batch + Serial PR Fallback)

Git merge ancestry (`git merge-base <bare_branch> <upstream_branch>`) serves as the exact, tamper-proof sync watermark — no external state DB is required, and Git's 3-way merge permanently remembers our 1M-line purge.

For each configured `(upstream_branch, bare_branch)` pair:

1. **Queue Lock Check (Strict Serial Ordering):**
   - If an open Tier 2 review PR (`sync/<bare_branch>/*`) or Tier 3 quarantine issue (`sync-blocked/<bare_branch>/*`) already exists, exit cleanly without advancing past the blocked commit.

2. **Compute Tag-Split Ranges:**
   - Walk `git rev-list --first-parent --reverse <watermark>..<upstream_branch>`.
   - Split the list at every `upstream/v*` tag boundary so every upstream tag maps 1:1 to an exact synced commit on `<bare_branch>`.

3. **Process Each Range Through 4 Escalation Tiers:**
   - **Tier 0 — Pure Purged Fast-Path (Deterministic, 0 LLM tokens, 0 compile):**
     - If 100% of files changed in the range match `.bare-ceph/purge-manifest.yml`, run `git merge -s ours <target>` with structured trailers (`Upstream-Commit:`, `Upstream-Tag:`, `Bare-Sync-Tier: 0-noop`), run the static guard (~2s), and auto-land on `<bare_branch>`.
   - **Tier 1 — Optimistic Batch Merge (Deterministic, 0 LLM tokens):**
     - Run `git merge --no-commit <range_tip>`.
     - Deterministically drop modify/delete conflicts and newly added files under paths in `.bare-ceph/purge-manifest.yml`.
     - Verify:
       1. Zero remaining git conflicts;
       2. Static guard passes (no resurrected purged paths, no leaked forbidden symbols/includes/CMake options);
       3. Incremental Ninja build + all 10 `ctest` unit tests pass.
     - If all 3 pass: commit with structured trailers, run the full 95-test E2E suite (`qa/standalone/bare-ceph/run_e2e.sh`) at the end-of-batch checkpoint, and auto-push to `<bare_branch>`.
   - **Tier 2 — Serial First-Parent PR-by-PR Fallback + Pluggable LLM Hook:**
     - If the optimistic batch hits *any* kept-path conflict, static-guard violation, or build/test failure, run `git merge --abort` and step through the range **one first-parent PR merge at a time**:
       - Purely purged PRs fast-path as Tier 0 (`-s ours`, no build).
       - Clean kept-path PRs advance with static guard + incremental build + `ctest` (no redundant E2E on clean intermediate PRs).
       - On the specific failing PR: invoke the configured LLM/Antigravity hook (configured later; not wired yet) with only that single PR's diff, commit message, conflict/compiler/guard diagnostics, `.bare-ceph/BARE_CEPH_SPEC.md`, and `.bare-ceph/purge-manifest.yml`.
       - Before landing, the LLM result MUST pass **static guard + incremental build + 10 `ctest` + full 95-test E2E suite**.
       - **Governance gate:** Push to `sync/<bare_branch>/<short-sha>`, open a GitHub PR targeting `<bare_branch>` with the full diff, conflict rationale, and verification output, and **pause the serial queue** until a human reviews and merges it.
   - **Tier 3 — Quarantine & Human Escalation:**
     - If the LLM hook fails after the configured retry limit (e.g. 2–3 attempts), never skip ahead out of order. Push the failed attempt to `sync-blocked/<bare_branch>/<short-sha>`, open a diagnostic GitHub Issue with full logs, and halt the queue for that branch pair.

---

## 4. Verification Gate Cadence

| Stage | Static Guard (~2s) | Incremental Build + 10 `ctest` (~1–5m) | Full 95-Test E2E (~4.5m) | Landing Policy |
|---|---|---|---|---|
| Tier 0 (pure purged `-s ours`) | Required | Skipped | Skipped | Auto-push |
| Tier 1 (clean batch checkpoint) | Required | Required | Required (once at checkpoint) | Auto-push |
| Serial fallback (clean intermediate PR) | Required | Required | Deferred to checkpoint/Tier 2 | Auto-push |
| Tier 2 (LLM-edited PR) | Required | Required | **Required** | **Human PR approval** |
| Upstream tag boundary (`upstream/v*`) | Required | Required | **Required** | **Human release-ready issue** |

---

## 5. Human-Confirmed Tag Releases

When a synced range finishes on `upstream/vX.Y.Z` and passes the full 95-test E2E suite:
- The sync engine **does not** automatically push `refs/tags/vX.Y.Z`.
- Instead, it opens a `release-ready: vX.Y.Z` GitHub Issue containing:
  - Verified `<bare_branch>` commit SHA and corresponding `upstream/vX.Y.Z` commit SHA;
  - Unit test and 95-test E2E summary + upstream changelog highlights;
  - Exact command to trigger `.github/workflows/bare-ceph-release.yml`:
    ```bash
    git tag -a vX.Y.Z <verified-bare-sha> -m "bare-ceph vX.Y.Z"
    git push origin vX.Y.Z
    ```
- Syncing of subsequent commits past `<verified-bare-sha>` continues unimpeded because the verified commit SHA is immutable.

---

## 6. Optional Non-Blocking Weekly Semantic Audit

Decoupled from the critical sync path, a future periodic LLM audit can scan recently auto-landed Tier 1 commits for novel upstream automation, container, telemetry, or remote-execution features introduced under unfamiliar names (not yet in `.bare-ceph/purge-manifest.yml`), opening an advisory GitHub Issue rather than blocking the sync queue.

---

## 7. Future Pluggable LLM Hook Contract (Not Yet Wired)

When ready to connect Antigravity or another LLM backend for Tier 2, the sync engine will invoke the configured hook command with a JSON/directory context bundle containing:
- `upstream_sha`, `upstream_subject`, `upstream_diff_path`
- `bare_branch`, `conflict_files`, `static_guard_report`, `build_or_test_log`
- Paths to `.bare-ceph/BARE_CEPH_SPEC.md` and `.bare-ceph/purge-manifest.yml`

The hook is responsible only for resolving/adapting the working tree; the deterministic sync engine remains the sole authority for running static guards, compiling, executing `ctest` + 95-test E2E, creating commits/PRs, and enforcing retry/quarantine limits.
