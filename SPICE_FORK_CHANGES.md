<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Spice Ballista Fork — Logical Changes vs Upstream

Living inventory of intentional differences between
[`spiceai/datafusion-ballista`](https://github.com/spiceai/datafusion-ballista)
and [`apache/datafusion-ballista`](https://github.com/apache/datafusion-ballista).

Status snapshot: **2026-12-24**, for `spiceai-55` at `91d89665`, which holds upstream Ballista
`55.0.0-rc1` (`e25c2a55`). Rows describe that tree.

**Loss** says how a missing change shows in spiceai/spiceai: `silent` compiles and changes what a
query does, `query failure` and `no executor registers` fail loudly, `build` breaks the build. **Guard** is the test in spiceai/spiceai that fails when the
change is missing, as defined in
[`docs/dev/fork_patches.md`](https://github.com/spiceai/spiceai/blob/trunk/docs/dev/fork_patches.md);
`GAP` means there is none, and `no ledger row` means that file does not list the change yet. A loss
marked "unverified, by reading" was judged from the code, not by removing the change.

## How to use this document

- Update this file whenever a Spice fork PR lands, an upstream PR opens/merges,
  or an upgrade merge drops/restores a change.
- Prefer **sentinel symbols** (grepable identifiers) over prose-only descriptions
  so upgrade merges can be validated mechanically.
- Status values:
  - `present` — on current Spice tip
  - `lost` — was on a prior Spice tip; missing from current tip (restore or adopt upstream)
  - `upstreamed` — equivalent (or better) exists on upstream tip/tag
  - `open-pr` — upstream PR open
  - `spice-only` — keep in fork (product/embedder-specific)
  - `abandoned` — do not re-port
  - `adopt-upstream` — next merge should take upstream's form, not re-land the fork patch

## Current tip reality (important)

| Fact | Value |
|---|---|
| Fork line | `spiceai-55` (`91d89665`) |
| Upstream release absorbed | Ballista `55.0.0-rc1` (`e25c2a55`) |
| Dependency generation | DataFusion 55 / Arrow 59, from the Spice forks |

### Merge repair commits included in `spiceai-54`

The merge suffered a delete/modify pathology: files the fork had deleted
relative to base 53.0.0 stayed deleted whenever upstream hadn't touched them
during 53→54, and several conflict resolutions kept stale fork-side versions.
A follow-up commit repaired the tree: restored upstream's TUI files
(`tui/domain/mod.rs`, `tui/domain/executors.rs`, `ui/main/jobs/dot_parser.rs`),
`exec.rs`, the python docs dir + example notebooks + `test_jupyter.py`, TUI
screenshots, `standalone-broadcast-join.rs`, `tpch-gen.sh`, the vendored
`datafusion*.proto` stubs, and upstream's `scheduler/src/api/` + `display.rs`;
deleted orphaned fork files (`aqe/optimizer_rule/{datafusion_patch,
eliminate_empty}.rs`, dead `executor/src/client_pool.rs`, stale
`.pending-snap` snapshots); and re-adopted the clobbered upstream features
listed below. `take.yml`/`stale.yml` (ASF probot configs) stay deleted.

## Status legend for the inventory

| Column | Meaning |
|---|---|
| Fork | Spice PR number(s) |
| Tip | Present on the current tip? |
| Upstream | Upstream disposition |
| Disposition | What was done at the last merge, and what to do next |
| Commits | Commits that made the change; `merge` when it was made while merging upstream |
| Loss, Guard | See the top of this file |

---

## Inventory

### Embedding / integration APIs

| Change | Fork | Tip | Upstream | Disposition | Sentinel | Commits | Loss | Guard in spiceai/spiceai |
|---|---|---|---|---|---|---|---|---|
| Catalog + UDF stub sync | #1 #4 | present | Rejected (`apache#1333`); hook invited | `spice-only` until gRPC service-extension hook lands | `remote_catalog`, `RemoteScalarUDF` | `bc73a75c4`, `f354740fc` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API (the scheduler service in spiceai/spiceai implements its two calls), not a wrong catalog |
| `poll_loop` readiness oneshot | #2 | present | Not upstreamed; fold into #1893 API | keep; fold when #1893 consolidates | `readiness: Option<OneShotSender<String>>` | `31ebf4353` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API |
| TLS + metadata interceptors | #3 | present | **Upstreamed** `apache#1400` (evolved) | `adopt-upstream` TLS config shape on merge | `client_use_tls`, `override_create_grpc_client_endpoint` | `25beb6b32`, `f354740fc` | silent (security) | `crates/runtime-http/tests/tls/mod.rs` |
| Executor disconnect backoff + log suppression | #6 | present | Not upstreamed | keep; P2 upstream candidate | `ExponentialBackoff` in `execution_loop` | `8c3ee9019` | silent (unverified, by reading) | GAP: no ledger row |
| Heartbeat / push status modes | #5 | absent | Abandoned (dropped at DF51 rebase) | `abandoned` — poll_work-as-heartbeat superseded it | — | — | not on this line | none |
| `BallistaBuilder` custom object-store | #11 | present | Upstream `remote_with_state` covers most | `spice-only` / minor | `BallistaBuilder` | `2abc199e4` | silent (unverified, by reading); spiceai/spiceai does not use it | GAP: no ledger row |
| `poll_now_notify` + `on_work_available` | #12 | present | **Upstreamed** `apache#1893` | upstream's form taken | `poll_now_notify`, `on_work_available` | `d8277697a` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API |
| Pending-tasks lock fix | #13 | present | Spice-only instrumentation fix | `spice-only` | — | `626181fbc` | silent (hang) (unverified, by reading) | GAP: no ledger row |
| External executor semaphore | #14 | present | **Upstreamed** `apache#1892` | upstream's form taken | `free_vcores: Option<Arc<Semaphore>>` in `poll_loop` | `20ef1eb38` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API |
| Job-state event broadcast channel | #15 | present | Equivalent already upstream via `ClusterState::job_state_events`; `apache#1891` remains open | `adopt-upstream`; reassess whether #1891 is still needed | `JobStateEvent` broadcast | `4d37a2b64`, `a1d8f0805` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API |
| Task-cancellation routing hook | #19 | present | Complementary to `apache#1903` | keep; P2 upstream | `OnCancelTasksFn` | `9298d4410` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API |
| `executor_id` on `TaskInfo` + public graph | #38 #49 | present | Not upstreamed | keep; P1 upstream (merge-clobbered twice) | `executor_id` on task info / `get_job_execution_graph` | `8afc1b74a`, `74ce1f84a` | build | compiler (two ledger rows, #38 and #49) |
| An executor accepts a vcore semaphore that has no permits yet (embedders add them once ready) | with #68 | present | Upstream asserts at least one permit | keep | no permit assertion in `poll_loop` | `862f765b1` | no executor registers | `crates/runtime-http/tests/cluster/simple.rs::test_simple_cluster_mode` |

### Scheduler correctness / HA

| Change | Fork | Tip | Upstream | Disposition | Sentinel | Commits | Loss | Guard in spiceai/spiceai |
|---|---|---|---|---|---|---|---|---|
| None task-slot after executor lost | #23 | present | **Upstreamed** `apache#1523` | parity | — | `e1153d7b5` | silent (panic, then every later job fails) | `crates/runtime/src/cluster/datafusion/mod.rs::stale_status_for_a_reset_partition` (the ledger row of #53, the same check) |
| Heartbeat while all slots busy | #26 | present | **Upstreamed** `apache#2159` | upstream's form taken | `HEARTBEAT_POLL_INTERVAL` (5s) | `8f8cd7213`, `20e77b692`, `1e758b770` | silent (unverified, by reading) | GAP: no ledger row |
| Job-state broadcast ordering | #30 | **lost** (53.0.0 merge, `0b95c9d7`): a job is announced as finished before its status is saved | Lesson for #1891 / #2037 | restore | — | `ceee00066`, `2e983996d`, `a34f5a4dd`, `77e55175d` | not on this line | none |
| Ignore stale TaskStatus for reset partitions | #53 | present | Equivalent already upstream: append-slot `task_infos` plus late-update guard | upstream's form taken | — | `37104221b` | silent (panic, then every later job fails) | `crates/runtime/src/cluster/datafusion/mod.rs::stale_status_for_a_reset_partition` |
| Execution-graph serde + `recover_job` + `submit_job_with_id` | #56 | present | Design-first → `apache#2030` | keep; RFC then upstream | `recover_job`, `submit_job_with_id` | `8c199e891` | build | compiler |
| A recovered multi-partition task keeps its partitions and vcores: `TaskInfo` proto fields 11 and 12 | merge | present | Upstream does not persist task info | keep | `global_input_partition_ids`, `vcores_consumed` in `ballista.proto` | merge `2d930d031` | silent (lost partitions on recovery) | `crates/runtime-cluster/src/shared_job_state.rs::a_persisted_multi_partition_task_keeps_its_partitions_and_vcores` |
| The encoded plan of a finished stage is reused by later saves | #57 | present | Not upstreamed | keep | `encoded_plan` in `state/execution_stage.rs` | `0f6d5d998` | silent (slower) (unverified, by reading) | GAP: no ledger row |
| Buffer task statuses across failed polls | #57 | present | Still unported | assess separately from reconciliation | `undelivered` in `execution_loop.rs` | `0f6d5d998` | silent (hang) | GAP: needs a cluster and a failed `poll_work` |
| Reconcile sweep: resolve a stage whose revival was lost, finish a job whose graph already succeeded | #57 | present | The main open gap in `#2158` | reproduce the current-main revival wedge before porting reconciliation | `reconcile_running_jobs` | `0f6d5d998` | silent (hang) | GAP: needs a cluster and a lost revival |
| Job graph saved outside its write lock, and awaited so a job's saved status never goes back | #57 | present | Not upstreamed | keep | `revive_job_inner` in `task_manager.rs` | `0f6d5d998` | silent (dropped task updates, status going back) | GAP: a race between a save and a status poll |
| A task's file scan reads only its own partition | #57 | present | **Upstreamed** (the fork's port is replaced) | upstream's form taken | `restrict_plan_to_partitions` in `state/task_builder.rs` | `0f6d5d998` | silent (wrong rows) | `crates/runtime-http/tests/cluster/ballista_partition_scoped_scan.rs::distributed_scan_reads_each_task_its_own_file_group` |
| Uncorrelated scalar subqueries are planned as joins | #57 | present | **Upstreamed** | upstream's form taken | `enable_physical_uncorrelated_scalar_subquery` in `extension.rs` | `0f6d5d998` | query failure | GAP: needs a distributed plan that splits such a subquery from its parent |
| Persist terminal status before active-cache eviction | #59 | present | **Upstreamed** `apache#2037` | upstream's form taken | `persist_terminal_and_evict` | `1188b83a9` | silent (a query that succeeded is reported as a timeout) | GAP: a race between a status poll and a save |
| Lock hygiene (persist outside lock, DashMap-across-await, sample loop) | #60 | present | Persistence portion upstream via `#2037`; DashMap-across-await and disconnected sample-loop spin remain live | keep; next focused reliability candidate after #58 | DashMap guard / `JOB_PERSIST_TIMEOUT` | `b4e313eda` | silent (hang) | GAP: needs a cluster under load |
| Stuck-query watchdog | #39 | **lost** | Concept → `#2030` | low urgency restore or redesign | was progress-sampling loop | `7e9872a53` | not on this line | none |
| Consistent-hash task binding restore | (restore) | present | Upstream removed policy; leans on `#1911` | keep fork-side until benchmarks justify re-proposal | `bind_task_consistent_hash` | merge `0b95c9d73` | silent (unverified, by reading); spiceai/spiceai does not select this policy | GAP: no ledger row |
| Adaptive planner stays off by default (`ballista.planner.adaptive.enabled`) | merge | present | On by default since `apache#2315` | keep: an adaptive execution graph cannot be persisted for `recover_job` | `adaptive_planner_disabled_by_default` in `config.rs` | merge `2d930d031` | silent (unverified, by reading); spiceai/spiceai also turns it off itself | GAP: no ledger row |
| A query is refused when it is submitted if the scheduler cannot open the first local file of a table | merge | present | Not upstreamed | `spice-only` | `validate_local_listing_table_accessibility` in `state/mod.rs` | merge `c5e6d6264` | silent (unverified, by reading) | GAP: no ledger row |

### Shuffle storage

| Change | Fork | Tip | Upstream | Disposition | Sentinel | Commits | Loss | Guard in spiceai/spiceai |
|---|---|---|---|---|---|---|---|---|
| Vortex shuffle format | #7 | present | Reframe on `#1980` later | `spice-only` (git-fork dep) | `vortex_shuffle` | `42e655cbf`, `f6cae42c7` | build | compiler |
| In-memory shuffle | #8 #17 | present | Needs MemoryPool design upstream | keep; design issue only | `memory://`, `shuffle_manager` | `e5794c9ca`, `68afffbdb`, `b010242be` | silent (slower) | `crates/runtime-http/tests/cluster/in_memory_shuffle.rs` |
| Object-store shuffle (S3/Azure) + streaming IPC | #9 #18 #42 #43 #48 | present | RFC on `#1539` | keep; RFC not raw diff | `shuffle_storage`, `ShuffleStorage`, `PrefixStore` | `62c381af4`, `56225b2a6`, `f62181cff`, `07be66a8e`, `defa23af6`, `3548dea65` | silent | `crates/runtime-http/tests/cluster/distributed_acceleration.rs` and the rest of `crates/runtime-http/tests/cluster/` (one ledger row for all the object-store fixes); no test there sets an `s3://` shuffle location |
| Env-credential / URL-strip S3 client fixes | #40 #41 | **lost** where a stage reads another stage (53.0.0 merge, `0b95c9d7`); present where the client reads the result | Fixes fork-only code | restore | `build_shuffle_object_store` | `c25e25b9e`, `47e2b4946` | silent (query failure) (unverified, by reading) | GAP: the ledger names `crates/runtime-http/tests/cluster/distributed_acceleration.rs`, but no test there sets an `s3://` shuffle location |
| Missing partition file → empty partition | #54 | present, when the writer reported no rows or no count | **Obsolete upstream**: sort-shuffle always writes consolidated `data.arrow`, including empty output partitions | keep only for the fork's path-based/legacy shuffle backends; do not port to current upstream | missing-partition → empty | `fc500ce94` | silent (query failure) | GAP: needs a cluster and a shuffle with an empty partition |
| S3 without `s3.access_key_id` and `s3.secret_access_key` in the config is an error | merge | present | Upstream falls back to the environment's credentials (`apache#1584`) | not a Spice change: the 53.0.0 merge undid `apache#1584`. Take upstream's form | `must be configured` in `core/src/object_store.rs` | merge `0b95c9d73` | no loss to guard | none |

### Shuffle fetch / transport

| Change | Fork | Tip | Upstream | Disposition | Sentinel | Commits | Loss | Guard in spiceai/spiceai |
|---|---|---|---|---|---|---|---|---|
| Lazy `BatchCoalescer` init | #24 | present (restored on merge) | Absent upstream too | keep | `Option<LimitedBatchCoalescer>` lazy init in shuffle reader | `ad88031f0` | silent (unverified, by reading) | GAP: no ledger row |
| `find_fetch_failed` error drill-through | #36 | present (restored on merge) | Upstream `#1578`/`#1951` different form | keep drill-through | `find_fetch_failed_in_df` | `c14e3e7cd` | silent (query failure) | GAP: needs a cluster and a fetch that fails partway (one ledger row for #36, #61, #62 and #63) |
| Evict + retry on fresh connection | #61 | **replaced** by upstream `#1951` pool `discard()` + reduce-side `with_retry`; the fork still recognizes a dead channel itself | **adopted** | done | `with_retry`, `PooledClient::discard`, `is_dead_channel_error` | `9049580d1`, `44b8a4d7d` | silent (query failure) | GAP: needs a cluster and a fetch that fails partway (one ledger row for #36, #61, #62 and #63) |
| h2 receive-window sizing | #62a | **adopted** upstream config keys (`ballista.client.initial_*_window_size`, defaults 64MB/16MB) | **Upstreamed** `#1951` | done | `BALLISTA_CLIENT_INITIAL_*_WINDOW_SIZE` | `8a07a802d`, `44b8a4d7d` | silent (slower) | GAP: needs a cluster and a fetch that fails partway (one ledger row for #36, #61, #62 and #63) |
| `InactivityTimeoutStream` | #62b | present (wraps streams inside `BallistaClient` fetch) | Not upstreamed; protects `#1951` | keep; P1 upstream | `InactivityTimeoutStream` | `8a07a802d` | silent (hang) | GAP: needs a cluster and a fetch that fails partway (one ledger row for #36, #61, #62 and #63) |
| Unordered stream drain | #63a | **removed** — remote partitions are fully buffered (`fetch_partition_buffered`), so h2 credit never pins; reader uses upstream's ordered `try_flatten` | Superseded by `#1951` buffering | done | — | `ab207a1c0` | not on this line | none |
| Transport on I/O runtime + 60s keepalive-ack | #63b | present (pool misses connect via `connect_ballista_client` on the registered transport runtime; keepalive tuning lives in `BallistaClient::try_new`) | Not upstreamed | keep; P1 upstream | `set_shuffle_transport_runtime`, `connect_ballista_client` | `ab207a1c0` | silent (unverified, by reading); spiceai/spiceai does not call `set_shuffle_transport_runtime` | GAP: no ledger row |
| Remote shuffle reads use Flight by default (`ballista.shuffle.remote_read_prefer_flight`) | #64 | present | Off by default | keep: the block reader cannot serve sort-based shuffle | `BALLISTA_SHUFFLE_READER_REMOTE_PREFER_FLIGHT` in `config.rs` | `b010242be` | silent (unverified, by reading) | GAP: no ledger row |
| Shuffle-fetch clients are pooled per peer instead of dialled per fetch | #57 | **replaced** by upstream `#1951`'s `BallistaClientPool` | **adopted** | done; embedders must configure the pool | `DefaultBallistaClientPool` | `0f6d5d998`, `44b8a4d7d` | silent (query failure under load) | GAP: needs a cluster under enough load to slow a TLS handshake |

### Planner / correctness / perf

| Change | Fork | Tip | Upstream | Disposition | Sentinel | Commits | Loss | Guard in spiceai/spiceai |
|---|---|---|---|---|---|---|---|---|
| INNER broadcast joins | #27 | present (upstream thresholds via merge) | **Fixed differently** `#1900`/`#1904` | `adopt-upstream` | non-zero thresholds in `extension.rs` | `e852c7379`, `631154fec` | silent (unverified, by reading) | GAP: no ledger row |
| TopK single-stage for small `fetch` | #28.1 | present (restored on merge) | No upstream equivalent | keep | `TOPK_FETCH_THRESHOLD` in `planner.rs` | `61fe09456`, `4ea98b8c5` | silent (unverified, by reading) | GAP: no ledger row |
| TopK executor dynamic-filter re-link | #28.2 | **lost** | Propose on `#1375` | P2 | — | `20078c8d2`, `42f17f88f` | not on this line | none |
| Parquet `metadata_size_hint` round-trip workaround | #29 | present (restored on merge) | Root bug still in DF54 proto | keep; file DF fix | `fix_parquet_metadata_size_hint` in `execution_engine.rs` | `a4b0db688`, `ee54710dd` | silent (one more request per file) (unverified, by reading) | GAP: no ledger row |
| HashJoin dynamic-filter strip | #33 | present (upstream default) | Upstream globally disables (`enable_dynamic_filter_pushdown=false` on `54.0.0`) | `adopt-upstream` | `enable_dynamic_filter_pushdown` false in `extension.rs` | `5b7b18746`, `4d34173eb`, `dcaf3f0d8` | silent (unverified, by reading) | GAP: no ledger row |
| Sort-shuffle config keys upstream removed are still accepted | #64 | present | Removed upstream | keep for compatibility | `deprecated_sort_shuffle_memory_limit_alias_is_honored` in `config.rs` | `d9e532a7c`, `c4f7c50e1` | silent (unverified, by reading) | GAP: no ledger row |
| Null-aware anti-join guards | #58 | present | **Upstreamed** `apache#2188`; `#2193` tracks the default sort-merge path dropping null-aware semantics | upstream's form taken; the fork adds only a test. The `NOT IN` rewrite row below covers `#2193`'s case | `null_aware` guards + tests in `join_selection.rs` | `0a99d7c0a` | silent (wrong rows) | `crates/runtime/src/cluster/datafusion/mod.rs::a_null_among_the_values_leaves_no_row_selected`, `::a_null_among_the_values_leaves_no_row_selected_where_no_swap_is_profitable`, `::values_without_a_null_select_every_probe_absent_from_them`, `::the_rule_neither_swaps_the_sides_nor_drops_the_flag`, `::a_partitioned_null_aware_join_is_corrected_to_collect_left` |
| A union branch with a nested-loop or cross join that stage resolution can swap gets a stage of its own | #80 | present | Upstream main's `can_stay_inline` has the same gap (not yet reproduced there) | keep; propose upstream | `holds_a_swappable_join` in `planner.rs`; `client/tests/union_join_swap.rs` | `91d896655` | silent (wrong rows) (unverified, by reading) | GAP: no ledger row; in the fork, `client/tests/union_join_swap.rs` |
| Task building refuses a union branch that keeps partitions the task does not own | #80 (backport) | present | **Fixed upstream** `apache#2852` (56.0.0) | `adopt-upstream`: take upstream at the 56 merge and drop the fork copy of `a_union_branch_that_keeps_its_partitions_is_refused` (same name upstream); under the adaptive planner such a branch fails the query until `apache#2914` gives it a stage of its own | `ensure_branch_restricted` in `state/task_builder.rs` | `91d896655` | silent (wrong rows) (unverified, by reading) | GAP: no ledger row; in the fork, `task_builder.rs::a_union_branch_that_keeps_its_partitions_is_refused` |
| `NOT IN` rewrite takes only subqueries whose rows are the same on every read | #78 | present | Upstream `NotInSubqueryRewrite` (`apache#2199`) reads the subquery twice and checks only the probe expression for volatility | keep; propose upstream | `yields_the_same_rows_each_time`, `probe_is_plain` in `core/src/optimizer.rs` | `dcae2414f` | silent (wrong rows) | `test/spicescript/cluster-not-in-subquery.yaml` |
| Nested-loop joins that emit build rows run in one task; a null-aware anti join keeps its probe coalesce under an aggregate | #79 (backport) | present | **Fixed upstream** `apache#2848`, `#2898` (56.0.0) | `adopt-upstream`: take upstream at the 56 merge and drop the fork copies of `nested_loop_join_probe_gets_one_partition_stage`, `null_aware_join_keeps_its_probe_coalesce` and `small_big_ctx` (same names upstream); the adaptive planner also needs `#2914` for such a join in a union branch (`#2852`'s task check is #80's row above) | `probe_needs_one_task` (`distributed_exchange.rs`); `NestedLoopJoinExec` branch of `plan_query_stages_internal` (`planner.rs`); `client/tests/nested_loop_join.rs` | `fa493a6a3` | silent (wrong rows) | `crates/runtime/src/cluster/datafusion/mod.rs::build_row_joins_run_in_one_task::a_nested_loop_join_that_emits_build_rows_has_one_probe_partition`, `::a_null_aware_anti_join_under_an_aggregate_has_one_probe_partition`; in the fork, `client/tests/nested_loop_join.rs`, `planner.rs::nested_loop_join_probe_gets_one_partition_stage`, `planner.rs::null_aware_join_keeps_its_probe_coalesce` |

### Executor vcores and memory

| Change | Fork | Tip | Upstream | Disposition | Sentinel | Commits | Loss | Guard in spiceai/spiceai |
|---|---|---|---|---|---|---|---|---|
| Lend a task's vcore while all of the task waits on remote I/O | #76 #77 | present | Not upstreamed; needs `IoWaitHook` from the Spice DataFusion fork (spiceai/datafusion#258) | keep | `VcorePermit`, `carry`, `LEND_AFTER` in `core/src/vcore_permit.rs` | `055a78e07`, `65c44c954`, `6f149dca2`, `c2783386d`, `9af770045`, `4b82a5c67`, `6e68658e6`, `5128914b9`, `c2878bc20`, `c33afb0aa`, `70f66e2d7` | silent (fewer queries at once); build for `VcoreHook` | `crates/runtime-http/tests/cluster/io_wait_lending.rs::a_task_waiting_on_http_lends_its_slot_to_another_query` |
| Task memory pools draw on one executor-wide limit | #77 | present | Upstream bounds each task's pool only | keep | `TaskMemoryPool` in `executor/src/runtime_cache.rs` | `fe78e925f` | silent (unverified, by reading); spiceai/spiceai uses its own shared pool | GAP: no ledger row |
| Buffered shuffle batches are written while the input waits | #76 | present | Not upstreamed | keep | `write_batches_blocking` in `core/src/utils.rs` | `e4309e828` | silent (slower) (unverified, by reading) | GAP: no ledger row |

### Observability

| Change | Fork | Tip | Upstream | Disposition | Sentinel | Commits | Loss | Guard in spiceai/spiceai |
|---|---|---|---|---|---|---|---|---|
| Collector traits + Prometheus (~62 metrics) | #10 | present | Upstream invested in different surfaces (`#1968`/`#1949`/`#1999`) | keep; P1 upstream candidate | `MetricsCollector`, `override_metrics_collector` | `b04653b2c`, `c0480d223` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API, not of a metric that stops being recorded |
| Distributed EXPLAIN ANALYZE + `GetJobMetrics` | #34a | present (adopted on merge) | **Upstreamed** `#1567`/`#1635` (and more) | `adopt-upstream` | `DistributedExplainAnalyzeExec`, `GetJobMetrics` | `e6bcc6678` | silent (no diagnostic) | GAP: no test there runs `EXPLAIN ANALYZE` through the cluster |
| Distributed `EXPLAIN` | #34a | present | **Upstreamed** `apache#1309` | upstream's form taken | `state/distributed_explain.rs` | `e6bcc6678` | silent (no diagnostic) | `crates/runtime-http/tests/cluster/distributed_cayenne_catalog.rs`, `crates/runtime-http/tests/cluster/distributed_iceberg.rs` |
| EXPLAIN FORMAT TREE round-trip | #34b | **lost** | Appetite via `#1627` | restore from history (`07be66a8` / #34) as P2 | FORMAT TREE codec | `e6bcc6678` | not on this line | none |
| Executor system/process metrics (`memory-stats`) | upstream `#1547` | present (adopted on merge) | Present on `54.0.0` | `adopt-upstream` | `ExecutorMetricCollectionPolicy`, `os_info`, expanded `ExecutorMetric` | — | not a Spice patch | none |

## Commits that carry no change of their own

Every other commit of `git log --no-merges e25c2a55..91d89665`. The rows above name the rest.

| Group | Commits |
|---|---|
| Repairs after the 54.0.0 merge, in upstream's form except the TPC-H job's disk cleanup and vcore count | 5: `6f9014e9a`, `664fa22fc`, `0af1a400c`, `9bcc3f52d`, `f754fed27` |
| Upstream commits that upstream's release branches also hold | 3: `a15c86be6`, `18566b9c6`, `d53799655` |
| DataFusion, Arrow and Vortex versions | 12: `e7fee9d1d`, `c6871700b`, `869b1a024`, `717499cd6`, `de196f2ee`, `cb3385e51`, `03f70eea2`, `e13e28b68`, `64e210cf8`, `8bf37ad08`, `e3391821d`, `132d6c6e2` |
| Lockfile, manifests, formatting and lints | 11: `9b60af1b3`, `af034f6b9`, `b4a797c54`, `b7472de42`, `d7cb3db4d`, `c6b73e646`, `b90863018`, `5cdc37ac4`, `7c4d54c2c`, `77da068c6`, `557ae4ea0` |
| Tried on the way to #28 and #33, and removed again | 16: `1e3e2801b`, `e38b4e796`, `e1d5a33c1`, `ee23c42b7`, `7b6870aac`, `c078cae8d`, `4966e409a`, `b81643a2a`, `4355e0eb0`, `7a77fb7d7`, `6369f12a4`, `5bd6d02f7`, `d7d7a81b7`, `2684dcdc1`, `af764ed41`, `1f505e531` |
| Documentation | 4: `f7d285c59`, `9069c59ad`, `0e3109c0c`, `cf617435c` |

---

## Silently lost at tip — restore checklist

These were present before the lossy `53.0.0` whole-tree merge (`0b95c9d7`)
and/or were never carried through the DF54 bump. Independent of upstreaming.

| # | Action on Ballista 54 merge | Source commit(s) | Merge status |
|---|---|---|---|
| #29 parquet `metadata_size_hint` | **Restore** fork workaround | `a4b0db68` | **done** |
| #34 EXPLAIN ANALYZE | **Adopt upstream** `#1567`/`#1635` via merge | upstream | **done** (`GetJobMetrics` RPC + client exec) |
| #27/#33 broadcast + dynamic filters | **Adopt upstream** `#1900`/`#1904` + `enable_dynamic_filter_pushdown=false` | upstream | **done** (extension defaults) |
| #28.1 TopK single-stage | **Restore** | `8bc4d752` / `42f17f88` | **done** |
| #36 `find_fetch_failed` drill-through | **Verify** still needed; restore if yes | `c14e3e7c` (error conversion hunk) | **done** |
| #24 lazy `BatchCoalescer` | **Restore** | `ad88031f` | **done** (`LimitedBatchCoalescer`) |
| #39 stuck-query watchdog | Low urgency; concept → `#2030` | `7e9872a5` | deferred |
| `#1547` executor metrics | **Adopt upstream** via merge | upstream | **done** (Spice `ExecutorMetricsCollector` retained alongside) |
| Crate versions `52.0.0` → `54.0.0` | Bump during merge | upstream `#2004` | **done** |
| Upstream AQE coalesce / `CoalescePlan` | Adopt upstream AQE; add coalesce/broadcast APIs to Spice shuffle reader | upstream | **done** (Spice fetch transport kept) |

Process rule for this merge and future ones: after resolving conflicts, run a
sentinel grep pass over this inventory and fail the upgrade if any `present`
row's sentinel disappears without an explicit disposition update.

## Upstream features the merge must pick up

Not Spice patches — features the fork never absorbed because it skipped the
53→54 development cycle. Status after the post-review repair commit:

- `#1567` / `#1635` distributed EXPLAIN ANALYZE — **adopted** (merge)
- `#1900` / `#1904` broadcast-safe joins + demotion — **adopted** (AQE path via
  merge; the static-planner half — `maybe_promote_to_broadcast`, CollectLeft
  demotion guard, SMJ→hash conversion, broadcast stage lowering, the
  `ballista.optimizer.broadcast_join_threshold_bytes` /
  `broadcast_sort_merge_join_enabled` config keys and
  `with_ballista_broadcast_join_threshold_bytes` — was clobbered and re-added
  in the repair commit, with upstream's 12 planner broadcast tests)
- `#1951` shuffle-fetch governor + h2 windows + retry — **ADOPTED**
  (follow-up commit): the remote-fetch path now uses upstream's mechanics —
  three-gate reduce-side governor (`max_bytes_in_flight`,
  `max_blocks_in_flight_per_address`, max concurrent requests), fully
  buffered fetches (`fetch_partition_buffered` + `GovernedStream`),
  reduce-side `with_retry` with `ballista.client.io_retries_times` /
  `io_retry_wait_time_ms` at upstream defaults (3 / 3000 ms), the
  `BallistaClientPool` / `DefaultBallistaClientPool` client pool with the
  executor `--client-ttl` option (default 0 = no pooling, upstream default),
  and config-driven h2 windows. Retained fork deltas inside that path:
  (a) pool misses connect via `connect_ballista_client`, which places the
  channel's h2 driver on the registered shuffle transport runtime (#63b);
  (b) `BallistaClient::try_new` keeps the fork's keepalive tuning (60s
  keepalive-ack) and `InactivityTimeoutStream` wrapping (#62b);
  (c) NotFound-from-fetch keeps the fork's missing-partition-is-empty
  semantics (#54) and does not discard the pooled client;
  (d) the fetch action stays path-based (fork location model), and the
  memory:// / object-store / vortex reader classes sit outside the governor.
  **Deployment note:** pooling is opt-in via `--client-ttl` (or
  `DefaultExecutionEngine::with_client_pool` for embedders); the spiceai
  runtime MUST configure a pool when repinning or fetches connect per
  request (the pre-#57 connection-storm regime).
  `ballista.shuffle.remote_read_prefer_flight` still defaults to **true** —
  the fork's block-IO transport cannot serve sort-based shuffle (enabled by
  default), so the upstream sort-shuffle test's block-IO cases stay removed.
- `#1623` sort-shuffle default-on — **adopted**, with the upstream per-task
  memory budget ported into the Spice writer: spill decisions use a private
  `memory_limit_per_task_bytes` counter (default 256 MiB), and a best-effort
  `MemoryReservation` on the FairSpillPool so other operators see the RSS.
  Without that reservation, TPC-H SF10 Q18 OOMs under the CI
  `--memory-pool-size 2GB` / `--concurrent-tasks 4` budget. The Spice
  path-based writer (eager `PartitionBuffer`) is retained; only the memory
  model was aligned. Deprecated config keys `buffer_size` / `spill_threshold`
  / `memory_limit` remain accepted for wire/embedder compat. TPC-H SF10 CI
  uses `--concurrent-tasks 2` (vs upstream's 4) so each FairSpillPool share
  is ~1GiB; with 4 tasks the Spice eager `PartitionBuffer` writer OOMs SF10 Q18
  under SMJ plans. A disk-cleanup step before data gen avoids flaky ENOSPC.
- `#1911` partition pruning — **adopted** (repair commit; active under
  `disable-stage-plan-cache`, ignored when the stage-plan cache is on)
- `#1902` preserve user session config overrides — **adopted** (merge)
- `#1982` selective shuffle cleanup on job success — **adopted** (repair
  commit: `intermediate_stage_ids` → `remove_stage_ids` end-to-end; the
  executor also applies the selective semantics to the in-memory shuffle
  manager)
- `#1995` share read-side runtime state — **adopted** (repair commit:
  `runtime_cache` wired into executor lib/config/process, session-keyed LRU;
  also restored upstream's `--memory-pool-size` FairSpillPool option)
- `#1547` executor system/process metrics — **adopted** (merge)
- `#1968` shuffle-read / per-operator metrics — **adopted** (repair commit:
  `ShuffleReadMetrics` mapped onto the Spice fetch pipeline — memory + local
  count as `local_partitions`, object-store + flight as `remote_partitions`;
  writer Displays render child metrics)
- `#1949` failed-task surfacing in TUI/REST — **adopted** (repair commit:
  upstream `scheduler/src/api/` restored wholesale, incl. `get_job`,
  `get_job_config`, `get_executor_info`, `get_scheduler_version`, typed
  failed-task reasons, CORS options `--cors-allowed-origins/-methods` and
  `--disable-rest-api` from `#1818`; `ExecutorManager::get_executors_state`
  and `TaskManager::get_all_jobs` renamed to upstream form; **embedder note:**
  the `JobState` trait gained `get_all_jobs` — external implementations must
  add it)
- Ballista crate version bump to `54.0.0` — **adopted** (merge)
- `#1999` task duration in finished-task log — **adopted** (repair commit)

## Upstream work status

### Open

| Apache issue / PR | Fork source | State |
|---|---|---|
| [#2193](https://github.com/apache/datafusion-ballista/issues/2193) | Found while validating #58 | Default `prefer_hash_join=false` path selects `SortMergeJoinExec` and loses `NOT IN` null-aware semantics |
| [#1891](https://github.com/apache/datafusion-ballista/pull/1891) | #15 | Open, but current `ClusterState::job_state_events` is already equivalent for the screened use case; reassess scope |
| [#2158](https://github.com/apache/datafusion-ballista/issues/2158) reconciliation item | #57 | Confirm current-main wedge before implementation |

### Completed since the previous snapshot

| Apache PR | Fork source | Result |
|---|---|---|
| [#2159](https://github.com/apache/datafusion-ballista/pull/2159) | #26 | Merged: busy executors continue heartbeating |
| [#2037](https://github.com/apache/datafusion-ballista/pull/2037) | #59 (+ part of #60) | Merged: terminal state persists before cache eviction |
| [#1892](https://github.com/apache/datafusion-ballista/pull/1892) | #14 | Merged: external executor semaphore |
| [#1893](https://github.com/apache/datafusion-ballista/pull/1893) | #12 | Merged: `poll_now_notify` and `on_work_available` |
| [#2188](https://github.com/apache/datafusion-ballista/pull/2188) | #58 | Merged: null-aware anti joins run in one task |

## Structural gaps to full upstream reliance

The individual patches above are the small stuff — each is a rebase or a
one-off upstream PR. What actually decides whether this fork can shrink to a
thin re-pin (or disappear) are the five structural gaps below. Track them
here across upgrade cycles; update `Status` whenever an RFC, upstream PR, or
benchmark moves one of them.

Goal state: **unforked Ballista source consumed via `[patch]` against the
Spice DataFusion fork**, with Spice-only pieces (Vortex codec, remote
catalog, Prometheus collector) living as plugins behind upstream extension
points instead of in-tree edits.

### Gap 1 — Pluggable shuffle storage (the long pole)

The fork's center of gravity: `memory://`, S3/Azure object-store shuffle,
and Vortex all hang off the **path-based `PartitionLocation` model**, while
upstream committed to `file_id`/`is_sort_shuffle`. This proto divergence is
the recurring merge-conflict source, and it is why block-IO sort-shuffle is
unsupported on the fork.

- **Exit**: upstream's own invitations — the
  [#1539](https://github.com/apache/datafusion-ballista/issues/1539)
  object-store-shuffle RFC and
  [#1980](https://github.com/apache/datafusion-ballista/issues/1980) format
  hooks. A `ShuffleStorage`-style trait upstream lets memory/object-store/
  Vortex become backends and retires the path-vs-file_id fork.
- **Prereq for Vortex specifically**: a non-git-fork dependency story
  (upstream will not take a git dep on `spiceai/vortex`).
- **Effort**: design doc + months; community project, not a patch.
- **Status**: not started. Next step: write the RFC against #1539.

### Gap 2 — Embedding API upstream

Spice runs the scheduler and executor **in-process**; upstream is
binary-first. The embedder hooks (`readiness` oneshot, `OnCancelTasksFn`,
`override_metrics_collector`, `get_job_execution_graph`,
`submit_job_with_id`/`recover_job`, `BallistaBuilder`, `poll_now_notify`)
are individually small but need upstream to accept *embedders as a
first-class consumer* as a design stance.

- **Exit**: one umbrella "embedding API" proposal rather than ten drive-by
  hook PRs; #56 (graph serde / recovery) already has a path via the
  [#2030](https://github.com/apache/datafusion-ballista/issues/2030) HA RFC.
- **Status**: not started as an umbrella; individual pieces tracked in the
  inventory above. `ClusterState::job_state_events` now covers the screened
  #1891 use case, and #1893 has merged. Next step: reassess #1891, then fold
  the remaining review feedback into an umbrella issue.

### Gap 3 — Catalog/UDF sync as an extension point

`remote_catalog` / `RemoteScalarUDF` were **rejected upstream**
([apache#1333](https://github.com/apache/datafusion-ballista/pull/1333))
with a counter-offer: a gRPC service-extension hook. This is a redesign,
not a rebase — the sync logic moves into Spice, implemented against an
upstream extension point.

- **Exit**: upstream service-extension hook lands; fork keeps only a plugin.
- **Status**: waiting on hook design. Next step: propose the hook shape
  upstream (can cite the fork's implementation as the motivating consumer).

### Gap 4 — Consistent-hash task binding: benchmark, then decide

Upstream deleted the consistent-hash policy and bet on `#1911` partition
pruning instead. The fork now has **both** (pruning adopted in the repair
commit), which makes the question empirical for the first time.

- **Exit A**: SF100 benchmark shows pruning covers it → drop the fork
  policy.
- **Exit B**: benchmark shows a real win → re-propose upstream with the
  numbers (exactly the evidence upstream asked for when removing it).
- **Status**: testable now. Next step: SF100 run with consistent-hash
  disabled, compare shuffle-read locality + QPH.

### Gap 5 — DataFusion pin alignment

Spice runs on its own DataFusion fork; upstream Ballista pins apache
releases. This does **not** force a Ballista source fork — `[patch]`-
substituting the DF crates works as long as the Spice DF fork stays
API-compatible — but it fixes the endgame as "unforked Ballista source,
rebuilt against our DF", never "crates.io binaries".

- **Exit**: keep the Spice DF fork patch-thin (API-additive only); verify
  each Ballista upgrade builds with `[patch.crates-io]` substitution.
- **Status**: ongoing discipline, no one-time fix. Next step: try building
  this branch against unmodified upstream Ballista source + `[patch]`ed DF
  to measure how far away that already is.

### Burndown order

1. Fix the default sort-merge planning path in `#2193`.
2. Port #60's two residual lock-hygiene fixes. In parallel, reproduce the
   #57 pull-scheduler revival wedge before proposing reconciliation; assess its
   failed-poll status buffer separately. #26/#53/#59 are now upstream and #54 is
   obsolete in upstream's current sort-shuffle path. Keep #36/#24 as lower-priority
   focused candidates and file the #29 root-cause fix in DataFusion.
3. Reassess #1891 against the equivalent current API.
4. Start Gap 1 (shuffle-storage RFC) immediately — it is the long pole and
   gates the proto convergence every future merge pays for.
5. Gap 4 benchmark next SF100 cycle (cheap, may delete a subsystem).
6. Gap 2 umbrella proposal once #1891 concludes.

## Related maps

- Merged Spice PR number list (talk artifact): `ballista-ha-talk-copy/fork-pr-map.md` in `spiceai-project` / `ballista-talk`
- Full upstreaming roadmap + analysis: https://ember-reef-w54j.here.now/
