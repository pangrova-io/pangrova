# Distributed Metastore V17 - S01-S43 progress ledger

Tracked working ledger for V17 FINAL delivery. Status is evidence-based and is
updated as each batch lands. It is not a claim of production qualification.

- Last updated: 2026-12-26
- Reference commit: `aa79c75855` (branch `feat/v17-distributed-metastore`)
- Design baselines: V17 FINAL top revision (2026-12-25 12:21 CST), V14 S01-S43
  review, Remaining Work ledger (snapshot at `e98401d6dd`), V1 MetaServer
  architecture/acceptance.

## Status vocabulary

| Label | Meaning |
|---|---|
| E | Encoded in source, unit-local only, not wired to a production entry |
| W | Wired to an actual production entry |
| V | Locally verified at the reference commit or a named commit |
| Q | Independently qualified with reproducible evidence (artifact/digest/run) |
| M | Missing |

A cell records the strongest verified status plus the evidence anchor.

## V17 architecture phases (do not mix with Ledger-P priorities)

- V17-P0: S01-S06 foundation, data ownership, atomic semantics, deps, wire, baseline
- V17-P1: S07-S15 standalone service, durable state, consensus, ingress, auth, List/Watch, Java client, Coordinator non-PG assembly
- V17-P2: S16-S29 native facts, connectors, external commit, registry, tasks, budgets, Stage/FILE
- V17-P3: S30-S34 product scenarios: Dataset/Tensor/Flight/REST/Python, ANN/Generation, CDC/MV, Shuffle/GC, ecosystem
- C-core: real positive/negative evidence for core features and entries before V17-P4
- V17-P4: S35-S37 final Rust tiered storage/meta-recovery, S3/OSS/HDFS, remove legacy recovery
- V17-P5: S38-S40 online growth, group move/split/merge, storage migration, versioning, G6 same-SHA qualification
- V17-P6: S41-S43 fresh deploy of the final sole architecture, fault replay, monitoring, retirement

## S01-S43 ledger

| S | V17 | Ledger | Scope | Status | Evidence at reference commit |
|---|---|---|---|---|---|
| S01 | P0 | P0 | Tree/asset/ownership baseline | V | `.pangrova/metastore-v17/r0-source-baseline.json`, `installed-schema/*`; full release/asset closure missing |
| S02 | P0 | P1 | Atomic contracts and boundaries | E | `ownership/atomic-contracts.md`; no formal complete service contract set |
| S03 | P0 | P0 | ADR, exact deps, build baseline | V | 6-crate workspace + pinned `Cargo.lock`, `rust-toolchain.toml`; Rust qualification fixtures now use pure-Rust AWS-LC P-256/Ed25519 PKI (`crates/meta-server/tests/support/pki.rs`) instead of host `openssl`, and `meta-server` production runtime uses fixed 8 MiB Tokio worker stacks to prevent multi-voter stack overflow; full release/SBOM/multi-platform closure missing |
| S04 | P0 | P5 | Neutral semantic ports | E/W | `meta-protocol` types; Java typed client; real host wired only for SQL sessions partially |
| S05 | P0 | P0/P1 | Cross-language typed wire | V | Java<->Rust live mTLS interop test (`RustMetaServerInteropTest`, 1/1 pass on release SHA `b1d9f2d7...`); full golden matrix open |
| S06 | P0 | P2/P4 | Behavioral oracle | E | `.pangrova/metastore-v17/ownership/s06/README.md`, Rust/Java qualification suites; no complete PG<->Meta oracle |
| S07 | P1 | P1 | Standalone Rust server | V | `meta-server` binary: `serve`, `fresh-root`, `resume-root`, `fresh-target`, `resume-target`, `prepare-genesis`, `probe-ready`; bare-metal OS-process tests. `production_listener_mounts_every_meta_rpc_handler` proves all 11 user-listener services (57 RPCs, including TaskWindowService, RegisterOriginalSourceTask and Worker soft telemetry) and all 11 `MetaPeerService` RPCs are mounted on the real pinned-mTLS listener with no UNIMPLEMENTED/test-probe handler, while `MetaBackupProviderService` is absent from MetaServer as the separate provider role. Remote-only non-root placement hosts use the real `RemoteDirectoryClient`/`RemoteRootAuthority`/`RemotePendingRootAuthority` over pinned mTLS with `fresh-target`/`resume-target` signed bootstrap; the root pending-group collector verifies all-voter `ReadGroupBootstrapApplied` witnesses and commits `RootGroupAction::Activate`. `remote_host_qualification` 2/2 now includes 3-voter pending-target activation quorum, activation, active serve restart and denial paths alongside 1-voter; bare-metal 4/4 and server lib 13/13 pass. Helm chart supports homogeneous `root`/`remote` profiles with validated target-bootstrap secret and rootPeer CIDRs (render tests 6/6). New `remote_target_process_qualification` proves three separate real `fresh-target` OS processes (distinct PIDs/certs/storage), pending SIGTERM plus `resume-target`, 2/3 bootstrap quorum vs all-voter activation witness collection, qualified activation, production `RemoteDirectoryClient`/root reads and live root writes, active SIGTERM plus `serve` restart, and fail-closed denials for quorum/mixed-profile/unqualified/foreign/tampered resumed state; pending target startup now drains on SIGTERM and emits `bootstrap_ready`. Open: signed release artifact packaging; cross-physical-host qualification remains separate |
| S08 | P1 | P2 | Durable Raft log/vote storage | E/V | RocksDB `meta-storage`, `meta-raft` store adapter suites; worktree run at current code: `meta-storage` 24, `meta-state-machine` 13, `meta-service` 19, `meta-raft --all-features` 77 passed / 0 failed (unmodified official OpenRaft storage suite passes through existing test-only canonical fixture declarations; production strict applied-log continuity and snapshot ownership guards unchanged), `meta-server --lib` 13; S08 actual workflow result not re-captured at reference commit |
| S09 | P1 | P2 | Deterministic Apply/CAS | E/V | `meta-state-machine` typed apply; crate tests; formal closure open |
| S10 | P1 | P2 | Snapshot/compaction/backup | V | `root_backup_recovery_qualification` 3/3 at `ceccf1afd7` (24.12s main debug run): single-voter Active/Released reverse backup authority Admit/PUT/Verify/Read; real 3-voter signed root over distinct RocksDB stores/certs/incarnations/pinned mTLS with quorum bootstrap, dual-slot provider ACK, content-verify outage, leader shutdown/failover with 2/3 quorum, rejoin, no re-PUT resume, all-voter release/floor hydration, full restart idempotence and insufficient-quorum denials; Completed-state restart-before-release proving no re-PUT, no unsafe floor advancement and idempotent release. Fixed production restart-recovery bugs (known-ACK grant target, active-attempt preflight capture target) and bounded provider read-ahead coalescing in `BoundedReader` (64 KiB read-ahead charged to the same cumulative cap, seek/pending reset, exact EOF/length enforcement). Open: separate OS-process/Java backup-provider restart, cross-host DR, and leader failover before provider ACK while capture artifact is still node-local (new leader returns NotFound fail-closed; artifact replication/abandon flow not implemented) |
| S11 | P1 | P2 | 1/3/5 consensus, ReadIndex, membership | V | `crates/meta-server/tests/bare_metal_process_qualification.rs` 4/4 passed in debug (`19.52s`) and `--release` (`6.00s`) (1/3/5-voter real OS processes, quorum loss/rejoin, restart, isolation + all-RPC mount audit); `remote_host_qualification` 2/2 includes real 3-voter pending-target activation with 2/3 quorum bootstrap, all-voter witness collection, activation, active restart and negative denials; `remote_target_process_qualification` 1/1 additionally runs three separate compiled `meta-server` target OS processes through `fresh-target`, pending `resume-target`, activation, and `serve` restart at `95e6e7d06e` (19.75s local debug run). `root_backup_recovery_qualification` 3/3 additionally proves a 3-voter signed root backup failover/rejoin/resume with 2/3 quorum and restart idempotence at `ceccf1afd7`. Release measurements on fresh empty stores, same host: 1-voter read 1916.9 ops/s p99 1253 us RSS 24480 KiB disk 296239 B; 3-voter read 559.9 ops/s p99 2256 us, write 184.8 ops/s p99 5901 us, leader RSS 27200 KiB disk 1092389 B; 5-voter read 203.3 ops/s p99 10162 us, write 80.2 ops/s p99 13558 us, leader RSS 28928 KiB disk 1520498 B. External/remote-host and long-run qualification remain open |
| S12 | P1 | P2 | Storage/fault qualification | V | `storage_fault_process_qualification` 3/3 at `31570aee1f` (1.94s local debug): real `fresh-root` commit then abrupt SIGKILL and ordinary `serve` restart preserves exact receipt and probe-ready applied cut (RPO=0); corrupt WAL, truncated MANIFEST, deleted CURRENT and deleted WAL each fail closed with no `listener_ready` and unchanged durable fingerprint/no replacement state; read-only storage tree fails safe then recovers exact prior state after permission restore. `meta-storage` 24/24. Open: process-level disk full/ENOSPC, slow disk latency, physical clock uncertainty/skew bound and long-run S2 stability remain unqualified |
| S13 | P1 | P5 | Java Meta client/RPC | V | `pangrova-metastore-client` 114/114 tests (JDK 17) + Checkstyle 0; live Java<->Rust mTLS interop now also proves root `readAdministrator` + `enroll` (exact replay, pre-release non-provider denial, unenrolled leaf denial) |
| S14 | P1 | P2 | List/Watch/replay | E/V | `RegistryDiscovery` + watch projection; new `registry_membership_qualification.rs` proves live production `WorkerRegistryService` List fixed-cut pages (3 pages), Watch events, point current/fenced/absent, and negative TLS reads on the real signed-root mTLS listener; Java live Watch qualification open |
| S15 | P1 | P5 | Domain assembly/host | W/V | Production Meta mode now resolves `system/security-source-publication/v1` and `system/execution-owner/v1` on the same selected channel, materializes the complete verified catalog baseline into the local catalog graph and read-only deployment projection before MarkReady, and refuses PostgreSQL catalog seed directories (`MetaCatalogBaselineInstaller`/`MetaCatalogDeploymentProjection`). `CoordinatorMetaSqlSessionAdmission` and `MetaSqlSessionStore.set(QuerySession, Mutation)` implement the live execution-anchor + Coordinator enrollment + SourceAuthority FreezeQuery admission chain, but the production store is not yet configured because a dedicated AuthenticationIssuer channel and QueryJournal accepted-assignment provider are still missing; the SQL session endpoint remains disabled in Meta mode. Focused tests 24/24 pass and Checkstyle 0 for the touched modules |

S15 prerequisite evidence captured at `57c1b53ad8`: MetaServer `SourceAuthorityService` SQL
session `Set` requires all of (a) a live Coordinator root-actor enrollment and live
Coordinator membership fence/Ready lease, (b) an `ExecutionOwnerService` execution
anchor + provisioned budget for the query id, (c) `SourceAuthorityService` FreezeQuery
`OriginalQueryAdmission` for the same query id, and (d) a live `QueryJournalService`
accepted record bound to an idempotency index and a qualified journal provider policy.
The production Coordinator currently writes none of these to Meta and has no
`QueryJournalLifecyclePort` Meta implementation, so wiring only the SQL session store
would surface a non-functional `SET` path. Catalog baseline installation is also
required before Coordinator membership can reach Ready.
| S16 | P2 | P2 | Immutable facts/roots | E | `immutable_root_ref`, publication/root models; data-layer chain not wired |
| S17 | P2 | P5/P6 | Stage/FILE physical evidence | E | `source_stage_model`, `source_input_frame`; no real new-Meta chain |
| S18 | P2 | P6 | Business state extraction | E | 14 PostgreSQL persistence modules remain; extraction open |
| S19 | P2 | P2/P4 | Receipt retention/archive | E | archive/receipt retention models; real archive qualification open |
| S20 | P2 | P1/P5 | Catalog/effective ACL | E | `source_acl_model`, `source_authority_apply`; production entries not wired |
| S21 | P2 | P5 | Iceberg native catalog | E | `managed_format_model/iceberg_head`; production SDK path still PG-backed |
| S22 | P2 | P5 | Paimon native catalog | E | `paimon_head`; production chain not under Meta |
| S23 | P2 | P5 | Lance native namespace | E | `lance_dataset_root` protocol model; no real chain |
| S24 | P2 | P2/P5 | External/composite commit | E | transfer/archive proof models; real lost-ACK/concurrency E2E open |
| S25 | P2 | P1/P5 | Worker registry/lease/telemetry | W/V | Production `PangrovaWorkerMain` installs `WorkerMetaMembership` when `meta.client.host` is set; `WorkerHeartbeatBootstrap`/`WorkerBootstrapCleanup` use hard Register/Renew/Drain/Unregister without HTTP registration. With Meta membership, `TaskResource`/`TaskManager` verify the exact canonical task seal through `WorkerExecutionAuthorityClient` using the current Ready lease before any side effect, bind only the verified control epoch while keeping the local fence armed, and fail closed on unavailable/denied/expired proofs. Restarted Worker resolves exact Meta current member predecessor via `GetWorker` on the selected channel and supplies it as `ReplaceWorker` predecessor; Rust `read_worker_point` now dispatches Coordinator versus exact Worker-self authorization (active enrollment/role/cert/cluster/epoch/target+allowed scope/admission domain/logical ID; Worker self only `expected=None` and `minimum=None`, distinct `WorkerSelf` cut, re-authorization after read, foreign admission-domain member denied; absent/retired/expired own rows readable; List/Watch/Verify* remain Coordinator-only). Soft resource telemetry is a bounded non-Raft per-Worker sample over typed `WorkerRegistryService.ReportWorkerSoftTelemetry`/`ReadWorkerSoftTelemetry` (64 KiB retained, strictly newer sequence per fence, replacement/removal on fence/static/lease/route/expiry/retirement/applied regression, empty on fresh store); Worker sender runs only while Ready/live with exact fence and monotonic sequence and advisory failures never fence/degrade; Coordinator `MetaWorkerRegistry` validates identity/fence/static/lease/cut/bounds/freshness and keeps `SoftSample.empty()` on absence/unavailable while HTTP heartbeat remains 409 `meta-managed`. Verified: live `registry_membership_qualification` 1/1 (240.37s, worker self-read current/retired/absent/predecessor/foreign-domain denial, telemetry round-trip/stale/wrong fence/domain/route/non-Ready/expired/revoked/oversized, no Raft applied movement, replacement/expiry removal, Worker cert denials), `meta-protocol` 235, `meta-raft --all-features` 78, `meta-server --lib` focused remote-host 2/2, bare-metal 4/4, Java focused tests (`RegistryClientTlsTest` 34/34, `CoordinatorMetaRuntimeTlsTest`, Worker soft telemetry/membership/admission tests, `WorkerResourceVersionCheckTest` 15/15), Checkstyle 0, proto descriptor gate OK, docs updated. Open: full Meta process restart/failover inside the live telemetry qualification and 2-Coordinator/2-Worker live E2E |
| S26 | P2 | P1/P5 | Active-Active/query owner | W/V | Rust `CoordinatorMembershipService` mounted and live-qualified by `registry_membership_qualification.rs`. Production `PangrovaCoordinatorMain` selects Meta only with explicit `meta.client.host` (partial config fails startup); `CoordinatorMetaRuntime` resolves coordinator/worker/source-publication/execution-owner routes over one selected mTLS channel, performs Register -> verified catalog baseline install -> Ready, bounded 30s lease renewal, drain and exact retirement; legacy HA PG registration is not installed in Meta mode. `MetaExecutionAnchorStore` replaces JDBC execution anchors in Meta mode (tenant-limited and quality-read admission fail closed because Meta's execution-owner protocol lacks those PostgreSQL models). `MetaWorkerRegistry` provides read-only fixed-cut List discovery and clears topology on unavailable/expired views; HTTP Worker register/heartbeat/withdraw returns 409 `meta-managed`. `RemoteTaskDispatcher` derives/validates the canonical Meta task-admission seal; production Coordinator Meta mode now installs `CoordinatorMetaOriginalSourceTaskRegistrar`, resolves exact original eager INSERT write context/authorization/partition roster, uploads exact immutable logical/request frames to `meta.source-frame-provider.storage.*`, and registers via typed `SourceAuthorityService.RegisterOriginalSourceTask` over the sole selected mTLS channel. MetaServer independently validates canonical TaskRequest/seal/write-binding bytes, source head/ACL/catalog/admission/subject/anchor/Worker qualification/frame policy and persists plan/frames/partitions/task through deterministic `SourceTaskAction::Register`; exact duplicate replays receipt. Verified `CoordinatorMetaRuntimeTlsTest` 10/10, `SourcePublicationAuthorityClientTlsTest` 6/6, `MetaPrivateObjectRouteSettingsTest`, Checkstyle 0 across touched modules, `meta-protocol` 232, `meta-state-machine` 23, `meta-service` 14, `meta-raft --all-features` 77, `meta-server --lib` 13, bare-metal 4/4, and proto descriptor gate OK. Open: SQL session production wiring with AuthenticationIssuer and QueryJournal, predecessor restart fence, 2-Coordinator live Rust E2E |
| S27 | P2 | P1/P4 | Global budgets/admission | E | scope budgets + runtime admissions; multi-node budget qualification open |
| S28 | P2 | P1/P2 | TaskWindow/scope recovery | W/V | Execution-scoped TaskWindow runtime in `task_window_model`, `task_window_apply`, `task_window_read`, `node/task_window` and mounted `TaskWindowService` on the production user mTLS listener; bounded roots/coverage/fences/quota/manifests in Raft with shared receipt/archive admission, snapshot accounting and `FEATURE_TASK_WINDOW` gating. Verified unit/native/service suites and live production-listener qualification (multi-slot out-of-order coverage, hole blocking, duplicate/conflict and stale-fence rejection, coordinator replacement with unchanged scope fence, proven-drain cancel, never-dispatched replacement, durable restart read/resolve) plus bare-metal 4/4 mount audit; `meta-raft --all-features` 77 passed / 0 failed at `070f7155b1` |
| S29 | P2 | P5/P6 | FILE/Stage lifecycle | E | stage/input-frame models; full runtime open |
| S30 | P3 | P5/P6 | Dataset/Tensor/Flight | E | protocol roots; public SQL/REST/Flight chain still legacy authority |
| S31 | P3 | P5/P6 | Index/Generation/ANN | E | client read-only index status (remote `a5c8a3440b`); generation runtime not under Meta |
| S32 | P3 | P2/P5 | Materialization/CDC | E | client read-only materialization status (remote `53409704f7`); CDC first-refresh runtime open |
| S33 | P3 | P2/P5 | Shuffle/retention/GC | M | no Rust Meta shuffle implementation |
| S34 | P3 | P6 | Ecosystem and acceleration | E | Python packages exist; not connected to new Meta authority |
| S35 | P4 | P6 | Module cleanup/wiring | E | no `meta-recovery` crate yet (V17-P4 after C-core); 14 PG modules and Java backup provider remain |
| S36 | P4 | P3/P4 | Zero-PG deployment | E | `docs/deployment/meta-server-bare-metal.md`, `deploy/helm/pangrova-meta`; no signed release artifact/real deployment |
| S37 | P4 | support | CI/release/docs | E | bare-metal deploy doc + S08 workflow; full same-SHA CI qualification open |
| S38 | P5 | P7 | Future online migration | M/E | transfer oracle scripts + `original_transfer_cuts`/`archive_transfer`; no runtime move/split/merge |
| S39 | P5 | P4/P7 | Target install/reconcile | M/E | target-apply/restore/spool oracle scripts; no runtime |
| S40 | P5 | P4/P7 | G6 full qualification | E | `record-g6.py`, `acceptance-map.json`; strict acceptance 0/43 |
| S41 | P6 | P7 | Fresh deploy/sole authority | M | no evidence |
| S42 | P6 | P4/P7 | Monitoring/revalidation | E/V | structured stderr events + read-only `probe-ready`; production long-run monitoring open |
| S43 | P6 | P6 | Proven retirement | E | retirement preflight script; legacy PG/provider paths still present |

## MetaServer five independent bare-metal gates

| Gate | Status | Evidence |
|---|---|---|
| 1. Exact-SHA release artifact and process identity | V (current tree) | `bare_metal_process_qualification.rs` `--release` 4/4 at current tree (`6.00s`) verifies release binary SHA-256 `1fb5ba30105620fb8099be36d6eda7c995051bb74206819f227f737d118b1750` and process identity; final-SHA CI artifact packaging still open |
| 2. Ready + public RPC call/status | V (current tree) | Non-admin pinned-mTLS `probe-ready`, real `RootDirectoryReadService` and `ReadRootRecoveryActor` calls, plus all-RPC mount audit (57 user + 11 peer RPCs, `MetaBackupProviderService` absent as separate provider role) passed at current tree |
| 3. Single durable process start/read/restart | V (current tree) | RPO=0 SIGTERM+restart test passed in debug and `--release` 4/4 at current tree |
| 4. 3/5-voter consistency/recovery/stability | V (current tree) | 3-voter and 5-voter real-process quorum, leader kill, minority fail-closed, rejoin, and S1 read/write/resource measurements passed in debug and `--release` at current tree; cross-host/long-run qualification open |
| 5. Process isolation/resource/shutdown/host deploy | V (current tree) | Process isolation, owner drain, graceful shutdown checks, RSS and on-disk measurements passed in debug and `--release` at current tree; external host deployment qualification open |

## Immediate next work packages

1. S25/S26: Complete live Java<->Rust Coordinator/Worker task authority, Coordinator Meta task-selection emission, execution-owner/query-journal/SQL-session/catalog-baseline admission, Worker soft telemetry, predecessor restart fence, and 2-Coordinator live E2E.
2. S15/S04/S13: Finish Coordinator Meta SQL sessions and verified catalog-baseline projection; remove remaining PG metadata authority in Meta deployment.
3. S14: Java live Watch qualification against the production Rust listener.
3. S08-S12: Re-run and capture same-SHA actual storage/consensus qualification plus release artifact packaging.
4. S20-S24: Catalog/ACL and native format authority through typed Meta source clients.
5. S28-S29: TaskWindow/scope recovery and Stage/FILE runtime.
6. S30-S34: C-core business entry wiring and real evidence before any V17-P4 work.
