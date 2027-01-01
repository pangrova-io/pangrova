# S39 isolated original transaction apply/checkpoint oracle

Test-only executable preparation for V17 S38–S40. Depends on the previously frozen S38 offline spool and its independently observed original synthetic PostgreSQL source, not a second production state machine. No application runtime modification, new protobuf or persistent product schema; no network or source feedback from the target adapter. The target SQLite file is disposable, local and intentionally small; it is **not** Pangrova Meta, a substitute for the planned RocksDB/OpenRaft adapter (S08), nor a deployed authority. S41/G6/G7 remain unqualified.

## Exact local contract

- A new target accepts only the complete baseline bytes whose SHA-256 matches the immutable source-export identity. Its exact two-relation projection is canonical and bounded. Reopen never reconstructs a missing target automatically. Recheck the same manifest on every operation.
- Source groups come exclusively from the independently validated S38 spool replay. Reject absent/changed/partial target checkpoint, another source, unknown source continuity, source-confirmed watermark beyond complete recoverable spool, or source changing between the two consistent bounded replay reads. No caller-provided operation list and no checkpoint leap based on an LSN alone.
- Compare the existing durable target checkpoint exactly, then independently recompute all expected rows and original operation receipts up to that checkpoint from baseline and ordered complete source groups; reject any discrepancy. Current oracle supports only the two named synthetic tables, exact narrow test_decoding INSERT/UPDATE/DELETE shapes, original primary key/field and row existence. Reject all other content; no general SQL or pgoutput decoding, catalog conversion or business-domain policy claim.
- One FULL-sync SQLite rollback-journal transaction applies the complete ordered original groups, all original operation IDs/commit LSN/payload hashes, and the one contiguous target interval checkpoint. Failure after an individual group or at precommit rolls back **all** effects. Actual abrupt process exit before commit restores exact old state; after commit preserves the whole result. Unknown lost ACK is observed from the independent durable target; an obsolete expected checkpoint refuses, exact current replay does not duplicate effects. An empty completely observed source interval may advance the exact target checkpoint without rows.
- All target rows, receipts, source event bytes and projection size bounded, source spool existing limits still mandatory. A target operation returns only the exact checkpoint applied in its own commit, not a subsequent peer's frontier. Hashes and fixture pre-state replay detect inconsistent contents, not malicious privileged rewriting, authentication or signatures.
- Full recomputation is a small test oracle, not a proposed full-history production apply hot path. Real target must atomically apply original typed domain command+receipt+checkpoint using its single authorized state-machine backend; prove baseline/native schema vectors, authentic source identity, immutable command identity, exact authorization and current owner epoch, committed monotonic checkpoint, unknown native work/drain/hold and directory activation. If original source is ahead of both target and recoverable spool, stop/reseed; no hidden fallback, dual writes or silent skipping.

## Reproducible evidence

Use the immediately preceding frozen S38 spool directory as PYTHONPATH; no duplicate adapter included. Required S38 `spool.py` SHA-256 `8d6f71e8fb8e6f2eebb990fa7cb47b02c088fd266f251632dea7c165170a89f6`, `spool_driver.py` SHA-256 `36c0a6d66db9ff58ae3d93749ee3cd468d489f8860dc7ea1b8464610d5cee13e`.

```sh
PYTHONPATH=<absolute-S38-spool-directory> PYTHONDONTWRITEBYTECODE=1 python3 test_target.py
```

Actual 9/9 local tests: successive complete and empty intervals, interruption after a group/before commit, abrupt subprocess death before/after commit, old target restore after source feedback, corrupt state/receipt/manifest, stale/foreign target checkpoint/export, unsupported original change, original missing-row rollback.

Actual PostgreSQL 16.16 official JDBC 42.7.4 and official test_decoding plugin source fixture, 10/10 markers in `actual-target-result.txt`. A derived S38 Java harness (separate unique fixture DB/slot name) exports actual fixed snapshot bytes and records a separate final SQL SELECT projection on the genuine source. It uses the exact existing S38 source-stream protocol and commits, stages/reopens the actual source spool before feedback, and after feedback loads the independently recorded baseline in a disposable local target. The source contains overlapping committed writes, rolled-back transaction, updates, deletes and inserts spanning state and receipt relations. The target rollback is injected between committed groups before the target transaction succeeds; exact SQL projection, five source transaction receipts, and full checkpoint match on durable reopen. Replay on exact completed target and restored original target matches; obsolete expected CAS refuses. An existing nonempty output directory is rejected before source connection. Both target markers and final source feedback marker were explicitly observed on the final fresh run, and the fixture own DB/slot cleanup verified.

Run only against separately authorized **disposable loopback** PostgreSQL 16 with logical WAL and test_decoding, empty output directory, no production credentials or slots:

```sh
javac -cp <pinned-postgresql-42.7.4.jar> -d <isolated-classes> LogicalTargetOracle.java
PYTHONPATH=<absolute-S38-spool-directory> PANGROVA_SYNTHETIC_PG_TEST=1 java -cp <isolated-classes>:<pinned-postgresql-42.7.4.jar> LogicalTargetOracle <empty-output-dir> <disposable-loopback-port> <fixture-user> <absolute-target_driver.py>
```

The first exploratory real run failed because the narrow synthetic parser did not admit uppercase suffixes present in genuine source fixture text; corrected strict grammar, reran full fresh source and target, then added independent-review guard for empty output/exclusive restored target creation, exact manifest recheck, bounded source projection before loading, and reran full final fresh fixture. Prior incomplete logs are not counted. No raw source records, local identities, SQLite databases, credentials, host paths or environment logs included.

## Remaining S39–S40 acceptance

Actual authenticated production pgoutput exporter, all supported original relation/constraint/SDK conversions, native version/pointer verification, original typed command routing and state-machine apply (not this SQLite oracle), independently durable target checkpoint and crash/recovery proof on pinned RocksDB/OpenRaft and actual multi-member quorum; target restore to older state may need exact retained spool or explicit new source export; no source feedback from mere target intent. Actual S02 atomic closure/auth barrier, split/merge generation CAS, all original pins/UNKNOWN/drain and transfer/activation proof remain prerequisites. This fixture executes no production migration, changes no existing production storage, and claims no product readiness.
