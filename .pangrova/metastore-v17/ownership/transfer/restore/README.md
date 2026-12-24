# S40 paired source spool and target restore matrix (isolated evidence)

This executable test harness extends the preceding S38/S39 fixtures, not Pangrova's production backup, checkpoint or Meta state machine. No new source connection, feedback API, protocol, storage authority, live application data or cutover. Use the exact preceding frozen S38 spool (manifest SHA 8c13f754 prefix) and S39 local target (manifest SHA f18cd4f503251b3564e82c98fb42c02f252f5f98415d89f30955d1c1cfa3cc8f). S39 Java harness SHA `9609c9b2d56686e6973f799b8f3e82afdfc18bb317573416dbb935183138a0b2`, target adapter SHA `7b97403ac9f3dc236d9ae2a293aef9ed7815e09c8bd350d20d52711004fd5285`, driver SHA `77f3cddea8d8d91ee588532f8e933c8bba0ebf8b3dcf571fad3bcf3af971cbf4`. S38 spool SHA `8d6f71e8fb8e6f2eebb990fa7cb47b02c088fd266f251632dea7c165170a89f6`; no copied alternate implementations.

## Actual experiment

On a new actual PostgreSQL 16.16 official test_decoding fixture with JDBC 42.7.4, the first four committed groups are captured into the original durable S38 local spool at the exact first source interval. The S39 local target is applied and read back at that same checkpoint, before any later source commit/feedback. Close each file and copy the actual first-boundary state; exclusive create, no unresolved rollback journal, bounded file size, file+directory fsync. These are actual earlier local copies, not current state truncated or synthetically relabelled. The original second commit is then emitted into a second durable spool interval and the actual source confirms the exact later commit. Run S39 current target parity with independent SQL state and original ordered receipts and final checkpoint.

Under the observed later source confirmation, exercise both target versions with both spool versions:

| Restored spool | Restored target | Result |
|---|---|---|
| Earlier exact first boundary | Earlier exact first boundary | Refuse: source confirmation ahead of complete recoverable spool. Target stays byte/state/receipt/checkpoint-equivalent; no target writes or source feedback. |
| Earlier exact first boundary | Current exact second boundary | Same refusal: this target oracle cannot leap across a missing retained source interval even if target state happens to be current. |
| Current exact second boundary | Earlier exact first boundary | Apply only exact missing original commit group after verified predecessor; four original receipt prefix entries identical, fifth original receipt added, full target state/checkpoint equals verified current target. |
| Current exact second boundary | Current exact second boundary | Exact replay/no additional effect; complete state/receipts/checkpoint equal. |

Actual 12/12 markers in `paired-restore-result.txt`, including three new restore-specific markers, previous source/export/spool and target checks, final exact source feedback and own unique disposable DB/slot cleanup. No production object backup, source failover, slot recreation, group/quorum, or target crash at Raft apply is qualified.

## Reproduction

Use the sealed S39 `LogicalTargetOracle.java` compiled with JDK17 and pinned JDBC as documented there. Explicitly authorized unique disposable loopback PostgreSQL only; S39 refuses nonempty output before opening source.

```sh
PYTHONPATH=<absolute-S39-directory>:<absolute-S38-directory> PANGROVA_SYNTHETIC_PG_TEST=1 java -cp <S39-isolated-classes>:<pinned-postgresql-42.7.4.jar> LogicalTargetOracle <new-empty-output-dir> <disposable-loopback-port> <fixture-user> <absolute-restore_driver.py>
```

The local restore copies are test evidence; this is not a production backup tool, remote disaster-recovery or filesystem snapshot qualification. It does not repair missing history by silently reading from native data or replacing original authorities. Source remains the sole current authority. The real S40 must wait for canonical typed domain apply/checkpoint/snapshot and actual pinned RocksDB/OpenRaft state-machine owner (not raw physical AtomicBatch as an invented product apply path), full original source/native and authority graph equivalence, multi-member backup/restore/partition testing, and separately authorized G6/G7/S41. Do not delete old state based on this fixture.
