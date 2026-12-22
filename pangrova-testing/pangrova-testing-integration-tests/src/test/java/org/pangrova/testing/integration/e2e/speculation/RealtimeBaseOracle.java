package org.pangrova.testing.integration.e2e.speculation;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Reopens only the immutable v3 base with the official SDK, without consulting the live shard. */
final class RealtimeBaseOracle {
    private static final String BUCKET = "fixture-bucket";
    private static final int VERSION = 3;

    private RealtimeBaseOracle() {}

    static void verify(S3Client s3, DataSource db, Path directory, String executionId, String eventId,
            String shard) throws Exception {
        var root = Files.createDirectory(directory.resolve("merged-base"));
        var hashes = copyVerifiedOutputs(s3, db, root, executionId);
        try (var allocator = new RootAllocator(32L << 20);
                var dataset = Dataset.open(allocator, root.toString(),
                        new ReadOptions.Builder().setVersion(VERSION).build());
                var scan = dataset.newScan(new ScanOptions.Builder().columns(RealtimeCdcEventSchema.names())
                        .withRowId(true).batchSize(1).build());
                var batches = scan.scanBatches()) {
            assertThat(dataset.version()).isEqualTo(VERSION);
            assertThat(dataset.countRows()).isOne();
            assertThat(batches.loadNextBatch()).isTrue();
            var event = batches.getVectorSchemaRoot();
            assertThat(event.getRowCount()).isOne();
            assertThat(event.getVector("_rowid").getObject(0)).isEqualTo(0L);
            assertThat(event.getVector("event_id").getObject(0).toString()).isEqualTo(eventId);
            assertThat(event.getVector("source_table").getObject(0).toString()).isEqualTo("orders");
            assertThat(event.getVector("topic").getObject(0).toString()).isEqualTo("observed-events");
            assertThat(event.getVector("partition").getObject(0)).isEqualTo(0);
            assertThat(event.getVector("offset").getObject(0)).isEqualTo(0L);
            assertThat(event.getVector("decode_ordinal").getObject(0)).isEqualTo(0);
            assertThat(event.getVector("operation").getObject(0).toString()).isEqualTo("INSERT");
            assertThat(event.getVector("before_image").isNull(0)).isTrue();
            var after = (byte[]) event.getVector("after_image").getObject(0);
            try (var image = new ArrowStreamReader(new ByteArrayInputStream(after), allocator)) {
                assertThat(image.loadNextBatch()).isTrue();
                var row = image.getVectorSchemaRoot();
                assertThat(row.getRowCount()).isOne();
                assertThat(row.getVector("id").getObject(0)).isEqualTo(42L);
                assertThat(row.getVector("payload").getObject(0).toString()).isEqualTo("original event");
                assertThat(image.loadNextBatch()).isFalse();
            }
            assertThat(batches.loadNextBatch()).isFalse();
        }
        verifyTransaction(root, shard);
        org.slf4j.LoggerFactory.getLogger(RealtimeBaseOracle.class)
                .info("event=realtime_base_verified transactionSdk=15.0.0 version={} rows=1"
                                + " execution={} shard={} manifest={} transaction={} data={}",
                        VERSION, executionId, shard, hashes.get("MANIFEST"),
                        hashes.get("TRANSACTION"), hashes.get("DATA"));
    }

    // The Java 0.39 reader predates Lance 15's Update compaction marker wire format.
    private static void verifyTransaction(Path root, String shard) throws Exception {
        var python = System.getProperty("pangrova.e2e.lance.python", "python3");
        var report = root.resolveSibling("merge-transaction.log");
        var process = new ProcessBuilder(python, "-I", "-c", """
                import lance, sys, uuid
                from pathlib import Path
                assert lance.__version__ == "15.0.0"
                root = Path(sys.argv[1])
                ds = lance.dataset(str(root), version=3)
                tx = ds.read_transaction(3)
                assert tx.read_version == 2
                assert (root / "_transactions" / f"2-{tx.uuid}.txn").is_file()
                op = tx.operation
                assert isinstance(op, lance.LanceOperation.Update)
                assert not op.removed_fragment_ids and not op.updated_fragments
                fragment, = op.new_fragments
                assert fragment.physical_rows == 1 and fragment.deletion_file is None
                data, = fragment.files
                assert (root / "data" / data.path).is_file()
                marker, = op.compacted_sstables
                assert uuid.UUID(marker.shard_id) == uuid.UUID(sys.argv[2])
                assert op.mem_wal_dir_id and op.mem_wal_dir_id == ds.mem_wal_index_details()["dir_id"]
                """, root.toString(), shard).redirectErrorStream(true).redirectOutput(report.toFile()).start();
        try {
            assertThat(process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).as("%s", Files.readString(report)).isZero();
        } finally {
            if (process.isAlive()) process.destroyForcibly().waitFor();
        }
    }

    private static Map<String, String> copyVerifiedOutputs(S3Client s3, DataSource db, Path root, String executionId)
            throws Exception {
        var hashes = new HashMap<String, String>();
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT w.kind,w.relative_path,w.object_key,w.version_id,w.bytes,w.sha256,w.scope_sha256,
                       a.request_bytes,a.response_bytes,a.worker_id,a.worker_sha256
                FROM managed_source_publications p
                JOIN managed_realtime_merge_plans m USING(fingerprint)
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_realtime_merge_outputs w USING(fingerprint)
                JOIN managed_realtime_merge_calls a USING(fingerprint)
                JOIN managed_source_prepare_invocations i ON i.invocation_id=a.invocation_id
                  AND i.fingerprint=a.fingerprint AND i.execution_id=p.execution_id
                  AND i.state='DRAINED' AND i.request_sha256=sha256(a.request_bytes)
                  AND i.response_sha256=sha256(a.response_bytes)
                WHERE a.phase=2 AND p.execution_id=? AND p.catalog_name='events_catalog' AND p.schema_name='default'
                  AND p.table_name='orders' AND p.state='ACCEPTED' AND p.naming_scheme='V2'
                  AND p.base_version=2 AND p.published_version=? AND p.row_count=1 AND s.data_count=1
                  AND w.state='VERIFIED' AND w.provider='S3' AND w.scope_sha256=p.exact_revision_scope_sha256
                  AND p.dataset_uri||'/'||w.relative_path='s3://fixture-bucket/'||w.object_key
                  AND CASE w.kind
                      WHEN 'MANIFEST' THEN w.relative_path=p.manifest_relative_path
                        AND w.sha256=encode(p.manifest_sha256,'hex')
                      WHEN 'TRANSACTION' THEN w.relative_path='_transactions/2-'||m.transaction_uuid::text||'.txn'
                      WHEN 'DATA' THEN EXISTS (
                          SELECT 1 FROM managed_source_exact_closure_members c
                          WHERE c.fingerprint=w.fingerprint AND c.relative_path=w.relative_path
                            AND c.receipt_fingerprint=w.fingerprint)
                      END
                """)) {
            statement.setString(1, executionId);
            statement.setLong(2, VERSION);
            try (var outputs = statement.executeQuery()) {
                while (outputs.next()) {
                    String kind = outputs.getString("kind");
                    String relative = outputs.getString("relative_path");
                    AcceptedSourceSnapshot.requireRelativePath(relative);
                    String key = outputs.getString("object_key");
                    String version = outputs.getString("version_id");
                    assertThat(version).isNotBlank().isNotEqualTo("null");
                    int size = outputs.getInt("bytes");
                    assertThat(size).isBetween(1, 8 << 20);
                    if ("DATA".equals(kind)) {
                        var command = RealtimeMergeAuthority.Command.retained(outputs.getBytes("request_bytes"));
                        assertThat(command.writing()).isTrue();
                        assertThat(command.executionId()).isEqualTo(executionId);
                        assertThat(command.workerId()).isEqualTo(outputs.getString("worker_id"));
                        assertThat(command.workerDigest()).containsExactly(outputs.getBytes("worker_sha256"));
                        var reply = command.retainedReply(outputs.getBytes("response_bytes"));
                        assertThat(reply.acknowledgedRevision()).isEqualTo(new ExactObjectRevision(
                                StorageType.S3, outputs.getString("scope_sha256"), key, version, size));
                    }
                    try (var object = s3.getObject(r -> r.bucket(BUCKET).key(key).versionId(version))) {
                        assertThat(object.response().versionId()).isEqualTo(version);
                        var bytes = object.readNBytes(size + 1);
                        assertThat(bytes).hasSize(size);
                        String digest = Sha256Digests.sha256Hex(bytes);
                        assertThat(digest).isEqualTo(outputs.getString("sha256"));
                        assertThat(hashes.put(kind, digest)).isNull();
                        String local = kind.equals("MANIFEST")
                                ? PublishedLanceSchemaOracle.sdkManifestPath(VERSION) : relative;
                        var destination = root.resolve(local);
                        Files.createDirectories(destination.getParent());
                        Files.write(destination, bytes, StandardOpenOption.CREATE_NEW);
                    }
                }
            }
        }
        assertThat(hashes).containsOnlyKeys("MANIFEST", "TRANSACTION", "DATA");
        return hashes;
    }

    /** Inspect the staged Arrow body at the original provider version independently of the progress query. */
    static long stagedBytes(S3Client s3, DataSource db, String execution) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT object_key,object_version,bytes FROM write_commit_reserved_objects
                WHERE execution_id=? AND state='VERIFIED' AND realtime_event_terminal IS NOT NULL
                """)) {
            query.setString(1, execution);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                String key = row.getString(1);
                String version = row.getString(2);
                var object = s3.headObject(r -> r.bucket(BUCKET).key(key).versionId(version));
                assertThat(object.versionId()).isEqualTo(version);
                assertThat(object.contentLength()).isPositive().isEqualTo(row.getLong(3));
                assertThat(row.next()).isFalse();
                return object.contentLength();
            }
        }
    }

    /** Make every current key unusable. Reopening the accepted version now requires its exact provider receipts. */
    static void replaceMergedHeads(S3Client s3, DataSource db, String execution) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT w.kind,w.object_key,w.version_id
                FROM managed_realtime_merge_outputs w
                JOIN managed_source_publications p USING(fingerprint)
                WHERE p.execution_id=? AND p.published_version=3 AND p.state='ACCEPTED' AND w.state='VERIFIED'
                """)) {
            query.setString(1, execution);
            var replaced = new java.util.ArrayList<String>();
            try (var row = query.executeQuery()) {
                while (row.next()) {
                    var key = row.getString("object_key");
                    var version = row.getString("version_id");
                    assertThat(s3.headObject(r -> r.bucket(BUCKET).key(key)).versionId()).isEqualTo(version);
                    var newer = s3.putObject(r -> r.bucket(BUCKET).key(key),
                            software.amazon.awssdk.core.sync.RequestBody.fromString("outside accepted generation"));
                    assertThat(newer.versionId()).isNotBlank().isNotEqualTo(version);
                    assertThat(s3.headObject(r -> r.bucket(BUCKET).key(key)).versionId()).isEqualTo(newer.versionId());
                    assertThat(s3.headObject(r -> r.bucket(BUCKET).key(key).versionId(version))
                            .objectLockRetainUntilDate()).isAfter(java.time.Instant.now());
                    replaced.add(row.getString("kind"));
                }
            }
            assertThat(replaced).containsExactlyInAnyOrder("MANIFEST", "TRANSACTION", "DATA");
        }
    }

    record MergedBatch(String execution, String fingerprint, String eventId, long version, long writerEpoch) {}

    /** The first new batch on v3 consumes Kafka offset one, with no v2 predecessor in this generation. */
    static MergedBatch verifyMergedBatch(IndependentLocalProcesses processes,
            IndependentRealtimeEventE2ETest.Receipt original, String mergeExecution) throws Exception {
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT r.query_id,r.commit_fingerprint,r.cdc_source_provider,r.cdc_source_incarnation,
                               o.committed_offset,s.realtime_event_terminal->>'shardId' AS shard,
                               s.realtime_event_terminal->>'shardVersion' AS version,
                               s.realtime_event_terminal->>'writerEpoch' AS epoch
                        FROM write_commit_receipts r
                        JOIN managed_source_publications p ON p.fingerprint=r.realtime_merge_base
                        JOIN managed_realtime_merge_plans m ON m.fingerprint=p.fingerprint
                        JOIN write_commit_receipts first ON first.commit_fingerprint=m.commit_fingerprint
                        JOIN write_commit_reserved_objects s ON s.execution_id=r.query_id
                        JOIN ingestion_stream_offsets o ON o.stream_name=r.cdc_stream_id
                        WHERE p.execution_id=? AND p.state='ACCEPTED' AND p.published_version=3 AND p.base_version=2
                          AND first.query_id=? AND first.commit_fingerprint=? AND first.state='COMMITTED'
                          AND first.realtime_merge_base=p.inherited_membership AND first.base_snapshot_id=2
                          AND first.cdc_commit_ordinal<r.cdc_commit_ordinal AND first.tenant_id=r.tenant_id
                          AND first.cdc_stream_id=r.cdc_stream_id AND first.cdc_source_epoch=r.cdc_source_epoch
                          AND first.cdc_source_provider=r.cdc_source_provider
                          AND first.cdc_source_incarnation=r.cdc_source_incarnation
                          AND r.state='COMMITTED' AND r.write_mode='CDC_EVENT_APPEND' AND r.base_snapshot_id=3
                          AND r.cdc_stream_id='orders_stream' AND r.realtime_merge_predecessor IS NULL
                          AND r.realtime_pending_base IS NULL AND r.realtime_merge_rows=1
                          AND r.realtime_merge_stages=1 AND r.realtime_merge_bytes=s.bytes
                          AND o.topic=? AND o.partition_id=0 AND jsonb_array_length(r.cdc_offset_ranges)=1
                          AND r.cdc_offset_ranges->0->>'topic'=o.topic AND r.cdc_offset_ranges->0->>'partition'='0'
                          AND r.cdc_offset_ranges->0->>'startOffset'='1' AND r.cdc_offset_ranges->0->>'endOffset'='2'
                          AND s.state='VERIFIED' AND s.realtime_event_terminal->>'baseVersion'='3'
                          AND s.realtime_event_terminal->>'commitFingerprint'=r.commit_fingerprint
                          AND s.realtime_event_terminal->>'matchedRows'='1'
                        """)) {
            query.setString(1, mergeExecution);
            query.setString(2, original.execution());
            query.setString(3, original.fingerprint());
            query.setString(4, IndependentRealtimeEventE2ETest.TOPIC);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("committed_offset")).isEqualTo(2);
                assertThat(row.getString("shard")).isEqualTo(original.shard());
                var digest = IndependentRealtimeEventE2ETest.partitionDigest("pangrova.realtime-event.v1",
                        row.getString("cdc_source_provider"),
                        row.getString("cdc_source_incarnation"));
                var position = ByteBuffer.allocate(Long.BYTES + Integer.BYTES).putLong(1L).putInt(0).array();
                var result = new MergedBatch(row.getString("query_id"), row.getString("commit_fingerprint"),
                        HexFormat.of().formatHex(digest.digest(position)),
                        row.getLong("version"), row.getLong("epoch"));
                assertThat(result.version()).isPositive();
                assertThat(result.writerEpoch()).isPositive();
                assertThat(row.next()).isFalse();
                return result;
            }
        }
    }

    /** Reopen the already pinned v3 page and compare every retained provider version with the original rows. */
    static void verifyMergedPage(IndependentLocalProcesses processes, MergedBatch batch) throws Exception {
        var db = processes.metadataDataSource();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT p.catalog_name,p.catalog_incarnation,p.catalog_revision,p.tenant_id,p.fingerprint,
                       p.manifest_sha256,p.schema_sha256,h.owner_namespace,h.owner_generation,h.owner_attempt,
                       r.cdc_stream_id,r.cdc_source_epoch,r.cdc_source_provider,r.cdc_source_incarnation,
                       s.object_version,tx.version_id AS transaction_version,d.version_id AS data_version,
                       m.version_id AS manifest_version
                FROM write_commit_receipts r
                JOIN managed_source_publications p ON p.fingerprint=r.realtime_merge_base
                JOIN managed_source_retained_snapshot_pins h ON h.fingerprint=p.fingerprint
                    AND h.tenant_id=p.tenant_id AND h.released_at IS NULL AND h.published_version=3
                JOIN write_commit_reserved_objects s ON s.execution_id=r.query_id AND s.realtime_event_slot IS NOT NULL
                JOIN managed_realtime_merge_outputs tx ON tx.fingerprint=p.fingerprint AND tx.kind='TRANSACTION'
                JOIN managed_realtime_merge_outputs d ON d.fingerprint=p.fingerprint AND d.kind='DATA'
                JOIN managed_realtime_merge_outputs m ON m.fingerprint=p.fingerprint AND m.kind='MANIFEST'
                WHERE r.query_id=? AND r.commit_fingerprint=? AND r.state='COMMITTED' AND r.base_snapshot_id=3
                  AND h.owner_namespace LIKE 'training-dataset:%' AND p.state='ACCEPTED'
                  AND tx.state='VERIFIED' AND d.state='VERIFIED' AND m.state='VERIFIED'
                """)) {
            query.setString(1, batch.execution());
            query.setString(2, batch.fingerprint());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                var deployment = new SourceCatalogDeployment(row.getString("catalog_name"),
                        row.getString("catalog_incarnation"), row.getLong("catalog_revision"));
                var key = new SourceTableKey(row.getString("tenant_id"), new SchemaTableName("default", "orders"));
                var pin = new SnapshotPinOwner(row.getString("owner_namespace"), row.getInt("owner_generation"),
                        row.getString("owner_attempt")).requireTrainingDataset();
                var catalog = new JdbcManagedSourceCatalog(db, deployment,
                        ignored -> { throw new AssertionError("History read requested a mutation lease"); },
                        new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(),
                        new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()));
                var identity = new SourceRetentionIdentity(3, row.getString("fingerprint"),
                        HexFormat.of().formatHex(row.getBytes("manifest_sha256")),
                        HexFormat.of().formatHex(row.getBytes("schema_sha256")));
                var snapshot = catalog.validateRetainedSnapshot(key, identity, pin);
                var base = catalog.reopenRealtimeMergedBase(snapshot.table()).orElseThrow().reference();
                assertThat(SourceRetentionIdentity.from(base)).isEqualTo(identity);
                assertThat(catalog.acceptedExactClosure(base).orElseThrow().manifest().revision().versionId())
                        .isEqualTo(row.getString("manifest_version"));
                var retained = new RealtimeEventHistoryAuthority.Selection(key, base, pin, batch.fingerprint(),
                        row.getString("cdc_stream_id"), row.getString("cdc_source_epoch"),
                        new CdcSourceIncarnation(row.getString("cdc_source_provider"),
                                row.getString("cdc_source_incarnation")));
                var page = catalog.readRetainedEventStagePage(retained, "", 1);
                page.requireSelection(retained, "", 1, NativeDatasetReadReceiptPort.ReadPlanningLimits.standard());
                assertThat(page.nextStageSha256()).isEmpty();
                assertThat(page.transaction().revision().versionId()).isEqualTo(row.getString("transaction_version"));
                assertThat(page.data()).hasSize(1);
                assertThat(page.data().get(0).revision().versionId()).isEqualTo(row.getString("data_version"));
                assertThat(page.stages()).hasSize(1);
                var stage = page.stages().get(0);
                assertThat(stage.original().versionId()).isEqualTo(row.getString("object_version"));
                assertThat(stage.firstOffset()).isEqualTo(1);
                assertThat(stage.lastOffsetExclusive()).isEqualTo(2);
                assertThat(stage.shardVersion()).isEqualTo(batch.version());
                assertThat(stage.writerEpoch()).isEqualTo(batch.writerEpoch());
                assertThat(row.next()).isFalse();
            }
        }
    }
}
