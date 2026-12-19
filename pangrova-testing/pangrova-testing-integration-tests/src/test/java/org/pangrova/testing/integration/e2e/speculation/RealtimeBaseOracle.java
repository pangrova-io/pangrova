package org.pangrova.testing.integration.e2e.speculation;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.ByteArrayInputStream;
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
                SELECT w.kind,w.relative_path,w.object_key,w.version_id,w.bytes,w.sha256
                FROM managed_source_publications p
                JOIN managed_realtime_merge_plans m USING(fingerprint)
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_realtime_merge_outputs w USING(fingerprint)
                WHERE p.execution_id=? AND p.catalog_name='events_catalog' AND p.schema_name='default'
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
}
