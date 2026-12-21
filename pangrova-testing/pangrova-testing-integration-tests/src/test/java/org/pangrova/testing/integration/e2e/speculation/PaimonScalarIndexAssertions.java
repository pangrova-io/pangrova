package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import javax.sql.DataSource;
import java.net.URI;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** An independent SDK file inventory, the retained attempt and the published B-tree must all agree. */
final class PaimonScalarIndexAssertions {
    private PaimonScalarIndexAssertions() {}

    record Artifact(ExactObjectRevision revision, String checksum) {}
    record Publication(String id, int generation, String attempt, String fingerprint, String manifest,
                       Map<String, Artifact> files) {}

    static Map<String, List<Long>> sdkKeys(FileStoreTable table, long snapshot) throws Exception {
        assertThat(table.primaryKeys()).isEmpty();
        assertThat(table.latestSnapshot().orElseThrow().id()).isEqualTo(snapshot);
        assertThat(table.schema().fieldNames().get(0)).isEqualTo("id");
        var files = new HashMap<String, List<Long>>();
        var builder = table.newReadBuilder();
        for (var planned : builder.newScan().plan().splits()) {
            var split = (DataSplit) planned;
            assertThat(split.snapshotId()).isEqualTo(snapshot);
            assertThat(split.isStreaming()).isFalse();
            for (var file : split.dataFiles()) {
                var single = DataSplit.builder().withSnapshot(snapshot).withPartition(split.partition())
                        .withBucket(split.bucket()).withBucketPath(split.bucketPath())
                        .withTotalBuckets(split.totalBuckets()).withDataFiles(List.of(file))
                        .isStreaming(false).rawConvertible(split.rawConvertible()).build();
                var keys = new ArrayList<Long>();
                try (var rows = builder.newRead().createReader(single).toCloseableIterator()) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        assertThat(row.isNullAt(0)).isFalse();
                        keys.add(row.getLong(0));
                    }
                }
                assertThat(file.fileName()).endsWith(".parquet");
                assertThat(file.rowCount()).isEqualTo(keys.size()).isPositive();
                assertThat(file.externalPath()).isEmpty();
                String root = table.location().toString() + "/";
                assertThat(split.bucketPath()).startsWith(root);
                String relative = split.bucketPath().substring(root.length()) + "/" + file.fileName();
                assertThat(files.put(relative, List.copyOf(keys))).isNull();
            }
        }
        assertThat(files).isNotEmpty();
        return Map.copyOf(files);
    }

    static Publication awaitPublication(DataSource db, PaimonRetainedPublication source, ObjectLocation root,
            Map<String, List<Long>> byFile) {
        return await("Paimon B-tree at snapshot " + source.snapshot()).atMost(90, TimeUnit.SECONDS)
                .until(() -> publication(db, source, root, byFile), Objects::nonNull);
    }

    private static Publication publication(DataSource db, PaimonRetainedPublication source, ObjectLocation root,
            Map<String, List<Long>> byFile) throws SQLException {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT d.index_id,d.generation,g.manifest_sha256,g.object_count,g.row_count AS total_rows,
                       p.attempt_owner,a.fingerprint,m.snapshot_token,m.data_file_path,m.index_file_path,
                       m.index_size_bytes,m.row_count,m.checksum,
                       r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.sha256
                FROM index_descriptors d JOIN index_generation_manifests g USING(index_id,generation)
                JOIN index_file_mappings m USING(index_id,generation)
                JOIN index_scalar_snapshot_pins p USING(index_id,generation)
                JOIN paimon_retained_publication_owners o ON o.tenant_id=p.tenant_id
                    AND o.owner_id='paimon-scalar-v1:'||encode(sha256(convert_to(p.index_id||':generation:'||
                        p.generation||':attempt:'||p.attempt_owner,'UTF8')),'hex')
                JOIN paimon_catalog_publications a ON a.fingerprint=o.fingerprint
                    AND a.snapshot_id::text=p.source_snapshot AND a.table_uuid=? AND a.branch='main'
                JOIN scalar_index_object_revisions r ON r.index_id=d.index_id AND r.artifact_path=m.index_file_path
                    AND r.descriptor_ref=d.index_id AND r.tenant_id=d.tenant_id AND r.catalog_name=d.catalog_name
                    AND r.schema_name=d.schema_name AND r.table_name=d.table_name AND r.released_at IS NULL
                    AND r.data_file_path=m.data_file_path AND r.generation=d.generation
                    AND r.attempt_owner=p.attempt_owner
                WHERE d.tenant_id=? AND p.tenant_id=d.tenant_id AND d.catalog_name=? AND d.schema_name=?
                    AND d.table_name=? AND d.index_name='idx_append_id' AND d.index_type='BTREE'
                    AND d.state='READY' AND g.state='ACTIVE' AND g.source_snapshot=p.source_snapshot
                    AND a.reference_revision=? AND a.fingerprint=? AND a.snapshot_id=?
                """)) {
            query.setObject(1, source.root().tableUuid());
            query.setString(2, source.root().tenant());
            query.setString(3, source.root().deployment().catalog());
            query.setString(4, source.root().schema());
            query.setString(5, source.root().table());
            query.setObject(6, source.revision());
            query.setString(7, source.fingerprint());
            query.setLong(8, source.snapshot());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                var index = rows.getString("index_id");
                var manifest = rows.getString("manifest_sha256");
                var attempt = rows.getString("attempt_owner");
                int generation = rows.getInt("generation");
                assertThat(manifest).matches("[a-f0-9]{64}");
                assertThat(rows.getLong("object_count")).isEqualTo(byFile.size());
                assertThat(rows.getLong("total_rows")).isEqualTo(byFile.values().stream().mapToInt(List::size).sum());
                var files = new HashMap<String, Artifact>();
                do {
                    assertThat(rows.getString("attempt_owner")).isEqualTo(attempt);
                    assertThat(rows.getString("manifest_sha256")).isEqualTo(manifest);
                    assertThat(rows.getString("snapshot_token")).isEqualTo(Long.toString(source.snapshot()));
                    var data = rows.getString("data_file_path");
                    assertThat(data).startsWith(source.root().scope().tableRoot() + "/");
                    var name = data.substring(source.root().scope().tableRoot().length() + 1);
                    assertThat(byFile).containsKey(name);
                    assertThat(rows.getLong("row_count")).isEqualTo(byFile.get(name).size());
                    var path = URI.create(rows.getString("index_file_path"));
                    assertThat(rows.getString("provider")).isEqualTo(root.profile().type().name());
                    var revision = new ExactObjectRevision(root.profile().type(), rows.getString("scope_sha256"),
                            rows.getString("object_key"), rows.getString("version_id"), rows.getLong("size_bytes"));
                    root.requireRevisionPath(revision.provider(), revision);
                    assertThat(path.getScheme()).isEqualToIgnoringCase(revision.provider().name());
                    assertThat(path.getAuthority()).isEqualTo(root.profile().bucket());
                    assertThat(path.getRawPath()).isEqualTo("/" + revision.objectKey());
                    assertThat(revision.sizeBytes()).isBetween(1L, 1024L * 1024)
                            .isEqualTo(rows.getLong("index_size_bytes"));
                    var checksum = rows.getString("checksum");
                    assertThat(rows.getString("sha256")).isEqualTo(checksum);
                    assertThat(files.put(name, new Artifact(revision, checksum))).isNull();
                } while (rows.next());
                assertThat(files.keySet()).isEqualTo(byFile.keySet());
                assertThat(files.values()).extracting(Artifact::revision).doesNotHaveDuplicates();
                return new Publication(index, generation, attempt, source.fingerprint(), manifest, Map.copyOf(files));
            }
        }
    }

    static void requirePruning(IndependentLocalProcesses processes, String queryId, Map<String, List<Long>> keys,
            long id) {
        long expected = keys.values().stream().filter(values -> !values.contains(id)).count();
        assertThat(expected).isPositive().isLessThan(keys.size());
        ScalarIndexReadAssertions.requireCounts(processes, queryId, keys.size(), expected);
    }

    static void verifyBtree(Artifact artifact, byte[] bytes, List<Long> keys) {
        assertThat(bytes).hasSize(Math.toIntExact(artifact.revision().sizeBytes()));
        assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(artifact.checksum());
        var serializer = new IndexSerializer(
                TypeSerializerRegistry.fromStrategies(ServiceLoader.load(IndexStrategyProvider.class)), true);
        var tree = (BTreeIndexData) serializer.deserialize(bytes).orElseThrow();
        var stored = tree.leafPages().stream().flatMap(page -> page.keys().stream()).map(Long.class::cast).toList();
        assertThat(stored).containsExactlyElementsOf(keys.stream().sorted().toList());
    }

    static void verifyReleased(DataSource db, Publication publication) {
        await("Paimon scalar attempt release").atMost(90, TimeUnit.SECONDS).until(() -> {
            try (var c = db.getConnection(); var query = c.prepareStatement("""
                    SELECT p.state,o.revoked_at FROM index_scalar_snapshot_pins p
                    JOIN paimon_retained_publication_owners o ON o.tenant_id=p.tenant_id
                        AND o.owner_id='paimon-scalar-v1:'||encode(sha256(convert_to(p.index_id||':generation:'||
                            p.generation||':attempt:'||p.attempt_owner,'UTF8')),'hex')
                    WHERE p.index_id=? AND p.generation=? AND p.attempt_owner=? AND o.fingerprint=?
                    """)) {
                query.setString(1, publication.id());
                query.setInt(2, publication.generation());
                query.setString(3, publication.attempt());
                query.setString(4, publication.fingerprint());
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    boolean released = "RELEASED".equals(rows.getString("state"));
                    if (released) assertThat(rows.getTimestamp("revoked_at")).isNotNull();
                    assertThat(rows.next()).isFalse();
                    return released;
                }
            }
        });
    }
}
