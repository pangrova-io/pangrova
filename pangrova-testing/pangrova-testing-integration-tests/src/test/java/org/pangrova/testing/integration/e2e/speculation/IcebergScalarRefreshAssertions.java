package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import javax.sql.DataSource;
import java.net.URI;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Match each active mapping to an independent SDK file and the actual immutable MinIO artifact. */
record IcebergScalarRefreshAssertions(DataSource database, URI endpoint, Map<String, Generation> generations) {
    private static final String BUCKET = "fixture-bucket";
    private static final String PREFIX = "warehouse/indexes/";

    private static final List<String> TYPES = List.of("BLOOM_FILTER", "HASH", "BTREE", "BITMAP", "NGRAM_BLOOM_FILTER");

    private record Artifact(String uri, String digest, String version, String snapshot, long rows) {}

    private record Generation(String id, int number, String manifest, Map<String, Artifact> files) {}

    static IcebergScalarRefreshAssertions build(DataSource database, Statement sql, URI endpoint,
            long snapshot, Map<String, Long> files) throws Exception {
        var builder = new IcebergScalarCompactionAssertions(database, sql);
        var original = new HashMap<String, Generation>();
        for (var type : TYPES) {
            if ("NGRAM_BLOOM_FILTER".equals(type)) {
                sql.execute("CREATE INDEX " + name(type) + " ON lake.db.docs (label) USING " + type);
                builder.verifyBuild(name(type), snapshot);
            } else if ("BTREE".equals(type)) {
                var denied = org.junit.jupiter.api.Assertions.assertThrows(SQLException.class,
                        () -> sql.execute("CREATE INDEX " + name(type) + " ON lake.db.docs (id) USING BTREE"));
                assertThat(denied.getMessage()).contains("METADATA-0013", "native MIN_MAX");
                sql.execute("CREATE INDEX " + name(type) + " ON lake.db.docs (id) USING BTREE FORCE");
                builder.verifyBuild(name(type), snapshot);
            } else {
                builder.build(name(type), type, snapshot);
            }
            var generation = published(database, endpoint, snapshot, files, type);
            assertThat(generation).isNotNull();
            assertThat(generation.files()).hasSize(1);
            original.put(type, generation);
        }
        return verified(database, endpoint, original);
    }

    private static String name(String type) {
        return "idx_append_" + type.toLowerCase(java.util.Locale.ROOT);
    }

    IcebergScalarRefreshAssertions verify(Statement sql, long snapshot, Map<String, Long> files, long newest)
            throws Exception {
        var generationsAfter = new HashMap<String, Generation>();
        for (var type : TYPES) {
            var next = await("refreshed " + type + " snapshot " + snapshot).atMost(150, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .until(() -> published(database, endpoint, snapshot, files, type), Objects::nonNull);
            verifyIncrement(generations.get(type), next, snapshot);
            generationsAfter.put(type, next);
        }
        for (long id : new long[]{9, newest, 19}) {
            try (var rows = sql.executeQuery("SELECT id FROM lake.db.docs WHERE id=" + id)) {
                if (id != 19) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isEqualTo(id);
                }
                assertThat(rows.next()).isFalse();
            }
        }
        for (long id : new long[]{7, newest, 19}) {
            try (var rows = sql.executeQuery("SELECT id FROM lake.db.docs WHERE label LIKE '%try-" + id + "%'")) {
                if (id != 19) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isEqualTo(id);
                }
                assertThat(rows.next()).isFalse();
            }
        }
        return verified(database, endpoint, generationsAfter);
    }

    private static void verifyIncrement(Generation initial, Generation refreshed, long snapshot) {
        assertThat(refreshed.id()).isEqualTo(initial.id());
        assertThat(refreshed.number()).isEqualTo(initial.number() + 1);
        assertThat(refreshed.manifest()).isNotEqualTo(initial.manifest());
        assertThat(refreshed.files()).hasSize(initial.files().size() + 1)
                .containsAllEntriesOf(initial.files());
        var delta = new HashMap<>(refreshed.files());
        delta.keySet().removeAll(initial.files().keySet());
        var added = delta.values().iterator().next();
        assertThat(added.snapshot()).isEqualTo(Long.toString(snapshot));
        assertThat(added.uri()).contains("/g" + refreshed.number() + "/");
        LoggerFactory.getLogger(IcebergScalarRefreshAssertions.class).info(
                "Iceberg index={} snapshot={} generation={} prior={} manifest={} reused={} added={}",
                refreshed.id(), snapshot, refreshed.number(), initial.manifest(), refreshed.manifest(),
                initial.files().values().iterator().next().digest(), added.digest());
    }

    private static IcebergScalarRefreshAssertions verified(DataSource db, URI endpoint,
            Map<String, Generation> current) {
        var artifacts = current.values().stream().flatMap(g -> g.files().values().stream()).toList();
        assertThat(current.values()).extracting(Generation::id).doesNotHaveDuplicates();
        assertThat(artifacts).extracting(Artifact::uri).doesNotHaveDuplicates();
        try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
            var versions = objects.listObjectVersions(r -> r.bucket(BUCKET)
                    .prefix(PREFIX).maxKeys(artifacts.size() + 1));
            assertThat(versions.isTruncated()).isFalse();
            assertThat(versions.versions()).hasSize(artifacts.size());
            assertThat(versions.deleteMarkers()).isEmpty();
        }
        return new IcebergScalarRefreshAssertions(db, endpoint, Map.copyOf(current));
    }

    static void awaitColumnStatistics(DataSource db, String queryId, long snapshot, String file, long value) {
        await("SQL " + queryId + " column statistics for accepted snapshot " + snapshot)
                .atMost(150, TimeUnit.SECONDS)
                .untilAsserted(() -> verifyColumnStatistics(db, queryId, snapshot, file, value));
    }

    private static void verifyColumnStatistics(DataSource db, String queryId, long snapshot, String file,
            long value) throws SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT s.snapshot_id, s.min_value, s.max_value, s.row_count, s.null_count
                FROM write_commit_receipts w
                JOIN iceberg_catalog_publications p ON p.fingerprint = w.commit_fingerprint
                JOIN iceberg_catalog_publication_members m ON m.fingerprint = p.fingerprint
                JOIN write_commit_reserved_objects o ON o.reservation = m.reservation
                JOIN file_column_statistics s ON s.tenant_id = w.tenant_id AND s.catalog_name = w.catalog_name
                   AND s.schema_name = 'db' AND s.table_name = 'docs' AND s.data_file_path = o.uri
                WHERE w.query_id = ? AND w.state = 'COMMITTED' AND w.catalog_name = 'lake'
                   AND p.snapshot_id = ? AND o.uri = ? AND o.fingerprint = w.commit_fingerprint
                   AND s.column_name = 'id'
                """)) {
            statement.setString(1, queryId);
            statement.setLong(2, snapshot);
            statement.setString(3, file);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).as("statistics for original committed file %s", file).isTrue();
                assertThat(rows.getString("snapshot_id")).isEqualTo(Long.toString(snapshot));
                assertThat(rows.getString("min_value")).isEqualTo(Long.toString(value));
                assertThat(rows.getString("max_value")).isEqualTo(Long.toString(value));
                assertThat(rows.getLong("row_count")).isOne();
                assertThat(rows.getLong("null_count")).isZero();
                assertThat(rows.next()).as("no other snapshot may adopt this file's statistics").isFalse();
            }
        }
    }

    private static Generation published(DataSource db, URI endpoint, long snapshot, Map<String, Long> files,
            String type) throws SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT d.index_id,d.generation,g.manifest_sha256,g.object_count,g.row_count AS total_rows,
                       m.data_file_path,m.index_file_path,m.checksum,m.index_size_bytes,m.row_count,m.snapshot_token
                FROM index_descriptors d JOIN index_generation_manifests g USING (index_id,generation)
                JOIN index_file_mappings m USING (index_id,generation)
                JOIN index_scalar_snapshot_pins p USING (index_id,generation)
                JOIN iceberg_catalog_publications a ON a.fingerprint=p.iceberg_fingerprint
                WHERE d.index_name=? AND d.index_type=? AND d.catalog_name='lake' AND d.schema_name='db'
                  AND d.table_name='docs' AND d.state='READY' AND g.state='ACTIVE'
                  AND g.source_snapshot=? AND a.snapshot_id=?
                """)) {
            query.setString(1, name(type));
            query.setString(2, type);
            query.setString(3, Long.toString(snapshot));
            query.setLong(4, snapshot);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                var id = rows.getString("index_id");
                int number = rows.getInt("generation");
                var manifest = rows.getString("manifest_sha256");
                assertThat(manifest).matches("[a-f0-9]{64}");
                assertThat(rows.getLong("object_count")).isEqualTo(files.size());
                assertThat(rows.getLong("total_rows")).isEqualTo(files.values().stream().mapToLong(v -> v).sum());
                var artifacts = new HashMap<String, Artifact>();
                try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                        .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                                AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                    do {
                        String data = rows.getString("data_file_path");
                        assertThat(files).containsEntry(data, rows.getLong("row_count"));
                        String uri = rows.getString("index_file_path");
                        assertThat(uri).startsWith("s3://" + BUCKET + "/" + PREFIX);
                        String key = URI.create(uri).getPath().substring(1);
                        assertThat(rows.getLong("index_size_bytes")).isBetween(1L, 1024L * 1024);
                        var blob = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(key).range("bytes=0-1048575"));
                        assertThat(blob.response().versionId()).isNotBlank().isNotEqualTo("null");
                        assertThat(blob.response().contentLength()).isEqualTo(rows.getLong("index_size_bytes"));
                        var digest = Sha256Digests.sha256Hex(blob.asByteArray());
                        assertThat(digest).isEqualTo(rows.getString("checksum"));
                        assertThat(artifacts.put(data, new Artifact(uri, digest, blob.response().versionId(),
                                rows.getString("snapshot_token"), rows.getLong("row_count")))).isNull();
                    } while (rows.next());
                    assertThat(artifacts.keySet()).isEqualTo(files.keySet());
                }
                return new Generation(id, number, manifest, Map.copyOf(artifacts));
            }
        }
    }
}
