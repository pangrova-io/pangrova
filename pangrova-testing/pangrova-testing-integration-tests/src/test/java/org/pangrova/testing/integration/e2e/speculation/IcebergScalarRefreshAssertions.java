package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Conversions;
import org.pangrova.common.crypto.Sha256Digests;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ObjectVersion;

import java.net.URI;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Match each Meta-published scalar mapping to an independently opened immutable MinIO artifact and source SDK file. */
record IcebergScalarRefreshAssertions(IndependentLocalProcesses processes, URI endpoint,
        Map<String, Generation> generations) {
    private static final String BUCKET = "fixture-bucket";
    private static final String PREFIX = "warehouse/indexes/";
    private static final List<String> TYPES = List.of("BLOOM_FILTER", "HASH", "BTREE", "BITMAP", "NGRAM_BLOOM_FILTER");

    private record Artifact(String uri, String digest, String version, String snapshot, long rows) {}

    private record Generation(String id, int number, String publication, Map<String, Artifact> files) {}

    static IcebergScalarRefreshAssertions build(IndependentLocalProcesses processes, Statement sql, URI endpoint,
            long snapshot, Map<String, Long> files) throws Exception {
        var builder = new IcebergScalarCompactionAssertions(processes, sql);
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
            var publication = builder.published(name(type), snapshot);
            assertThat(publication).isNotNull();
            builder.requireCompleteCoverage(publication, files.size());
            var generation = published(processes, endpoint, snapshot, files, type, publication);
            assertThat(generation).isNotNull();
            assertThat(generation.files()).hasSize(1);
            original.put(type, generation);
        }
        return verified(processes, endpoint, original);
    }

    private static String name(String type) {
        return "idx_append_" + type.toLowerCase(java.util.Locale.ROOT);
    }

    IcebergScalarRefreshAssertions verify(Statement sql, long snapshot, Map<String, Long> files, long newest)
            throws Exception {
        var builder = new IcebergScalarCompactionAssertions(processes, sql);
        var generationsAfter = new HashMap<String, Generation>();
        for (var type : TYPES) {
            var next = await("refreshed " + type + " snapshot " + snapshot).atMost(150, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .until(() -> observed(builder, endpoint, snapshot, files, type), Objects::nonNull);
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
        return verified(processes, endpoint, generationsAfter);
    }

    private static Generation observed(IcebergScalarCompactionAssertions builder, URI endpoint, long snapshot,
            Map<String, Long> files, String type) throws Exception {
        var publication = builder.published(name(type), snapshot);
        if (publication == null) return null;
        builder.requireCompleteCoverage(publication, files.size());
        return published(builder.processes(), endpoint, snapshot, files, type, publication);
    }

    private static void verifyIncrement(Generation initial, Generation refreshed, long snapshot) {
        assertThat(refreshed.id()).isEqualTo(initial.id());
        assertThat(refreshed.number()).isEqualTo(initial.number() + 1);
        assertThat(refreshed.publication()).isNotEqualTo(initial.publication());
        assertThat(refreshed.files()).hasSize(initial.files().size() + 1)
                .containsAllEntriesOf(initial.files());
        var delta = new HashMap<>(refreshed.files());
        delta.keySet().removeAll(initial.files().keySet());
        var added = delta.values().iterator().next();
        assertThat(added.snapshot()).isEqualTo(Long.toString(snapshot));
        assertThat(added.uri()).contains("/g" + refreshed.number() + "/");
        LoggerFactory.getLogger(IcebergScalarRefreshAssertions.class).info(
                "Iceberg index={} snapshot={} generation={} publication={} previous={} reused={} added={}",
                refreshed.id(), snapshot, refreshed.number(), refreshed.publication(), initial.publication(),
                initial.files().values().iterator().next().digest(), added.digest());
    }

    private static IcebergScalarRefreshAssertions verified(IndependentLocalProcesses processes, URI endpoint,
            Map<String, Generation> current) {
        var artifacts = current.values().stream().flatMap(g -> g.files().values().stream()).toList();
        assertThat(current.values()).extracting(Generation::id).doesNotHaveDuplicates();
        assertThat(artifacts).extracting(Artifact::uri).doesNotHaveDuplicates();
        try (var objects = s3(endpoint)) {
            var versions = objects.listObjectVersions(r -> r.bucket(BUCKET)
                    .prefix(PREFIX).maxKeys(artifacts.size() + 1));
            assertThat(versions.isTruncated()).isFalse();
            assertThat(versions.versions()).hasSize(artifacts.size());
            assertThat(versions.deleteMarkers()).isEmpty();
        }
        return new IcebergScalarRefreshAssertions(processes, endpoint, Map.copyOf(current));
    }

    static void awaitColumnStatistics(IndependentLocalProcesses processes, URI endpoint, String queryId,
            ProcessMetaAuthority.IcebergHead head, String file, long value) {
        await("SQL " + queryId + " column statistics for accepted snapshot " + head.snapshot())
                .atMost(150, TimeUnit.SECONDS)
                .untilAsserted(() -> verifyColumnStatistics(processes, endpoint, queryId, head, file, value));
    }

    private static void verifyColumnStatistics(IndependentLocalProcesses processes, URI endpoint, String queryId,
            ProcessMetaAuthority.IcebergHead head, String file, long value) throws Exception {
        assertThat(processes.history(queryId).admission().queryId()).isEqualTo(queryId);
        var exact = new HashMap<String, byte[]>();
        try (var objects = s3(endpoint)) {
            var receipts = new ArrayList<>(head.members());
            receipts.add(head.metadata());
            for (var receipt : receipts) {
                var revision = receipt.revision();
                var stored = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(revision.objectKey())
                        .versionId(revision.versionId()));
                assertThat(stored.response().versionId()).isEqualTo(revision.versionId());
                byte[] bytes = stored.asByteArray();
                assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(receipt.sha256());
                exact.put(receipt.uri(), bytes);
            }
            try (var io = new ExactThenS3FileIO(exact, objects)) {
                var metadata = TableMetadataParser.read(io, head.metadata().uri());
                var snapshot = metadata.snapshot(head.snapshot());
                assertThat(snapshot).as("accepted snapshot %s", head.snapshot()).isNotNull();
                assertThat(metadata.uuid()).isEqualTo(head.table());
                var table = new BaseTable(new StaticTableOperations(metadata, io), "lake.db.docs");
                var field = metadata.schema().findField("id");
                assertThat(field).isNotNull();
                DataFile selected = null;
                try (var tasks = table.newScan().useSnapshot(head.snapshot()).includeColumnStats().planFiles()) {
                    for (var task : tasks) {
                        if (file.equals(task.file().location())) {
                            assertThat(selected).as("one exact source file in snapshot").isNull();
                            selected = task.file();
                            assertThat(task.deletes()).isEmpty();
                        }
                    }
                }
                assertThat(selected).as("statistics for original committed file %s", file).isNotNull();
                assertThat(selected.recordCount()).isOne();
                assertThat(selected.nullValueCounts()).containsEntry(field.fieldId(), 0L);
                assertThat(selected.lowerBounds()).containsKey(field.fieldId());
                assertThat(selected.upperBounds()).containsKey(field.fieldId());
                assertThat((Long) Conversions.fromByteBuffer(field.type(), selected.lowerBounds().get(field.fieldId())))
                        .isEqualTo(value);
                assertThat((Long) Conversions.fromByteBuffer(field.type(), selected.upperBounds().get(field.fieldId())))
                        .isEqualTo(value);
                // The statistics belong to this accepted append, not to the selected file's parent snapshot.
                if (snapshot.parentId() != null) {
                    try (var parent = table.newScan().useSnapshot(snapshot.parentId()).includeColumnStats().planFiles()) {
                        for (var task : parent) {
                            assertThat(task.file().location())
                                    .as("original file is absent from the accepted parent snapshot")
                                    .isNotEqualTo(file);
                        }
                    }
                }
            }
        }
    }

    private static Generation published(IndependentLocalProcesses processes, URI endpoint, long snapshot,
            Map<String, Long> files, String type, IcebergScalarCompactionAssertions.Publication publication)
            throws Exception {
        try (var objects = s3(endpoint)) {
            var versions = objects.listObjectVersions(r -> r.bucket(BUCKET)
                    .prefix(PREFIX + "v3/lake/db/docs/" + publication.indexId() + "/").maxKeys(4096));
            assertThat(versions.isTruncated()).as("bounded index artifact version history").isFalse();
            assertThat(versions.deleteMarkers()).isEmpty();
            var artifacts = new HashMap<String, Artifact>();
            for (var data : files.keySet()) {
                String suffix = "/" + Sha256Digests.sha256Hex(data).substring(0, 32) + ".idx";
                var selected = versions.versions().stream()
                        .filter(v -> v.key().endsWith(suffix))
                        .map(v -> new IndexedVersion(v, generation(v.key(), publication.indexId())))
                        .filter(v -> v.generation() >= 0 && v.generation() <= publication.generation())
                        .max(java.util.Comparator.comparingInt(IndexedVersion::generation))
                        .orElseThrow(() -> new AssertionError("No Meta published scalar artifact for " + data));
                assertThat(selected.version().versionId()).isNotBlank().isNotEqualTo("null");
                var stored = objects.getObjectAsBytes(r -> r.bucket(BUCKET).key(selected.version().key())
                        .versionId(selected.version().versionId()));
                assertThat(stored.response().versionId()).isEqualTo(selected.version().versionId());
                byte[] body = stored.asByteArray();
                assertThat(body.length).isBetween(1, 1024 * 1024);
                var uri = "s3://" + BUCKET + "/" + selected.version().key();
                assertThat(uri).startsWith("s3://" + BUCKET + "/" + PREFIX);
                var artifact = new Artifact(uri, Sha256Digests.sha256Hex(body), selected.version().versionId(),
                        Long.toString(snapshot), files.get(data));
                assertThat(artifacts.put(data, artifact)).isNull();
            }
            assertThat(artifacts.keySet()).isEqualTo(files.keySet());
            assertThat(publication.objects()).isEqualTo(files.size());
            return new Generation(publication.indexId(), publication.generation(), publication.fingerprint(),
                    Map.copyOf(artifacts));
        }
    }

    private record IndexedVersion(ObjectVersion version, int generation) {}

    private static int generation(String key, String indexId) {
        var prefix = PREFIX + "v3/lake/db/docs/" + indexId + "/g";
        if (!key.startsWith(prefix)) return -1;
        int end = key.indexOf('/', prefix.length());
        if (end < 0) return -1;
        try {
            return Integer.parseInt(key.substring(prefix.length(), end));
        } catch (NumberFormatException invalid) {
            return -1;
        }
    }

    private static S3Client s3(URI endpoint) {
        return S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("minioadmin", "minioadmin"))).build();
    }

    /** Exact versioned member bytes first; immutable historical SDK metadata is read by its unique key. */
    private static final class ExactThenS3FileIO implements FileIO {
        private final Map<String, byte[]> exact = new HashMap<>();
        private final S3Client objects;
        private boolean closed;

        ExactThenS3FileIO(Map<String, byte[]> exact, S3Client objects) {
            this.exact.putAll(exact);
            this.objects = objects;
        }

        @Override public InputFile newInputFile(String location) {
            if (closed) throw new IllegalStateException("Snapshot view is closed");
            byte[] bytes = exact.get(location);
            if (bytes == null) {
                var uri = URI.create(location);
                if (!"s3".equals(uri.getScheme())) throw new NotFoundException("Snapshot did not contain %s", location);
                try {
                    bytes = objects.getObjectAsBytes(r -> r.bucket(uri.getHost())
                            .key(uri.getPath().substring(1))).asByteArray();
                } catch (RuntimeException missing) {
                    throw new NotFoundException("Snapshot did not contain %s", location);
                }
            }
            return new InMemoryInputFile(location, bytes);
        }

        @Override public OutputFile newOutputFile(String location) {
            throw new UnsupportedOperationException("Readback does not write SDK files");
        }

        @Override public void deleteFile(String location) {
            throw new UnsupportedOperationException("Readback does not delete SDK files");
        }

        @Override public void close() {
            exact.clear();
            closed = true;
        }
    }
}
