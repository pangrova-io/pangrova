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
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metastore.client.IndexObservationWire;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.net.URI;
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
    record Publication(String id, int generation, String schema, String table, String source, String physical,
                       String fingerprint, String manifest, Map<String, Artifact> files) {}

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

    static Publication awaitPublication(ProcessPaimonCatalog serving, PaimonRetainedPublication source,
            ObjectLocation root, Map<String, List<Long>> byFile) {
        return await("Paimon B-tree at snapshot " + source.snapshot()).atMost(90, TimeUnit.SECONDS)
                .until(() -> publication(serving, source, root, byFile), Objects::nonNull);
    }

    private static Publication publication(ProcessPaimonCatalog serving, PaimonRetainedPublication source,
            ObjectLocation root, Map<String, List<Long>> byFile) {
        String schema = source.root().schema(), table = source.root().table();
        var directory = serving.indexDirectory(schema, table, "idx_append_id");
        assertThat(directory.tableUuid()).isEqualTo(source.root().tableUuid());
        var rows = directory.rows().stream().filter(row -> row.name().equals("idx_append_id")).toList();
        if (rows.isEmpty()) return null;
        assertThat(rows).hasSize(1);
        var row = rows.get(0);
        if (row.activeRevision().isEmpty() || directory.publication().isEmpty()) return null;
        var publication = directory.publication().orElseThrow();
        assertThat(row.type()).isEqualTo(IndexType.BTREE.getStableId());
        assertThat(row.snapshotId()).isEqualTo(source.snapshot());
        assertThat(publication.id()).isEqualTo(row.id());
        assertThat(publication.generation()).isEqualTo(row.generation());
        assertThat(publication.revision()).isEqualTo(row.activeRevision().orElseThrow());
        assertThat(publication.active()).isTrue();
        assertThat(publication.manifest()).matches("[0-9a-f]{64}");
        assertThat(publication.files()).hasSize(byFile.size());
        assertThat(publication.files().stream().mapToLong(IndexObservationWire.Mapping::rows).sum())
                .isEqualTo(byFile.values().stream().mapToInt(List::size).sum());
        var files = new HashMap<String, Artifact>();
        for (var mapping : publication.files()) {
            assertThat(mapping.snapshot()).isEqualTo(Long.toString(source.snapshot()));
            String data = mapping.data();
            assertThat(data).startsWith(source.root().scope().tableRoot() + "/");
            String name = data.substring(source.root().scope().tableRoot().length() + 1);
            assertThat(byFile).containsKey(name);
            assertThat(mapping.rows()).isEqualTo(byFile.get(name).size());
            assertThat(mapping.original()).as("versioned Meta scalar artifact for %s", name).isPresent();
            var revision = mapping.original().orElseThrow();
            var path = URI.create(mapping.artifact());
            assertThat(revision.provider()).isEqualTo(root.profile().type());
            root.requireRevisionPath(revision.provider(), revision);
            assertThat(path.getScheme()).isEqualToIgnoringCase(revision.provider().name());
            assertThat(path.getAuthority()).isEqualTo(root.profile().bucket());
            assertThat(path.getRawPath()).isEqualTo("/" + revision.objectKey());
            assertThat(revision.sizeBytes()).isBetween(1L, 1024L * 1024)
                    .isEqualTo(mapping.size());
            assertThat(mapping.checksum()).matches("[0-9a-f]{64}");
            assertThat(files.put(name, new Artifact(revision, mapping.checksum()))).isNull();
        }
        assertThat(files.keySet()).isEqualTo(byFile.keySet());
        assertThat(files.values()).extracting(Artifact::revision).doesNotHaveDuplicates();
        return new Publication(row.id().toString(), row.generation(), schema, table, publication.source(),
                publication.physical(), source.fingerprint(), publication.manifest(), Map.copyOf(files));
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

    static void verifyReleased(ProcessPaimonCatalog serving, Publication publication) {
        await("Paimon scalar attempt release").atMost(90, TimeUnit.SECONDS).until(() -> {
            IndexObservationWire.Directory directory;
            IndexObservationWire.Retained retained;
            try {
                directory = serving.indexDirectory(publication.schema(), publication.table(), "idx_append_id");
                retained = serving.indexRetained(publication.schema(), publication.table(),
                        publication.id(), publication.generation());
            } catch (java.io.UncheckedIOException transientlyUnavailable) {
                return false;
            }
            boolean active = directory.rows().stream().anyMatch(row ->
                    row.id().toString().equals(publication.id()) && row.activeRevision().isPresent());
            if (active) return false;
            if (!retained.dropped()) return false;
            assertThat(retained.tableUuid()).isEqualTo(directory.tableUuid());
            assertThat(retained.declaration().id().toString()).isEqualTo(publication.id());
            assertThat(retained.declaration().generation()).isEqualTo(publication.generation());
            assertThat(retained.original().active()).isFalse();
            var expectedRevisions = publication.files().values().stream().map(Artifact::revision).toList();
            var expectedChecksums = publication.files().values().stream().map(Artifact::checksum).toList();
            var retainedRevisions = retained.original().files().stream()
                    .map(mapping -> mapping.original().orElseThrow()).toList();
            var retainedChecksums = retained.original().files().stream()
                    .map(IndexObservationWire.Mapping::checksum).toList();
            assertThat(retainedRevisions).containsExactlyInAnyOrderElementsOf(expectedRevisions);
            assertThat(retainedChecksums).containsExactlyInAnyOrderElementsOf(expectedChecksums);
            return true;
        });
    }
}
