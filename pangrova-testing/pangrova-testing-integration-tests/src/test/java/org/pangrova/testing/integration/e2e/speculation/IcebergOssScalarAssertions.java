package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.indexing.api.data.hash.HashIndexData;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Compare each independently decoded hash table with the rows of its original SDK data file. */
final class IcebergOssScalarAssertions {
    private static final String NAME = "idx_oss_id";
    private static final String BUCKET = "fixture-bucket";
    private record Artifact(ExactObjectRevision revision, String checksum) {}
    private record Publication(String id, int generation, String manifest, String fingerprint,
                               Map<String, Artifact> files) {}

    private IcebergOssScalarAssertions() {}

    static void verify(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, ProcessMetaAuthority.IcebergHead head, Map<String, RetainedIcebergSnapshot.Member> inventory,
            String root, Map<String, List<Long>> expected) throws Exception {
        var declaration = processes.sourceDeclaration("lake");
        assertThat(declaration.deployment()).isEqualTo(head.deployment());
        var config = declaration.properties();
        var options = CatalogStorageRoutingContract.originalOssEncryptionOptions(config);
        assertThat(options).containsEntry("sse-type", "AES256").containsEntry("path-style-access", "true");
        var location = ObjectLocation.forRoot("scalar-index", StorageType.OSS, root,
                config.get("native.storage.oss.endpoint"), config.get("native.storage.oss.region"), Map.of(), options);
        wire.clearRequests();
        Publication initial;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute("CREATE INDEX " + NAME + " ON lake.db.docs (id) USING HASH");
            initial = await("OSS hash publication").atMost(60, TimeUnit.SECONDS)
                    .until(() -> published(processes, head, root, expected), Objects::nonNull);
            visible(sql, true);
        }
        var build = List.copyOf(wire.requests());
        for (String path : expected.keySet()) {
            var source = inventory.get(path).revision();
            assertThat(build).anyMatch(request -> "GET".equals(request.method())
                    && request.path().equals("/" + BUCKET + "/" + source.objectKey())
                    && ("versionId=" + source.versionId()).equals(request.query()));
        }
        for (var file : initial.files().values()) {
            var path = "/" + BUCKET + "/" + file.revision().objectKey();
            assertThat(build).filteredOn(request -> "PUT".equals(request.method()) && path.equals(request.path()))
                    .hasSize(1);
        }
        verifyContents(initial, location, stores, wire, expected);
        long originalPid = processes.coordinatorPid();
        processes.restartStageCoordinatorKeepingWorkers(() -> {});
        assertThat(processes.coordinatorPid()).isNotEqualTo(originalPid);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            visible(sql, true);
            var reopened = published(processes, head, root, expected);
            assertThat(reopened).isEqualTo(initial);
            verifyContents(reopened, location, stores, wire, expected);
            var indexes = reopened.files().values().stream().map(Artifact::revision).toList();
            ScalarIndexReadAssertions.replaceIndexHeads(stores, location, indexes);
            var matches = expected.entrySet().stream().filter(entry -> entry.getValue().contains(22L)).toList();
            assertThat(matches).hasSize(1);
            var data = inventory.get(matches.get(0).getKey()).revision();
            ScalarIndexReadAssertions.requireOssRead(processes, sql, wire, indexes, data.objectKey(),
                    data.versionId(), "id", 22L, 22L);
            sql.execute("DROP INDEX " + NAME + " ON lake.db.docs");
            visible(sql, false);
            assertThat(published(processes, head, root, expected)).isNull();
        }
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static void visible(Statement sql, boolean ready) throws SQLException {
        try (var rows = sql.executeQuery("SHOW INDEXES FROM lake.db.docs")) {
            int matches = 0;
            while (rows.next()) {
                if (NAME.equals(rows.getString("index_name")) && !"DROPPED".equals(rows.getString("state"))) {
                    assertThat(rows.getString("state")).isEqualTo("READY");
                    matches++;
                }
            }
            assertThat(matches).isEqualTo(ready ? 1 : 0);
        }
    }

    private static Publication published(IndependentLocalProcesses processes, ProcessMetaAuthority.IcebergHead head,
            String root, Map<String, List<Long>> expected) throws Exception {
        var access = processes.stageAuthority();
        var selected = access.meta().originalOssHash(access.coordinator(), NAME, head);
        if (selected.isEmpty()) return null; // Observed current catalog directory; refusal is an exception, never absence.
        var accepted = selected.orElseThrow();
        var publication = accepted.publication();
        assertThat(accepted.selectedHead()).isEqualTo(head.digest());
        assertThat(publication.epoch()).isPositive();
        assertThat(publication.files()).hasSize(expected.size());
        var files = new HashMap<String, Artifact>();
        long rows = 0;
        for (var mapping : publication.files()) {
            var data = mapping.data();
            assertThat(expected).containsKey(data);
            assertThat(mapping.rows()).isEqualTo(expected.get(data).size());
            rows = Math.addExact(rows, mapping.rows());
            var revision = mapping.original();
            assertThat(revision.provider()).isEqualTo(StorageType.OSS);
            assertThat(mapping.artifact()).startsWith(root + "/").isEqualTo("oss://" + BUCKET + "/" + revision.objectKey());
            assertThat(revision.matchesLocation(mapping.artifact(), revision.sizeBytes())).isTrue();
            assertThat(revision.sizeBytes()).isBetween(1L, 1024L * 1024);
            assertThat(files.put(data, new Artifact(revision, mapping.sha256()))).isNull();
        }
        assertThat(rows).isEqualTo(expected.values().stream().mapToLong(List::size).sum());
        assertThat(files.keySet()).isEqualTo(expected.keySet());
        assertThat(files.values()).extracting(Artifact::revision).doesNotHaveDuplicates();
        return new Publication(publication.index().toString(), publication.generation(), accepted.manifest(),
                accepted.selectedHead(), Map.copyOf(files));
    }

    private static void verifyContents(Publication published, ObjectLocation location,
            OssObjectStoreAccessorProvider stores, OssVersionedObjectFixture wire,
            Map<String, List<Long>> expected) throws Exception {
        var objects = stores.accessor(location.profile());
        var strategies = ServiceLoader.load(IndexStrategyProvider.class).stream().map(ServiceLoader.Provider::get)
                .toList();
        var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(strategies), true);
        var strategy = strategies.stream().filter(value -> value.supportedType() == IndexType.HASH)
                .findFirst().orElseThrow();
        for (var entry : published.files().entrySet()) {
            var artifact = entry.getValue();
            var revision = artifact.revision();
            assertThat(revision.scopeSha256()).isEqualTo(location.revisionScopeSha256());
            int length = Math.toIntExact(revision.sizeBytes());
            assertThat(wire.historicalObject("/" + BUCKET + "/" + revision.objectKey(), revision.versionId()))
                    .contains(new OssVersionedObjectFixture.StoredObject(length, artifact.checksum()));
            try (var in = objects.openRevisionRange(location, revision, 0, length)) {
                var bytes = in.readNBytes(length + 1);
                assertThat(bytes).hasSize(length);
                assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(artifact.checksum());
                var hash = (HashIndexData) serializer.deserialize(bytes).orElseThrow();
                var values = expected.get(entry.getKey());
                assertThat(hash.entryCount()).isEqualTo(values.size());
                for (long id : List.of(11L, 22L, 33L, 44L, 55L)) {
                    assertThat(strategy.evaluate(hash, new EqualTo("id", id)))
                            .isEqualTo(values.contains(id) ? IndexEvalResult.KEEP : IndexEvalResult.SKIP);
                }
            }
        }
    }
}
