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
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads.Prepared;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;

import javax.sql.DataSource;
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
            OssObjectStoreAccessorProvider stores, Prepared head, Map<String, RetainedIcebergSnapshot.Member> inventory,
            String root, Map<String, List<Long>> expected) throws Exception {
        var db = processes.metadataDataSource();
        var config = head.declaration().properties();
        var options = CatalogStorageRoutingContract.originalOssEncryptionOptions(config);
        assertThat(options).containsEntry("sse-type", "AES256").containsEntry("path-style-access", "true");
        var location = ObjectLocation.forRoot("scalar-index", StorageType.OSS, root,
                config.get("native.storage.oss.endpoint"), config.get("native.storage.oss.region"), Map.of(), options);
        wire.clearRequests();
        Publication initial;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute("CREATE INDEX " + NAME + " ON lake.db.docs (id) USING HASH");
            initial = await("OSS hash publication").atMost(60, TimeUnit.SECONDS)
                    .until(() -> published(db, head, root, expected), Objects::nonNull);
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
            var reopened = published(db, head, root, expected);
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
            assertThat(published(db, head, root, expected)).isNull();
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

    private static Publication published(DataSource db, Prepared head, String root,
            Map<String, List<Long>> expected) throws SQLException {
        var identity = head.parent().identity();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT d.index_id,d.generation,g.manifest_sha256,g.object_count,g.row_count AS total_rows,
                       m.data_file_path,m.index_file_path,m.checksum,m.index_size_bytes,m.row_count,m.snapshot_token,
                       p.iceberg_fingerprint,r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.sha256
                FROM index_descriptors d JOIN index_generation_manifests g USING (index_id,generation)
                JOIN index_file_mappings m USING (index_id,generation)
                JOIN index_scalar_snapshot_pins p USING (index_id,generation)
                JOIN iceberg_catalog_publications a ON a.fingerprint=p.iceberg_fingerprint
                JOIN scalar_index_object_revisions r ON r.index_id=d.index_id AND r.artifact_path=m.index_file_path
                    AND r.descriptor_ref=d.index_id AND r.tenant_id=d.tenant_id AND r.catalog_name=d.catalog_name
                    AND r.schema_name=d.schema_name AND r.table_name=d.table_name AND r.released_at IS NULL
                    AND r.data_file_path=m.data_file_path AND r.generation=d.generation
                    AND r.attempt_owner=p.attempt_owner
                WHERE d.tenant_id=? AND d.index_name=? AND d.index_type='HASH' AND d.catalog_name='lake'
                    AND d.schema_name='db' AND d.table_name='docs' AND d.state='READY' AND g.state='ACTIVE'
                    AND g.source_snapshot=? AND p.source_snapshot=g.source_snapshot AND p.tenant_id=d.tenant_id
                    AND a.snapshot_id=? AND encode(a.membership_sha256,'hex')=?
                """)) {
            query.setString(1, ProcessSecurityAuthority.TENANT);
            query.setString(2, NAME);
            query.setString(3, Long.toString(identity.snapshot()));
            query.setLong(4, identity.snapshot());
            query.setString(5, identity.membershipDigest());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                var index = rows.getString("index_id");
                var manifest = rows.getString("manifest_sha256");
                var fingerprint = rows.getString("iceberg_fingerprint");
                int generation = rows.getInt("generation");
                assertThat(manifest).matches("[a-f0-9]{64}");
                assertThat(fingerprint).matches("[a-f0-9]{64}");
                assertThat(rows.getLong("object_count")).isEqualTo(expected.size());
                assertThat(rows.getLong("total_rows")).isEqualTo(expected.values().stream().mapToInt(List::size).sum());
                var files = new HashMap<String, Artifact>();
                do {
                    assertThat(rows.getString("manifest_sha256")).isEqualTo(manifest);
                    assertThat(rows.getString("iceberg_fingerprint")).isEqualTo(fingerprint);
                    assertThat(rows.getString("snapshot_token")).isEqualTo(Long.toString(identity.snapshot()));
                    String data = rows.getString("data_file_path");
                    assertThat(expected).containsKey(data);
                    assertThat(rows.getLong("row_count")).isEqualTo(expected.get(data).size());
                    assertThat(rows.getString("provider")).isEqualTo("OSS");
                    var revision = new ExactObjectRevision(StorageType.OSS, rows.getString("scope_sha256"),
                            rows.getString("object_key"), rows.getString("version_id"), rows.getLong("size_bytes"));
                    assertThat(rows.getString("index_file_path")).startsWith(root + "/")
                            .isEqualTo("oss://" + BUCKET + "/" + revision.objectKey());
                    assertThat(revision.sizeBytes()).isBetween(1L, 1024L * 1024)
                            .isEqualTo(rows.getLong("index_size_bytes"));
                    var checksum = rows.getString("checksum");
                    assertThat(rows.getString("sha256")).isEqualTo(checksum);
                    assertThat(files.put(data, new Artifact(revision, checksum))).isNull();
                } while (rows.next());
                assertThat(files.keySet()).isEqualTo(expected.keySet());
                assertThat(files.values()).extracting(Artifact::revision).doesNotHaveDuplicates();
                return new Publication(index, generation, manifest, fingerprint, Map.copyOf(files));
            }
        }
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
