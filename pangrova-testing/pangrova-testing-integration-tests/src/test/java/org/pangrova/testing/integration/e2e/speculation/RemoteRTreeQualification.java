package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergRetainedSnapshots;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;

import javax.sql.DataSource;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Both actual remote providers use the same exact retained scalar artifact route. */
final class RemoteRTreeQualification {
    private static final String TABLE = "lake.db.docs";
    private static final String INDEX = "idx_rtree_original";
    private static final String QUERY = "SELECT id FROM " + TABLE
            + " WHERE x BETWEEN -0.5 AND 0.0 AND y BETWEEN 0.0 AND 0.5";

    private RemoteRTreeQualification() {}

    @FunctionalInterface
    interface ReplaceHeads {
        void replace(List<ExactObjectRevision> revisions) throws Exception;
    }

    static void verify(IndependentLocalProcesses processes, StorageType provider, ReplaceHeads replace,
            OssVersionedObjectFixture wire) throws Exception {
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake")
                .orElseThrow().sourceDeclaration();
        var reads = new JdbcIcebergOriginalWriteReads(db);
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT, x DOUBLE, y DOUBLE) WITH ('format-version'='2')",
                ResultProtocol.GRPC_TLS);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            // A mixed leaf intersects the closed query rectangle but its exact residual returns only id 1000.
            sql.execute("INSERT INTO " + TABLE + " VALUES (1000,0.0,0.0),(1001,100.0,100.0)");
            var first = reads.parent(catalog.deployment(), key, OptionalLong.empty());
            var match = dataVersions(db, first);
            assertThat(match).hasSize(1);
            String disjoint = java.util.stream.IntStream.range(0, 16).mapToObj(i ->
                    "(" + (10000 + i) + (i < 8 ? ",-100.0,100.0)" : ",100.0,-100.0)"))
                    .collect(java.util.stream.Collectors.joining(","));
            sql.execute("INSERT INTO " + TABLE + " VALUES " + disjoint);
            var head = reads.parent(catalog.deployment(), key, OptionalLong.empty());
            var data = dataVersions(db, head);
            assertThat(data).hasSize(2).containsAllEntriesOf(match);
            assertThat(exactRows(sql)).containsExactly(1000L);
            String baseline = sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow().queryId();
            ScalarIndexReadAssertions.requireCounts(processes, baseline, 0, 0);
            sql.execute("CREATE INDEX " + INDEX + " ON " + TABLE + " (x,y) USING R_TREE FORCE");
            var artifacts = await("complete R-tree publication").atMost(Duration.ofSeconds(60)).until(
                    () -> artifacts(db, head.parent().identity().snapshot(), provider), values -> values.size() == 2);
            assertThat(artifacts).hasSize(2);
            assertThat(artifacts.keySet()).isEqualTo(data.keySet());
            // A latest-version fallback would now fail artifact SHA and lose the measurable original prune.
            replace.replace(artifacts.values().stream().toList());
            if (wire != null) wire.clearRequests();
            assertThat(exactRows(sql)).containsExactly(1000L);
            String indexed = sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow().queryId();
            ScalarIndexReadAssertions.requireCounts(processes, indexed, 2, 1);
            if (wire != null) {
                var observed = wire.requests();
                for (var artifact : artifacts.values()) {
                    assertThat(observed).anySatisfy(request -> {
                        assertThat(request.path()).isEqualTo("/fixture-bucket/" + artifact.objectKey());
                        assertThat(request.method()).isEqualTo("GET");
                        assertThat(request.authorization()).isEqualTo("NATIVE_OSS_PRESIGNED");
                        assertThat(request.query()).isEqualTo("versionId=" + artifact.versionId());
                    });
                }
                var original = match.values().iterator().next();
                assertThat(observed).filteredOn(request -> "GET".equals(request.method())
                        && "NATIVE_OSS_PRESIGNED".equals(request.authorization()) && request.path().endsWith(".parquet"))
                        .isNotEmpty().allSatisfy(request -> {
                            assertThat(request.path()).isEqualTo("/fixture-bucket/" + original.objectKey());
                            assertThat(request.query()).isEqualTo("versionId=" + original.versionId());
                        });
            }
            sql.execute("DROP INDEX " + INDEX + " ON " + TABLE);
            if (wire != null) wire.clearRequests();
            assertThat(exactRows(sql)).containsExactly(1000L);
            String dropped = sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow().queryId();
            ScalarIndexReadAssertions.requireCounts(processes, dropped, 0, 0);
            if (wire != null) assertThat(wire.requests()).noneMatch(request -> request.path().endsWith(".idx")
                    && ("GET".equals(request.method()) || "HEAD".equals(request.method())));
        }
    }

    private static List<Long> exactRows(Statement sql) throws Exception {
        try (var rows = sql.executeQuery(QUERY)) {
            var ids = new java.util.ArrayList<Long>();
            while (rows.next()) ids.add(rows.getLong(1));
            return List.copyOf(ids);
        }
    }

    private static Map<String, ExactObjectRevision> dataVersions(DataSource db,
            JdbcIcebergOriginalWriteReads.Prepared head) throws Exception {
        var parent = head.parent();
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            var retained = JdbcIcebergRetainedSnapshots.load(connection, head.declaration(),
                    ProcessSecurityAuthority.TENANT, head.controlTableId(), parent.identity().tableUuid(),
                    parent.identity().snapshot()).forRead(head.declaration());
            connection.commit();
            var data = new HashMap<String, ExactObjectRevision>();
            retained.members().forEach((path, member) -> {
                if (path.endsWith(".parquet")) data.put(path, member.revision());
            });
            return Map.copyOf(data);
        }
    }

    private static Map<String, ExactObjectRevision> artifacts(DataSource db, long snapshot, StorageType provider)
            throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT m.data_file_path, r.provider, r.scope_sha256, r.object_key, r.version_id, r.size_bytes,
                       g.object_count,g.row_count AS total_rows,m.row_count
                  FROM index_descriptors d JOIN index_generation_manifests g USING(index_id,generation)
                  JOIN index_file_mappings m USING(index_id,generation)
                  JOIN index_scalar_snapshot_pins p USING(index_id,generation)
                  JOIN scalar_index_object_revisions r ON r.index_id=d.index_id AND r.artifact_path=m.index_file_path
                    AND r.tenant_id=d.tenant_id AND r.catalog_name=d.catalog_name AND r.schema_name=d.schema_name
                    AND r.table_name=d.table_name AND r.released_at IS NULL AND r.generation=d.generation
                    AND r.data_file_path=m.data_file_path AND r.attempt_owner=p.attempt_owner
                 WHERE d.tenant_id=? AND d.catalog_name='lake' AND d.schema_name='db' AND d.table_name='docs'
                   AND d.index_name=? AND d.index_type='R_TREE' AND d.state='READY' AND g.state='ACTIVE'
                   AND g.source_snapshot=? AND p.source_snapshot=g.source_snapshot AND p.tenant_id=d.tenant_id
                """)) {
            query.setString(1, ProcessSecurityAuthority.TENANT);
            query.setString(2, INDEX);
            query.setString(3, Long.toString(snapshot));
            var result = new HashMap<String, ExactObjectRevision>();
            try (var rows = query.executeQuery()) {
                long coverage = 0;
                while (rows.next()) {
                    assertThat(rows.getLong("object_count")).isEqualTo(2);
                    assertThat(rows.getLong("total_rows")).isEqualTo(18);
                    coverage = Math.addExact(coverage, rows.getLong("row_count"));
                    assertThat(rows.getString("provider")).isEqualTo(provider.name());
                    assertThat(result.put(rows.getString("data_file_path"), new ExactObjectRevision(provider,
                            rows.getString("scope_sha256"), rows.getString("object_key"),
                            rows.getString("version_id"), rows.getLong("size_bytes")))).isNull();
                }
                if (!result.isEmpty()) assertThat(coverage).isEqualTo(18);
            }
            return Map.copyOf(result);
        }
    }
}
