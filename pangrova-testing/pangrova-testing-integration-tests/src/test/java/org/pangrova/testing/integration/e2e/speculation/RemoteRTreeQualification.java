package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;

import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT, x DOUBLE, y DOUBLE) WITH ('format-version'='2')",
                ResultProtocol.GRPC_TLS);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            // A mixed leaf intersects the closed query rectangle but its exact residual returns only id 1000.
            sql.execute("INSERT INTO " + TABLE + " VALUES (1000,0.0,0.0),(1001,100.0,100.0)");
            var first = IndependentIcebergWriteE2ETest.head(processes);
            var match = dataVersions(first);
            assertThat(match).hasSize(1);
            String disjoint = java.util.stream.IntStream.range(0, 16).mapToObj(i ->
                    "(" + (10000 + i) + (i < 8 ? ",-100.0,100.0)" : ",100.0,-100.0)"))
                    .collect(java.util.stream.Collectors.joining(","));
            sql.execute("INSERT INTO " + TABLE + " VALUES " + disjoint);
            var head = IndependentIcebergWriteE2ETest.head(processes);
            var data = dataVersions(head);
            assertThat(data).hasSize(2).containsAllEntriesOf(match);
            assertThat(exactRows(sql)).containsExactly(1000L);
            String baseline = sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow().queryId();
            ScalarIndexReadAssertions.requireCounts(processes, baseline, 0, 0);
            sql.execute("CREATE INDEX " + INDEX + " ON " + TABLE + " (x,y) USING R_TREE FORCE");
            var artifacts = await("complete R-tree publication").atMost(Duration.ofSeconds(60)).until(
                    () -> artifacts(processes, head, provider), values -> values.size() == 2);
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
            assertThat(dropped).isNotEqualTo(indexed).isNotEqualTo(baseline);
            assertThat(indexed).isNotEqualTo(baseline);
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

    private static Map<String, ExactObjectRevision> dataVersions(ProcessMetaAuthority.IcebergHead head) {
        var data = new HashMap<String, ExactObjectRevision>();
        for (var member : head.members()) {
            if (member.uri().endsWith(".parquet")) {
                assertThat(data.put(member.uri(), member.revision())).isNull();
            }
        }
        return Map.copyOf(data);
    }

    private static Map<String, ExactObjectRevision> artifacts(IndependentLocalProcesses processes,
            ProcessMetaAuthority.IcebergHead head, StorageType provider) throws Exception {
        var authority = processes.stageAuthority();
        var view = authority.meta().remoteRTree(authority.coordinator(), INDEX, head);
        if (view.isEmpty()) return Map.of();
        var publication = view.orElseThrow();
        assertThat(publication.epoch()).isPositive();
        assertThat(publication.files()).hasSize(2);
        var result = new HashMap<String, ExactObjectRevision>();
        long total = 0;
        for (var mapping : publication.files()) {
            assertThat(mapping.original().provider()).isEqualTo(provider);
            assertThat(mapping.original().matchesLocation(mapping.artifact(), mapping.original().sizeBytes())).isTrue();
            assertThat(result.put(mapping.data(), mapping.original())).isNull();
            total = Math.addExact(total, mapping.rows());
        }
        assertThat(total).isEqualTo(18);
        return Map.copyOf(result);
    }
}
