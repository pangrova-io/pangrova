package org.pangrova.testing.integration.e2e.speculation;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Independent clients build on both sides of one real Worker rewrite and observe the Meta index directory. */
record IcebergScalarCompactionAssertions(IndependentLocalProcesses processes, Statement sql) {
    record Publication(String fingerprint, String indexId, int generation, long snapshot, long objects,
            String publishedAt, String coverage, long currentFiles, long coveredFiles, double ratio) {}

    String build(String name, String type, long snapshot) throws Exception {
        sql.execute("CREATE INDEX " + name + " ON lake.db.docs (id) USING " + type);
        return verifyBuild(name, snapshot);
    }

    String verifyBuild(String name, long snapshot) throws Exception {
        var published = await("published scalar index " + name).atMost(60, TimeUnit.SECONDS)
                .until(() -> published(name, snapshot), java.util.Objects::nonNull);
        org.slf4j.LoggerFactory.getLogger(IcebergScalarCompactionAssertions.class).info(
                "Iceberg scalar index={} snapshot={} publication={} generation={} objects={}",
                name, snapshot, published.fingerprint(), published.generation(), published.objects());
        try (var rows = sql.executeQuery("SELECT id FROM lake.db.docs WHERE id=9")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(9L);
            assertThat(rows.next()).isFalse();
        }
        return published.fingerprint();
    }

    void verify(String name, String fingerprint, long snapshot) throws SQLException {
        assertThat(published(name, snapshot)).isNotNull().extracting(Publication::fingerprint).isEqualTo(fingerprint);
    }

    /** Read the table-scoped Meta index directory through the public SHOW status projection. */
    Publication published(String name, long snapshot) throws SQLException {
        try (var rows = sql.executeQuery("SHOW INDEXES FROM lake.db.docs WITH STATUS")) {
            String id = null;
            String state = null;
            String staleReason = null;
            String publicationSnapshot = null;
            String publishedAt = null;
            String coverage = null;
            double ratio = -1;
            int generation = -1;
            long objects = -1;
            long currentFiles = -1;
            long coveredFiles = -1;
            while (rows.next()) {
                if (!name.equals(rows.getString("index_name"))) continue;
                assertThat(id).as("unique index name %s", name).isNull();
                id = rows.getString("index_id");
                state = rows.getString("state");
                staleReason = rows.getString("stale_reason");
                publicationSnapshot = rows.getString("publication_snapshot_id");
                publishedAt = rows.getString("published_at");
                coverage = rows.getString("coverage_status");
                ratio = rows.getDouble("coverage_ratio");
                if (rows.wasNull()) ratio = -1;
                generation = rows.getInt("publication_generation");
                if (rows.wasNull()) generation = -1;
                objects = rows.getLong("published_source_objects");
                if (rows.wasNull()) objects = -1;
                currentFiles = rows.getLong("current_files");
                if (rows.wasNull()) currentFiles = -1;
                coveredFiles = rows.getLong("covered_files");
                if (rows.wasNull()) coveredFiles = -1;
            }
            if (id == null || "BUILDING".equals(state)) return null;
            assertThat(state).as("Index readiness %s", staleReason).isEqualTo("READY");
            assertThat(id).isNotBlank();
            assertThat(generation).isNotNegative();
            assertThat(publicationSnapshot).as("accepted Meta publication snapshot").isNotBlank();
            assertThat(Long.parseLong(publicationSnapshot)).isEqualTo(snapshot);
            assertThat(publishedAt).isNotBlank();
            assertThat(objects).isPositive();
            var fingerprint = id + "/" + generation + "/" + publicationSnapshot + "/" + objects;
            return new Publication(fingerprint, id, generation, snapshot, objects, publishedAt, coverage,
                    currentFiles, coveredFiles, ratio);
        }
    }

    /**
     * The accepted publication pins exactly one source object per current source file: no extra, no missing
     * and no uncovered object. Only usable while the publication is the current committed source.
     */
    Publication requireCompleteCoverage(Publication published, long exactSourceObjects) {
        assertThat(published.objects()).as("published source objects").isEqualTo(exactSourceObjects);
        assertThat(published.coverage()).as("publication coverage").isEqualTo("COMPLETE");
        assertThat(published.currentFiles()).isEqualTo(exactSourceObjects);
        assertThat(published.coveredFiles()).isEqualTo(exactSourceObjects);
        assertThat(published.ratio()).isEqualTo(1.0d);
        return published;
    }
}
