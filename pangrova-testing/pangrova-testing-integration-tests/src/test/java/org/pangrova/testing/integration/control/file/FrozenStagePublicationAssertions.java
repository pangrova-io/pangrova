package org.pangrova.testing.integration.control.file;

import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.server.coordinator.bootstrap.TrustedExactStageRelease;
import org.pangrova.server.coordinator.embedding.EmbeddedCoordinator;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Observes the terminal database evidence left by the real qualified Native Stage deployment. */
final class FrozenStagePublicationAssertions {
    private FrozenStagePublicationAssertions() {}

    record RetainedSource(String sourceSha256, String provider, String scopeSha256, String key, String version,
            String contentSha256, long bytes) {}

    record Published(String childId, String fingerprint, long version, String manifestSha256,
            List<RetainedSource> sources) {}

    /** The real embedded Coordinator authenticates the original request; assertions cannot submit SQL themselves. */
    static void submitAndAwait(EmbeddedCoordinator coordinator, TrustedExactStageRelease role,
            AuthenticationRequest authentication, StageImportRequest request, StageImportJobStore jobs,
            String tenant, String principal, Duration timeout) throws InterruptedException {
        if (timeout.isZero() || timeout.isNegative()) throw new IllegalArgumentException("Invalid fixture deadline");
        coordinator.submitExactStagePreparation(role, authentication, request);
        long start = System.nanoTime();
        long budget = timeout.toNanos();
        for (;;) {
            var job = jobs.find(request.importId(), tenant, principal).orElseThrow();
            if (job.terminal().isPresent()) {
                assertThat(job.terminal()).contains(StageImportTerminal.PUBLISHED);
                return;
            }
            if (System.nanoTime() - start >= budget) {
                throw new AssertionError("Original qualified Stage did not publish before the fixture deadline");
            }
            Thread.sleep(50);
        }
    }

    /** A restarted original owner must replay the same publication, not launch a new child or snapshot. */
    static void requireReplay(EmbeddedCoordinator recovered, TrustedExactStageRelease role,
            AuthenticationRequest authentication, StageImportRequest request, StageImportJobStore jobs,
            DataSource db, StageImportManifest frozen, StageImportStore.StageWriteIntent intent,
            Published first, Duration timeout) throws InterruptedException, SQLException {
        assertThat(request.importId()).isEqualTo(frozen.importId());
        submitAndAwait(recovered, role, authentication, request, jobs, frozen.tenantId(), frozen.principal(), timeout);
        assertThat(observe(db, frozen, intent, first.sources())).isEqualTo(first);
    }

    /** Run before and after restarting the same qualified deployment; require exactly the same observation. */
    static Published observe(DataSource db, StageImportManifest original, StageImportStore.StageWriteIntent intent,
            List<RetainedSource> expected) throws SQLException {
        try (var connection = db.getConnection()) {
            connection.setReadOnly(true);
            connection.setTransactionIsolation(java.sql.Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            try {
                String child = intent.childExecutionId();
                assertThat(child).isEqualTo(StageImportRows.childExecutionId(original.importId()));
                var published = acceptance(connection, original, intent);
                var roots = roots(connection, original, published);
                assertThat(roots).containsExactlyInAnyOrderElementsOf(expected);
                assertThat(roots).hasSize(intent.expectedRows());
                return new Published(child, published.fingerprint(), published.version(),
                        published.manifestSha256(), List.copyOf(roots));
            } finally {
                connection.rollback();
            }
        }
    }

    private static Published acceptance(java.sql.Connection connection, StageImportManifest original,
            StageImportStore.StageWriteIntent intent) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT v.fingerprint,v.published_version,encode(v.manifest_sha256,'hex'),
                    encode(v.frozen_stage_observed_sha256,'hex'),
                    j.frozen_native_write_claim->>'physicalProjectionSha256'
                FROM stage_import_jobs j JOIN stage_import_manifests m USING(import_id)
                JOIN stage_frozen_joined_source_v v ON v.execution_id=j.frozen_native_write_claim->>'childExecutionId'
                    AND v.fingerprint=m.commit_identity AND v.state='ACCEPTED'
                JOIN write_commit_receipts r ON r.query_id=v.execution_id AND r.state='COMMITTED'
                    AND r.tenant_id=j.tenant_id AND r.commit_fingerprint=v.fingerprint
                    AND r.published_version=v.published_version AND r.manifest_sha256=v.manifest_sha256
                WHERE j.import_id=? AND j.tenant_id=? AND j.manifest_sha256=? AND j.terminal='PUBLISHED'
                    AND m.snapshot_version=v.published_version
                    AND m.snapshot_manifest_sha256=encode(v.manifest_sha256,'hex')
                    AND v.execution_id=? AND v.expected_rows=?
                    AND (SELECT count(*) FROM managed_source_publications p WHERE p.execution_id=v.execution_id
                        AND p.state='ACCEPTED')=1
                    AND (SELECT count(*) FROM query_state_journal q WHERE q.query_id=v.execution_id
                        AND q.state='QUEUED')=1
                    AND EXISTS (SELECT 1 FROM query_state_journal q WHERE q.query_id=v.execution_id
                        AND q.state='QUEUED' AND q.acceptance_receipt_json IS NOT NULL
                        AND encode(sha256(convert_to(q.sql_text,'UTF8')),'hex')=?)
                """)) {
            statement.setObject(1, original.importId());
            statement.setString(2, original.tenantId());
            statement.setString(3, original.sha256());
            statement.setString(4, intent.childExecutionId());
            statement.setInt(5, intent.expectedRows());
            statement.setString(6, intent.sqlSha256());
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).as("expected one terminal write backed by the original Native receipt").isTrue();
                var published = new Published(intent.childExecutionId(), row.getString(1), row.getLong(2),
                        row.getString(3), List.of());
                assertThat(published.version()).isEqualTo(Math.addExact(intent.baseVersion(), 1));
                assertThat(row.getString(4)).isNotBlank().isEqualTo(row.getString(5));
                assertThat(row.next()).isFalse();
                return published;
            }
        }
    }

    private static List<RetainedSource> roots(java.sql.Connection connection, StageImportManifest original,
            Published published) throws SQLException {
        var roots = new ArrayList<RetainedSource>();
        try (var statement = connection.prepareStatement("""
                SELECT source_sha256,provider,scope_sha256,object_key,version_id,content_sha256,content_bytes
                FROM stage_published_exact_file_references WHERE import_id=? AND tenant_id=? AND snapshot_version=?
                    AND fingerprint=? AND snapshot_manifest_sha256=?
                ORDER BY source_sha256
                """)) {
            statement.setObject(1, original.importId());
            statement.setString(2, original.tenantId());
            statement.setLong(3, published.version());
            statement.setString(4, published.fingerprint());
            statement.setString(5, published.manifestSha256());
            try (var row = statement.executeQuery()) {
                while (row.next()) roots.add(new RetainedSource(row.getString(1), row.getString(2),
                        row.getString(3), row.getString(4), row.getString(5), row.getString(6), row.getLong(7)));
            }
        }
        return roots;
    }
}
