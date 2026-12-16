package org.pangrova.testing.integration.control.file;

import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.importing.StageImportAccess.FrozenReadIdentity;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.server.coordinator.bootstrap.TrustedExactStageRelease;
import org.pangrova.server.coordinator.embedding.EmbeddedCoordinator;

import javax.sql.DataSource;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Observes the terminal database evidence left by the real qualified Native Stage deployment. */
public final class FrozenStagePublicationAssertions {
    private FrozenStagePublicationAssertions() {}

    public record RetainedSource(String sourceSha256, String provider, String scopeSha256, String key, String version,
            String contentSha256, long bytes, String locatorSha256) {}

    public record Published(String childId, String fingerprint, long version, String manifestSha256,
            StageImportStore.FrozenNativeClaim nativeClaim, List<RetainedSource> sources) {}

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

    /** The independent process test observes one production result without issuing or changing any durable row. */
    public static Published observePublished(DataSource db, UUID importId, String tenant, String principal)
            throws IOException, SQLException {
        try (var connection = db.getConnection()) {
            connection.setReadOnly(true);
            connection.setTransactionIsolation(java.sql.Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            try (var rows = connection.prepareStatement("""
                    SELECT m.manifest_json::text,b.binding_json::text
                    FROM stage_import_manifests m JOIN stage_import_write_bindings b USING(import_id)
                    JOIN stage_import_jobs j USING(import_id)
                    WHERE m.import_id=? AND j.tenant_id=? AND j.principal=? AND j.terminal='PUBLISHED'
                        AND b.publication_mode='EXACT_VERSIONED' AND m.manifest_sha256=j.manifest_sha256
                    """)) {
                rows.setObject(1, importId);
                rows.setString(2, tenant);
                rows.setString(3, principal);
                StageImportManifest manifest;
                StageImportStore.StageWriteIntent intent;
                try (var record = rows.executeQuery()) {
                    assertThat(record.next()).as("original terminal FILE deployment").isTrue();
                    var mapper = JsonMapperFactory.shared();
                    manifest = mapper.readValue(record.getString(1), StageImportManifest.class);
                    intent = mapper.readValue(record.getString(2), StageImportStore.StageWriteIntent.class);
                    assertThat(record.next()).isFalse();
                }
                var published = acceptance(connection, manifest, intent);
                requireOriginalWorkerRead(connection, manifest, published.nativeClaim());
                var roots = roots(connection, manifest, published);
                assertThat(roots).hasSize(manifest.sources().size()).hasSize(intent.expectedRows());
                assertThat(roots.stream().map(RetainedSource::sourceSha256)).containsExactlyInAnyOrderElementsOf(
                        manifest.sources().stream().map(StageImportManifest.Source::sha256).toList());
                return new Published(published.childId(), published.fingerprint(), published.version(),
                        published.manifestSha256(), published.nativeClaim(), List.copyOf(roots));
            } finally {
                connection.rollback();
            }
        }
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
                        published.manifestSha256(), published.nativeClaim(), List.copyOf(roots));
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
                    b.projection_sha256, b.worker_id, b.worker_domain, b.worker_incarnation,
                    b.worker_inventory_sha256, (j.frozen_native_write_claim->>'readIssuanceId')::uuid,
                    j.frozen_native_write_claim->>'qualificationSha256',
                    j.frozen_native_write_claim->>'rowManifestSha256'
                FROM stage_import_jobs j JOIN stage_import_manifests m USING(import_id)
                JOIN stage_frozen_joined_source_v v ON v.execution_id=j.frozen_native_write_claim->>'childExecutionId'
                    AND v.fingerprint=m.commit_identity AND v.state='ACCEPTED'
                JOIN stage_frozen_native_preparation_v b ON b.child_execution_id=v.execution_id
                    AND b.tenant_id=j.tenant_id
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
                var claim = new StageImportStore.FrozenNativeClaim(intent.childExecutionId(),
                        row.getObject(10, UUID.class), row.getString(12), row.getString(5), row.getString(11),
                        row.getString(6), UUID.fromString(row.getString(7)), UUID.fromString(row.getString(8)),
                        row.getString(9));
                var published = new Published(intent.childExecutionId(), row.getString(1), row.getLong(2),
                        row.getString(3), claim, List.of());
                assertThat(published.version()).isEqualTo(Math.addExact(intent.baseVersion(), 1));
                assertThat(claim.rowManifestSha256()).isEqualTo(intent.rowManifestSha256());
                assertThat(row.getString(4)).isNotBlank().isEqualTo(claim.physicalProjectionSha256());
                assertThat(row.next()).isFalse();
                return published;
            }
        }
    }

    private static void requireOriginalWorkerRead(java.sql.Connection connection, StageImportManifest manifest,
            StageImportStore.FrozenNativeClaim claim) throws SQLException {
        var issuance = FrozenReadIdentity.issue(manifest.importId(), manifest.sha256(), claim.rowManifestSha256());
        assertThat(claim.readIssuanceId()).isEqualTo(issuance);
        long bytes = manifest.sources().stream().mapToLong(StageImportManifest.Source::sizeBytes)
                .reduce(0L, Math::addExact);
        try (var statement = connection.prepareStatement("""
                SELECT issued.worker_id, terminal.frozen_stage_read_bytes
                FROM task_state_journal issued JOIN task_state_journal terminal
                    ON terminal.query_id=issued.query_id AND terminal.task_id=issued.task_id
                    AND terminal.worker_id=issued.worker_id AND terminal.coordinator_id=issued.coordinator_id
                    AND terminal.owner_incarnation=issued.owner_incarnation
                    AND terminal.owner_fencing_token=issued.owner_fencing_token
                WHERE issued.event_id=? AND issued.query_id=? AND issued.task_id=? AND issued.state='SCHEDULED'
                    AND terminal.event_id=? AND terminal.state='FINISHED'
                """)) {
            statement.setObject(1, issuance);
            statement.setString(2, manifest.executionId());
            statement.setString(3, FrozenReadIdentity.task(issuance));
            statement.setObject(4, FrozenReadIdentity.result(issuance));
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).as("durable completion of the original frozen FILE read").isTrue();
                assertThat(row.getString(1)).isEqualTo(claim.workerId());
                assertThat(row.getObject(2, Long.class)).isEqualTo(bytes);
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static List<RetainedSource> roots(java.sql.Connection connection, StageImportManifest original,
            Published published) throws SQLException {
        var roots = new ArrayList<RetainedSource>();
        try (var statement = connection.prepareStatement("""
                SELECT r.source_sha256,r.provider,r.scope_sha256,r.object_key,r.version_id,
                    r.content_sha256,r.content_bytes, encode(sha256(convert_to((
                        SELECT locator->>'uri' FROM jsonb_array_elements(b.exact_row_locators) AS locators(locator)
                        WHERE locator->>'sourceSha256'=r.source_sha256
                    ),'UTF8')),'hex')
                FROM stage_published_exact_file_references r JOIN stage_import_write_bindings b USING(import_id)
                WHERE r.import_id=? AND r.tenant_id=? AND r.snapshot_version=?
                    AND r.fingerprint=? AND r.snapshot_manifest_sha256=? AND b.publication_mode='EXACT_VERSIONED'
                ORDER BY r.source_sha256
                """)) {
            statement.setObject(1, original.importId());
            statement.setString(2, original.tenantId());
            statement.setLong(3, published.version());
            statement.setString(4, published.fingerprint());
            statement.setString(5, published.manifestSha256());
            try (var row = statement.executeQuery()) {
                while (row.next()) {
                    // Keep the opaque capability URI out of all diagnostic output.
                    String locatorSha256 = row.getString(8);
                    assertThat(Sha256Digests.isSha256Hex(locatorSha256))
                            .as("original frozen locator exists for this retained source").isTrue();
                    roots.add(new RetainedSource(row.getString(1), row.getString(2), row.getString(3),
                            row.getString(4), row.getString(5), row.getString(6), row.getLong(7), locatorSha256));
                }
            }
        }
        return roots;
    }
}
