package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.pangrova.client.jdbc.PangrovaConnection;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.client.stage.StageImportStatus;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StageImportState;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.testing.integration.control.file.FrozenStagePublicationAssertions;
import software.amazon.awssdk.core.sync.RequestBody;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Resolve a real displaced PUT independently from the client's logical selection, then prove its exact absence. */
final class FrozenStageRetirementAssertions {
    private static final Duration TIMEOUT = Duration.ofMinutes(2);

    private FrozenStageRetirementAssertions() {}

    private record Candidate(String key, String version) {}

    static void exercise(IndependentStageStorage storage, IndependentLocalProcesses processes,
            StageImportRequest initial, UUID winner, byte[] bytes, byte[] replacement) throws Exception {
        storage.requireOriginalTraffic();
        var db = processes.metadataDataSource();
        var uploaded = storage.objects().putObject(builder -> builder.bucket(storage.sourceBucket())
                .key("input/duplicate.bin").contentType("application/octet-stream"), RequestBody.fromBytes(bytes));
        var request = new StageImportRequest(UUID.randomUUID(), initial.stageId(), initial.destinationTableId(),
                StageSourceSelection.expectedExact(List.of(new StageSourceSelection.Source("duplicate.bin",
                        uploaded.versionId(), (long) bytes.length))));
        try (var connection = processes.openJdbc()) {
            var imports = connection.unwrap(PangrovaConnection.class).stageImports();
            var retained = imports.sourcePage(initial.importId());
            denied(() -> imports.retireDisplaced(initial.importId(), retained.status().manifestSha256(),
                    retained.sources().get(0).sourceSha256()));
            assertThat(imports.submitImport(request).importId()).isEqualTo(request.importId());
            var published = imports.await(request.importId(), TIMEOUT);
            assertThat(published.state()).isEqualTo(StageImportState.PUBLISHED);
            var page = imports.sourcePage(request.importId());
            assertThat(page.status()).isEqualTo(published);
            assertThat(page.sources()).hasSize(1);
            String source = page.sources().get(0).sourceSha256();
            var candidate = displaced(db, published, source, winner);
            var version = storage.objects().putObject(builder -> builder.bucket(storage.managedBucket())
                    .key(candidate.key()), RequestBody.fromBytes(replacement)).versionId();
            assertThat(version).isNotBlank().isNotEqualTo(candidate.version());
            storage.allowRetirement(candidate.key(), candidate.version());

            var job = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence())
                    .find(published.importId(), ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER)
                    .orElseThrow().manifest().orElseThrow();
            var anchors = new JdbcExecutionAnchorStore(db);
            Awaitility.await("terminal parent has physically retired").atMost(TIMEOUT)
                    .until(() -> anchors.current(job.executionId()).isEmpty());
            var active = anchors.tryAcquire(job.executionId(), "reader", "other-owner", TIMEOUT).orElseThrow();
            try {
                assertThatThrownBy(() -> imports.retireDisplaced(published.importId(), published.manifestSha256(),
                        source)).isInstanceOf(PangrovaClientException.class);
                assertThat(anchors.current(job.executionId())).contains(active);
            } finally {
                assertThat(anchors.release(active)).isTrue();
            }
            denied(() -> imports.retireDisplaced(published.importId(), retained.status().manifestSha256(), source));
            try (var peer = processes.openSecondTenantJdbc()) {
                var other = peer.unwrap(PangrovaConnection.class).stageImports();
                denied(() -> other.retireDisplaced(published.importId(), published.manifestSha256(), source));
            }
            var grants = new JdbcGrantStore(db);
            String role = "spec_process_operator";
            assertThat(grants.revokeGrants(role, Privilege.READ_STORAGE_PROFILE, IndependentStageStorage.PROFILE,
                    null, null)).isOne();
            try {
                denied(() -> imports.retireDisplaced(published.importId(), published.manifestSha256(), source));
            } finally {
                grants.addGrant(PrivilegeGrant.of(role, Privilege.READ_STORAGE_PROFILE, "STORAGE_PROFILE",
                        IndependentStageStorage.PROFILE, null, null, null));
            }
            assertThat(storage.objects().getObjectAsBytes(builder -> builder.bucket(storage.managedBucket())
                    .key(candidate.key()).versionId(candidate.version())).asByteArray()).containsExactly(bytes);
            var receipt = imports.retireDisplaced(published.importId(), published.manifestSha256(), source);
            assertThat(receipt.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            try (var client = processes.coordinatorClientBuilder().build()) {
                var replay = client.stageImports().retireDisplaced(published.importId(), published.manifestSha256(),
                        source);
                assertThat(replay.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            }
            assertThat(imports.status(published.importId())).isEqualTo(published);
            var versions = storage.objects().listObjectVersions(builder -> builder.bucket(storage.managedBucket())
                    .prefix(candidate.key()));
            assertThat(versions.isTruncated()).isFalse();
            assertThat(versions.deleteMarkers()).isEmpty();
            assertThat(versions.versions()).singleElement().satisfies(row -> {
                assertThat(row.key()).isEqualTo(candidate.key());
                assertThat(row.versionId()).isEqualTo(version);
            });
            assertThat(storage.objects().getObjectAsBytes(builder -> builder.bucket(storage.managedBucket())
                    .key(candidate.key()).versionId(version)).asByteArray()).containsExactly(replacement);
            var retainedAgain = FrozenStagePublicationAssertions.observePublished(db, published.importId(),
                    ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER);
            assertThat(retainedAgain.sources()).singleElement().satisfies(row ->
                    assertThat(row.sourceSha256()).isEqualTo(source));
        }
    }

    private static void denied(Runnable operation) {
        assertThatThrownBy(operation::run).isInstanceOfSatisfying(PangrovaClientException.class,
                failure -> assertThat(failure.errorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED.getCode()));
    }

    private static Candidate displaced(DataSource db, StageImportStatus published, String source, UUID winner)
            throws java.sql.SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT w.candidate_publication_id,w.selected_publication_id,r.object_key,a.version_id
                FROM stage_import_exact_publication_reservations r
                JOIN stage_import_exact_publication_acks a USING(publication_id)
                JOIN stage_import_exact_joined_selections w ON w.candidate_publication_id=r.publication_id
                WHERE r.import_id=? AND r.source_sha256=? AND r.transfer_kind='SINGLE'
                """)) {
            query.setObject(1, published.importId());
            query.setString(2, source);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getObject(1, UUID.class)).isNotEqualTo(winner);
                assertThat(row.getObject(2, UUID.class)).isEqualTo(winner);
                var candidate = new Candidate(row.getString(3), row.getString(4));
                assertThat(row.next()).isFalse();
                return candidate;
            }
        }
    }
}
