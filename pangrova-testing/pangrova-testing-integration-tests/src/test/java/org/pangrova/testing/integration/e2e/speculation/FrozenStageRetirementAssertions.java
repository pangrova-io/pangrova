package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.pangrova.client.jdbc.PangrovaConnection;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StageImportState;
import org.pangrova.common.file.StageSourceSelection;
import software.amazon.awssdk.core.sync.RequestBody;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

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
        var stage = processes.stageAuthority();
        var location = storage.managedLocation();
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
            var displaced = new java.util.concurrent.atomic.AtomicReference<Candidate>();
            Awaitility.await("terminal Stage yields its parent and the original reservation is readable")
                    .atMost(TIMEOUT).until(() -> stage.meta().withPublishedStage(stage.coordinator(), published.importId(),
                            published.manifestSha256(), location, member -> {
                                assertThat(member.sourceSha256()).isEqualTo(source);
                                assertThat(member.candidate()).isNotEqualTo(winner);
                                assertThat(member.winner()).isEqualTo(winner);
                                assertThat(member.candidateVersion().objectKey()).isNotEqualTo(member.winnerVersion().objectKey());
                                displaced.set(new Candidate(member.candidateVersion().objectKey(), member.candidateVersion().versionId()));
                                // The observer's exact competing lease remains live through the public request.
                                assertThatThrownBy(() -> imports.retireDisplaced(published.importId(),
                                        published.manifestSha256(), source)).isInstanceOf(PangrovaClientException.class);
                            }));
            var candidate = displaced.get();
            var version = storage.objects().putObject(builder -> builder.bucket(storage.managedBucket())
                    .key(candidate.key()), RequestBody.fromBytes(replacement)).versionId();
            assertThat(version).isNotBlank().isNotEqualTo(candidate.version());
            storage.allowRetirement(candidate.key(), candidate.version());
            denied(() -> imports.retireDisplaced(published.importId(), retained.status().manifestSha256(), source));
            try (var peer = processes.openSecondTenantJdbc()) {
                var other = peer.unwrap(PangrovaConnection.class).stageImports();
                denied(() -> other.retireDisplaced(published.importId(), published.manifestSha256(), source));
            }
            String privilege = "READ_STORAGE_PROFILE ON STORAGE PROFILE " + IndependentStageStorage.PROFILE;
            String role = "spec_process_operator";
            processes.stagePrivilege("REVOKE " + privilege + " FROM ROLE " + role);
            try {
                denied(() -> imports.retireDisplaced(published.importId(), published.manifestSha256(), source));
            } finally {
                processes.stagePrivilege("GRANT " + privilege + " TO ROLE " + role);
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
            Awaitility.await("published Stage retains its exact selected winner after loser GC").atMost(TIMEOUT)
                    .until(() -> stage.meta().withPublishedStage(stage.coordinator(), published.importId(),
                            published.manifestSha256(), location, member -> {
                                assertThat(member.winner()).isEqualTo(winner);
                                assertThat(member.sourceSha256()).isEqualTo(source);
                                assertThat(member.candidateVersion().versionId()).isEqualTo(candidate.version());
                            }));
        }
    }

    private static void denied(Runnable operation) {
        assertThatThrownBy(operation::run).isInstanceOfSatisfying(PangrovaClientException.class,
                failure -> assertThat(failure.errorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED.getCode()));
    }

}
