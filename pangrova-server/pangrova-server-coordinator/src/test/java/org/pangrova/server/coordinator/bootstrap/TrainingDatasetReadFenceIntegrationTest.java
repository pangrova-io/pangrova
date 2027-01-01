package org.pangrova.server.coordinator.bootstrap;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises both retirement authorities with real Coordinator grants and retained Dataset rows. */
class TrainingDatasetReadFenceIntegrationTest extends MetaDatasetExportFixture {
    private static final Duration TTL = Duration.ofSeconds(60);

    private ExecutionAnchor acquire(String execution) {
        return meta.anchors().tryAcquireLimitedQuery(execution, MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                TTL, "tenant-a", 8).orElseThrow().anchor();
    }

    private ExecutionAnchor replace(ExecutionAnchor original) {
        var anchors = meta.anchors();
        assertThat(anchors.yield(original)).isTrue();
        var replacement = anchors.tryAcquire(original.executionId(), MetaFileFixture.OWNER,
                MetaFileFixture.INCARNATION, TTL).orElseThrow();
        assertThat(replacement.fencingToken()).isGreaterThan(original.fencingToken());
        return replacement;
    }

    private ReadRequest read(Exported exported, String id) {
        var owner = acquire(id);
        return new ReadRequest(exported.selection().key(), exported.manifest().manifestSha256(), "owner", id,
                0, 3, List.of("label"), WORKER, IDENTITY.getIncarnationId(), owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), Instant.now().plusSeconds(30));
    }

    private static byte[] release(ReadRequest request, long token, ExecutionDrainState state) {
        return TaskReport.newBuilder().setExecutionDrainState(state)
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(request.readId())
                        .setTaskId(request.readId() + "-0").setPlanEpoch(1)
                        .setFencingToken(TaskAttemptDescriptor.of(1, 0).fencingToken()).setWorkerExecutionIdentity(IDENTITY)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(request.ownerId())
                                .setOwnerIncarnation(request.ownerIncarnation()).setFencingToken(token)))
                .build().toByteArray();
    }

    private static byte[] drain(ReadRequest request) {
        return release(request, request.ownerFence(),
                ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
    }

    @Test
    void predecessorDrainCannotAuthorizeNewReadOrActivateAStaleDispatch() throws Exception {
        var lifecycle = store();
        var selected = declare("fenced_training", TrainingDatasetReadStrategy.MATERIALIZED, now.plusSeconds(120));
        var key = selected.key();
        var intent = selected.intent();
        var published = export(selected, false, 2, false);
        lifecycle.markPublished(key, published.manifest(), intent,
                output -> assertThat(published.outputs()).contains(output), Instant.now());
        var stale = read(published, "training-read-1");
        assertThat(lifecycle.prepareRead(stale, intent, Instant.now()).state())
                .isEqualTo(TrainingDatasetReadState.PREPARING);
        var successor = replace(meta.current(stale.readId()));
        assertThatThrownBy(() -> lifecycle.activateRead(stale, Instant.now()))
                .isInstanceOf(ExecutionOwnerLostException.class);
        assertThat(meta.anchors().release(successor)).isTrue();
        assertThat(lifecycle.reconcileRetiredSnapshotReads(32, Instant.now())).isZero();
        assertThat(lifecycle.findReadByExecution(stale.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.PREPARING);
        assertThatThrownBy(() -> lifecycle.recordDrained(stale,
                release(stale, successor.fencingToken(), ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED),
                Instant.now())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> lifecycle.recordDrained(stale,
                release(stale, stale.ownerFence(), ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED),
                Instant.now())).isInstanceOf(IllegalStateException.class);
        assertThat(lifecycle.findReadByExecution(stale.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.CLOSING);
        assertThat(lifecycle.recordDrained(stale, drain(stale), Instant.now())).isTrue();

        var active = read(published, "training-read-2");
        lifecycle.prepareRead(active, intent, Instant.now());
        assertThat(lifecycle.activateRead(active, Instant.now())).isTrue();
        assertThat(lifecycle.requestClose(key.id().tenantId(), active.readId(), "owner", now).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.CLOSING);
        assertThat(lifecycle.activateRead(active, now)).isFalse();
        lifecycle.retire(key, now);
        assertThatThrownBy(() -> lifecycle.prepareRead(active, intent, now))
                .hasMessageContaining("live published range");
        assertThat(lifecycle.claimSourceReleases(key, now.plusSeconds(121))).isEmpty();
        assertThat(lifecycle.recordDrained(active, drain(active), Instant.now())).isTrue();
        assertThat(lifecycle.findRead(key.id().tenantId(), active.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.DRAINED);
        assertThat(meta.anchors().release(meta.current(active.readId()))).isTrue();
    }

    @Test
    void snapshotPublicationHasNoExportAndRetainsSourceUntilWholeQueryRetires() {
        var lifecycle = store();
        var retention = Instant.now().plusSeconds(15).truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        var selected = declare("reference", TrainingDatasetReadStrategy.SNAPSHOT, retention);
        var key = selected.key();
        var intent = selected.intent();
        String identity = selected.hold().readIdentity();
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(
                selected.definition(), selected.logical(), "owner",
                org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.sha256(
                        intent.authorizationScope()), identity);
        var publication = new SnapshotPublication(manifest, identity, now);
        assertThatThrownBy(() -> lifecycle.markSnapshotPublished(key,
                new SnapshotPublication("f".repeat(64), identity, now), intent, now))
                .hasMessageContaining("exact persisted definition");
        var published = lifecycle.markSnapshotPublished(key, publication, intent, now);
        assertThat(published.state().name()).isEqualTo("PUBLISHED");
        assertThat(published.export()).isEmpty();
        assertThat(published.published()).isEmpty();
        assertThat(published.snapshot()).contains(publication);

        String execution = "snapshot-read-1";
        var owner = acquire(execution);
        var request = ReadRequest.snapshot(key, manifest, "owner", execution, List.of("label"),
                owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), retention);
        var lease = lifecycle.prepareRead(request, intent, now);
        assertThat(lease.generation()).isNull();
        assertThat(lease.request().start()).isNull();
        assertThat(lease.request().workerId()).isNull();
        assertThat(lifecycle.activateRead(request, now)).isTrue();
        lifecycle.retire(key, now);
        assertThatThrownBy(() -> lifecycle.recordDrained(request, new byte[0], now))
                .hasMessageContaining("whole-query retirement");
        assertThat(lifecycle.reconcileSnapshotRead(request, retention)).isFalse();
        assertThat(lifecycle.claimSourceReleases(key, retention)).isEmpty();
        // Yield expires the original owner but preserves the execution-bound tenant charge.
        var anchors = meta.anchors();
        assertThat(anchors.yield(owner)).isTrue();
        assertThat(lifecycle.reconcileSnapshotRead(request, retention)).isFalse();
        assertThat(lifecycle.claimSourceReleases(key, retention)).isEmpty();
        var successor = anchors.tryAcquire(execution, MetaFileFixture.OWNER,
                MetaFileFixture.INCARNATION, TTL).orElseThrow();
        assertThat(anchors.release(successor)).isTrue();
        assertThat(lifecycle.reconcileSnapshotRead(request, Instant.now())).isTrue();
        assertThat(lifecycle.findReadByExecution(execution).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.DRAINED);
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20))
                .until(() -> Instant.now().isAfter(retention));
        var release = lifecycle.claimSourceReleases(key, Instant.now()).get(0);
        assertThat(lifecycle.acknowledgeSourceRelease(release, Instant.now()).state().name()).isEqualTo("RETIRED");
        assertThat(lifecycle.artifactReclaimCandidates(key, 1, Instant.now(), Optional.empty())).isEmpty();
    }
}
