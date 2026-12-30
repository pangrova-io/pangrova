package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StageSourceSelectionMode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.DiscoveryStep;
import org.pangrova.metastore.client.StageImportAuthorityClient;
import org.pangrova.protocol.meta.v1.StageImportChild;
import org.pangrova.protocol.meta.v1.StageImportCopyProgress;
import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Destination;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class MetaStageImportIntentsTest {
    private static UUID id(int n) {
        long value = 0x0101010101010101L * n;
        return new UUID(value, value);
    }

    static Submission original() {
        var target = new StageImportRows.Target("c", "s", "t", "blob");
        var destination = new Destination(id(4).toString(), target, "physical", "catalog-instance", 8, 0);
        var selection = new StageSourceSelection(StageSourceSelectionMode.EXPECTED_EXACT,
                List.of(new StageSourceSelection.Source("p/a", "v1", 9L)));
        return new Submission(id(1), "tenant", "alice", id(2), Instant.ofEpochSecond(5, 123000),
                "profile", id(3), 7, destination, "05".repeat(32), StagePublicationMode.GOVERNED_CONTENT, selection);
    }

    @Test
    void intakePinsTheFirstBaseAndNeverRebindsToAReplacement() {
        var first = original();
        var advanced = withHead(first, "physical", 1);
        MetaStageIntake.requireOriginal(first, advanced);
        assertThatThrownBy(() -> MetaStageIntake.requireOriginal(advanced, first))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        assertThatThrownBy(() -> MetaStageIntake.requireOriginal(first, withHead(first, "replacement", 1)))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
    }

    private static Submission withHead(Submission original, String physical, long version) {
        var d = original.destination();
        return new Submission(original.importId(), original.tenantId(), original.principal(), original.stageId(),
                original.stageRevision(), original.profileName(), original.profileIncarnation(),
                original.profileRevision(), new Destination(d.tableId(), d.target(), physical, d.catalogIncarnation(),
                        d.catalogRevision(), version), original.backendSha256(), original.publicationMode(),
                original.selection());
    }

    static void verifyDiscovery(CoordinatorMetaRuntime runtime, MetaStageImportJobs.Publication physical) {
        var actor = runtime.sourceActor(Instant.now().plusSeconds(5));
        var o = original();
        var anchor = new ExecutionAnchor(o.executionId(), actor.coordinatorId(), actor.coordinatorIncarnation(),
                11, Instant.now(), Instant.now().plusSeconds(30));
        var requests = QueryFileServices.fromMeta(runtime).stageImports();
        var jobs = new MetaStageImportJobs(requests, physical);
        var user = new UserIdentity("alice", java.util.Set.of(), java.util.Map.of("tenant_id", "tenant"),
                Instant.EPOCH);
        jobs.submit(o, user);
        assertThat(jobs.runnable(StagePublicationMode.GOVERNED_CONTENT, 8)).containsExactly(o.importId());
        var poll = (DiscoveryStep) jobs.poll(o.importId(), anchor);
        assertThat(poll.nextPath()).contains("p/a");
        var source = new StageImportManifest.Source("p/a", "v1", "", 9);
        var checked = new java.util.concurrent.atomic.AtomicInteger();
        assertThatThrownBy(() -> jobs.checkpointDiscovery(o.importId(), source, anchor, () -> {
            throw new IllegalStateException("revoked");
        })).isInstanceOf(IllegalStateException.class).hasMessage("revoked");
        jobs.checkpointDiscovery(o.importId(), source, anchor, checked::incrementAndGet);
        var progress = jobs.sources(o.importId(), "tenant", "alice", 0, 1).orElseThrow();
        assertThat(progress.sources().get(0).sourceSha256()).isEqualTo(source.sha256());
        assertThat(jobs.poll(o.importId(), anchor)).isEqualTo(new DiscoveryStep(o, java.util.Optional.empty(), false));
        var sealed = jobs.sealDiscovery(o.importId(), anchor, checked::incrementAndGet);
        assertThat(checked).hasValue(2);
        assertThat(sealed.manifest().orElseThrow().sources()).containsExactly(source);
        assertThat(sealed.terminal()).isEmpty();
    }

    @Test
    void draftCommitmentMatchesMetaActivation() {
        assertThat(original().selection().intakeSha256())
                .isEqualTo("4c5a4535796bdfa7a881c5d8db484871b66f50e89a7ee5ee89306f4b98b7f493");
    }

    @Test
    void governedOwnerRestoresOnePublishedChildAndRedactsPublicProgress() {
        var original = original();
        var content = ByteString.copyFrom(HexFormat.of().parseHex("ab".repeat(32)));
        var capability = ByteString.copyFrom(HexFormat.of().parseHex("cd".repeat(32)));
        var child = StageImportChild.newBuilder().setExecutionId(StageImportRows.childExecutionId(original.importId()))
                .setBaseVersion(0).setRowsSha256(content).setSqlSha256(content).setStarted(true)
                .setPublished(true).setWriteState(2).setCommitFingerprint(content)
                .setSnapshotManifestSha256(content).build();
        var privateView = new StageImportAuthorityClient.Publication(child, false, null, List.of(), null,
                Instant.EPOCH);
        var proof = new StageImportAuthorityClient.Copy(0, content, capability);
        var stored = new StageImportAuthorityClient.Stored(MetaStageImportSubmission.encode(original), 9, false,
                List.of(new StageImportAuthorityClient.Head("v1", "etag", 9)), null, Instant.ofEpochSecond(10),
                false, null, ByteString.copyFrom(new byte[]{1}), java.util.Optional.of(List.of(proof)), privateView);
        var job = MetaStageImportProgress.job(original, stored, false);
        var state = MetaStagePublication.state(new MetaStageImportIntents.Request(stored, job));
        assertThat(state.published().orElseThrow().snapshotVersion()).isEqualTo(1);
        assertThat(state.writeBinding().orElseThrow().childExecutionId()).isEqualTo(child.getExecutionId());
        assertThat(state.verified()).hasSize(1);
        var logical = StageImportCopyProgress.newBuilder().setOrdinal(0).setVerifiedContentSha256(content).build();
        var standard = new StageImportAuthorityClient.Publication(child.toBuilder().clearWriteState().build(),
                false, null, List.of(logical), null, Instant.EPOCH);
        var publicView = new StageImportAuthorityClient.Stored(stored.original(), 9, false, stored.discovered(),
                null, stored.sealedAt(), false, null, stored.joinedSources(), java.util.Optional.empty(), standard);
        var observed = new MetaStageImportIntents.Request(publicView, job);
        var page = MetaStagePublication.page(observed, 0, 1);
        assertThat(page.sources().get(0).phase()).isEqualTo(StoredStageSourcePhase.PUBLISHED);
        assertThat(page.sources().get(0).contentSha256()).isEqualTo("ab".repeat(32));
        assertThatThrownBy(() -> MetaStagePublication.state(observed)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void immutableV1SubmissionMatchesTheStateMachineVector() {
        var o = original();
        var bytes = MetaStageImportSubmission.encode(o);
        assertThat(HexFormat.of().formatHex(Sha256Digests.sha256().digest(bytes.toByteArray())))
                .isEqualTo("08491e8f0e91cac5179d0d578cca8d7c4df0b34ec0387bba8a0b71d3e9eff834");
        assertThat(MetaStageImportSubmission.decode(bytes)).isEqualTo(o);
        var discover = o.withSelection(StageSourceSelection.discoverCurrent(List.of("b", "a")));
        assertThat(MetaStageImportSubmission.decode(MetaStageImportSubmission.encode(discover))).isEqualTo(discover);
        assertThatThrownBy(() -> MetaStageImportSubmission.decode(bytes.substring(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaStageImportSubmission.decode(bytes.concat(ByteString.copyFromUtf8("x"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsOversizedSelectionWithoutTruncatingIt() {
        var paths = java.util.stream.IntStream.range(0, 1000).mapToObj(i -> "p".repeat(60) + i).toList();
        var o = original().withSelection(StageSourceSelection.discoverCurrent(paths));
        assertThatThrownBy(() -> MetaStageImportSubmission.encode(o)).isInstanceOf(IllegalArgumentException.class);
    }
}
