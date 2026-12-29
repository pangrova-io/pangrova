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

    static void verifyDiscovery(CoordinatorMetaRuntime runtime, MetaStageImportJobs.Publication physical) {
        var actor = runtime.sourceActor(Instant.now().plusSeconds(5));
        var o = original();
        var anchor = new ExecutionAnchor(o.executionId(), actor.coordinatorId(), actor.coordinatorIncarnation(),
                11, Instant.now(), Instant.now().plusSeconds(30));
        var requests = QueryFileServices.fromMeta(runtime).stageImports();
        var jobs = new MetaStageImportJobs(requests, physical);
        var user = new UserIdentity("alice", java.util.Set.of(), java.util.Map.of("tenant_id", "tenant"), Instant.EPOCH);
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
