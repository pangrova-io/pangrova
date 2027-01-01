package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.GenerationClient.Access;
import org.pangrova.metastore.client.GenerationClient.Page;
import org.pangrova.metastore.client.GenerationClient.Submission;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GenerationClientTest {
    private static final Page PAGE = new Page("page", 1, 2, 3, 5, ByteString.copyFromUtf8("page"));

    private static Submission input(List<Page> pages) {
        return new Submission("tenant", "alice", "job", "artifact", "v1", "TABULAR_EXPORT", "EXPORT",
                "dedup", "01".repeat(32), 100, 8192, List.of(
                        new Access("catalog", "schema", "source", "SELECT"),
                        new Access("catalog", "schema", "target", "ALTER")),
                ByteString.copyFromUtf8("job"), ByteString.copyFromUtf8("dispatch"), pages);
    }

    @Test
    void approvalUsesTheOriginalTenantJobHashPageAndFrozenTask() throws Exception {
        var job = input(List.of(PAGE));
        assertThat(job.executionId()).isEqualTo("artifact:c1162e643ce574de27cd252009365d6aafbd11d1aa4c96822075ed3d00e9d48c");
        var task = org.pangrova.protocol.v2.TaskRequest.newBuilder()
                .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_BACKGROUND_EXPORT);
        task.getSecurityBuilder().setTenantId("tenant").setPrincipal("alice");
        task.getAttemptBuilder().setQueryOrJobId(job.executionId()).setStageId(1).setPartitionId(2).setFencingToken(99);
        var output = task.addOperatorBindingsBuilder().getOutputArtifactBuilder().setArtifactId("artifact")
                .setArtifactType("TABULAR_EXPORT").setGeneration("v1").setWorkUnitId("page").setPublicationFencingToken(99);
        var exact = task.build();
        var selected = GenerationClient.select(exact, job);
        assertThat(java.util.HexFormat.of().formatHex(selected.prefix().toByteArray()))
                .isEqualTo("ff47454e00036a6f620000000470616765");
        assertThat(selected.submissionSha256()).isEqualTo(java.util.HexFormat.of().formatHex(
                Sha256Digests.sha256().digest(job.canonical())));
        var wire = org.pangrova.protocol.rest.task.SubmitTaskRequest.from(exact).encode(selected.prefix());
        assertThat(org.pangrova.protocol.rest.task.SubmitTaskRequest.decode(wire).taskApproval()).isEqualTo(selected.prefix());
        var other = org.pangrova.protocol.http.TaskSubmission.parseFrom(wire).toBuilder();
        assertThatThrownBy(() -> org.pangrova.protocol.rest.task.SubmitTaskRequest.decode(other
                .setTableFreeApproval(ByteString.copyFromUtf8("different")).build().toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.rest.task.SubmitTaskRequest.decode(other
                .clearGenerationApproval().setTableFreeApproval(selected.prefix()).build().toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
        output.setWorkUnitId("alternate");
        assertThatThrownBy(() -> GenerationClient.select(task.build(), job)).isInstanceOf(IllegalArgumentException.class);
        output.setWorkUnitId("page").setPublicationFencingToken(98);
        assertThatThrownBy(() -> GenerationClient.select(task.build(), job)).isInstanceOf(IllegalArgumentException.class);
        output.setPublicationFencingToken(99).setGeneration("v2");
        assertThatThrownBy(() -> GenerationClient.select(task.build(), job)).isInstanceOf(IllegalArgumentException.class);
        output.setGeneration("v1");
        task.getSecurityBuilder().setPrincipal("mallory");
        assertThatThrownBy(() -> GenerationClient.select(task.build(), job)).isInstanceOf(IllegalArgumentException.class);
        task.getSecurityBuilder().setPrincipal("alice").setTenantId("other");
        assertThatThrownBy(() -> GenerationClient.select(task.build(), job)).isInstanceOf(IllegalArgumentException.class);
        task.getSecurityBuilder().setTenantId("tenant");
        task.getAttemptBuilder().setQueryOrJobId("artifact:" + "34".repeat(32));
        assertThatThrownBy(() -> GenerationClient.select(task.build(), job)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void reportedCohortRequiresTheExactGrantedUnpublishedExport() {
        var job = input(List.of(PAGE));
        var at = java.time.Instant.ofEpochSecond(10);
        var grant = new GenerationClient.Grant(ByteString.copyFrom(Sha256Digests.sha256().digest(job.canonical())),
                java.util.Set.of("reader"));
        var progress = java.util.Optional.of(new GenerationClient.ReportedProgress(1, 1, 9, at));
        var result = new GenerationClient.Work(job, java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.of(grant), java.util.Optional.empty(), java.util.Optional.empty(), progress);
        assertThat(result.publication()).isEmpty();
        assertThat(result.canPrepareTask()).isFalse();
        assertThat(result.reported().orElseThrow().lastCompletedAt()).isEqualTo(at);
        assertThatThrownBy(() -> new GenerationClient.Work(job, java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty(), progress))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> new GenerationClient.Work(job, java.util.Optional.of(0), java.util.Optional.empty(),
                java.util.Optional.of(grant), java.util.Optional.empty(), java.util.Optional.empty(), progress))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> new GenerationClient.Work(job, java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.of(grant), java.util.Optional.of(at), java.util.Optional.empty(), progress))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> new GenerationClient.ReportedProgress(2, 1, 9, at))
                .isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void failedPageIsNeitherAnAcceptedNativeReportNorACancellation() {
        var other = new Page("second", 1, 3, 4, 1, ByteString.copyFromUtf8("second"));
        var initial=input(List.of(PAGE,other));
        var job=new Submission(initial.tenant(),initial.principal(),initial.job(),"training-dataset/exact",
                initial.generation(),initial.artifactType(),initial.executionKind(),initial.idempotency(),
                initial.dependency(),initial.created(),initial.memory(),initial.permissions(),initial.document(),
                initial.dispatch(),initial.pages());
        var at=java.time.Instant.ofEpochSecond(20);
        var failed=java.util.Optional.of(new GenerationClient.FailedPage(1,7,
                ByteString.copyFrom(Sha256Digests.sha256().digest(new byte[]{1})),at,1));
        var work=new GenerationClient.Work(job,java.util.Optional.empty(),java.util.Optional.empty(),
                java.util.Optional.empty(),java.util.Optional.empty(),java.util.Optional.empty(),java.util.Optional.empty(),failed);
        assertThat(work.failed().orElseThrow().reported()).isOne();
        var grant = java.util.Optional.of(new GenerationClient.Grant(
                ByteString.copyFrom(Sha256Digests.sha256().digest(job.canonical())), java.util.Set.of("reader")));
        var absent = java.util.Optional.<java.time.Instant>empty();
        var active = new GenerationClient.Work(job, java.util.Optional.empty(), java.util.Optional.empty(),
                grant, absent, java.util.Optional.empty());
        assertThat(active.canPrepareTask()).isTrue();
        var stopped = new GenerationClient.Work(job, java.util.Optional.empty(), java.util.Optional.empty(),
                grant, absent, java.util.Optional.empty(), java.util.Optional.empty(), failed);
        assertThat(stopped.canPrepareTask()).isFalse();
        assertThat(stopped.failed()).isEqualTo(failed);
        var cancelled = new GenerationClient.Work(job, java.util.Optional.empty(), java.util.Optional.empty(),
                grant, java.util.Optional.of(at), java.util.Optional.empty());
        assertThat(cancelled.canPrepareTask()).isFalse();
        assertThat(work.cancelled()).isEmpty();
        assertThat(work.reported()).isEmpty();
        assertThat(work.publication()).isEmpty();
        assertThatThrownBy(()->new GenerationClient.Work(initial,java.util.Optional.empty(),java.util.Optional.empty(),
                java.util.Optional.empty(),java.util.Optional.empty(),java.util.Optional.empty(),java.util.Optional.empty(),failed))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(()->new GenerationClient.Work(job,java.util.Optional.empty(),java.util.Optional.empty(),
                java.util.Optional.empty(),java.util.Optional.of(at),java.util.Optional.empty(),java.util.Optional.empty(),failed))
                .isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void canonicalInputMatchesRustAndRequiresEveryByte() {
        var expected = input(List.of(PAGE));
        var bytes = expected.canonical();
        assertThat(Sha256Digests.sha256Hex(bytes))
                .isEqualTo("90b691055d55b94fe5b3fb4b25ada6681824dd08848403433009aac8865aec4a");
        assertThat(Submission.decode(bytes)).isEqualTo(expected);
        assertThatThrownBy(() -> Submission.decode(Arrays.copyOf(bytes, bytes.length - 1)))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> Submission.decode(Arrays.copyOf(bytes, bytes.length + 1)))
                .isInstanceOf(StatusRuntimeException.class);
    }

    @Test
    void rejectsDuplicatePageCoordinatesAndMismatchedQueueEvidence() {
        var duplicate = new Page("second", 1, 2, 3, 5, ByteString.copyFromUtf8("other"));
        assertThatThrownBy(() -> input(List.of(PAGE, duplicate))).isInstanceOf(StatusRuntimeException.class);
        var candidate = new GenerationClient.Candidate(new GenerationClient.Position("tenant", "job", 100),
                ByteString.copyFrom(Sha256Digests.sha256().digest(input(List.of(PAGE)).canonical())), 8192);
        candidate.requireMatches(input(List.of(PAGE)));
        var altered = new Page("page", 1, 2, 3, 5, ByteString.copyFromUtf8("altered"));
        assertThatThrownBy(() -> candidate.requireMatches(input(List.of(altered))))
                .isInstanceOf(StatusRuntimeException.class);
        assertThatThrownBy(() -> input(List.of())).isInstanceOf(StatusRuntimeException.class);
    }
}
