package org.pangrova.protocol.stage;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedStageFileAdmissionTest {
    @Test
    void issuedWindowBindsOriginalSnapshotFileObjectExtentAndWorker() {
        var deployment = new SourceCatalogDeployment("catalog", "incarnation", 1);
        var table = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        var snapshot = new SourceRetentionIdentity(3, "a".repeat(64), "b".repeat(64), "c".repeat(64));
        UUID file = UUID.randomUUID();
        var selected = new ExactObjectRevision(StorageType.OSS, "d".repeat(64), "files/object", "original", 20);
        var member = new RetainedStageFileAdmission.Identity(deployment, table, snapshot, "data", file,
                "e".repeat(64), "f".repeat(64), selected, 1, 7);
        var worker = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var task = TaskAttemptId.newBuilder().setTaskId("stage-file-task").setQueryOrJobId("query")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1).setWorkerExecutionIdentity(worker.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("process").setFencingToken(7));
        var draft = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(task).setDeadlineEpochMs(100).build();
        var seal = draft.toBuilder()
                .setCanonicalRequestChecksum(RetainedStageFileAdmission.checksum(draft, member)).build();
        var original = new RetainedStageFileAdmission(seal, member);
        var window = original.window(UUID.randomUUID());
        assertThat(window.offset()).isOne();
        assertThat(window.bytes()).isEqualTo(7);
        var next = new ExactObjectRevision(StorageType.OSS, selected.scopeSha256(), selected.objectKey(), "next", 20);
        var otherSnapshot = new SourceRetentionIdentity(4, snapshot.membershipId(), snapshot.manifestSha256(),
                snapshot.schemaSha256());
        for (var mismatch : List.of(
                new RetainedStageFileAdmission.Identity(deployment, table, snapshot, "data", file,
                        member.locatorSha256(), member.contentSha256(), selected, 2, 7),
                new RetainedStageFileAdmission.Identity(deployment, table, snapshot, "data", file,
                        member.locatorSha256(), member.contentSha256(), next, 1, 7),
                new RetainedStageFileAdmission.Identity(deployment, table, otherSnapshot, "data", file,
                        member.locatorSha256(), member.contentSha256(), selected, 1, 7))) {
            assertThatThrownBy(() -> new RetainedStageFileAdmission(seal, mismatch))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new RetainedStageFileAdmission(seal.toBuilder().setAttempt(task
                .setWorkerExecutionIdentity(new WorkerExecutionIdentity(worker.admissionDomainId(),
                        UUID.randomUUID().toString()).toProto())).build(), member))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
