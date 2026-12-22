package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.RetainedStageFileAdmission;
import org.pangrova.protocol.stage.RetainedStageFileExchange;
import org.pangrova.protocol.stage.RetainedStageFileWindow;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.io.IOException;
import java.util.ArrayList;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerRetainedStageFileSourceTest {
    private static final String MIME = "application/octet-stream";

    @Test
    void exactOpenedClaimUsesOnlyItsOriginalCheckAndClose() throws Exception {
        var fixture = fixture();
        var calls = new ArrayList<String>();
        try (var claim = WorkerRetainedStageFileSource.bindOpenedClaim(
                fixture.opened(fixture.reference().uri()), fixture.window(), (path, original) -> {
                    assertThat(original).isEqualTo(fixture.window());
                    calls.add(path);
                })) {
            assertThat(claim.current().reference()).isEqualTo(fixture.reference());
            assertThat(calls).containsExactly(RetainedStageFileExchange.CHECK);
        }
        assertThat(calls).containsExactly(RetainedStageFileExchange.CHECK, RetainedStageFileExchange.CLOSE);
    }

    @Test
    void localBindingFailureClosesOnlyTheOriginalClaimAndPreservesCloseFailure() {
        var fixture = fixture();
        var calls = new ArrayList<String>();
        var lostClose = new IOException("Original claim close outcome unknown");
        assertThatThrownBy(() -> WorkerRetainedStageFileSource.bindOpenedClaim(
                fixture.opened("unreadable-local-locator"), fixture.window(), (path, original) -> {
                    assertThat(original).isEqualTo(fixture.window());
                    calls.add(path);
                    throw lostClose;
                })).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Managed FILE exact locator is not canonical")
                .satisfies(failure -> assertThat(failure.getSuppressed()).containsExactly(lostClose));
        assertThat(calls).containsExactly(RetainedStageFileExchange.CLOSE);
    }

    @Test
    void anUnconfirmedOriginalClaimDoesNotSendARelease() {
        var fixture = fixture();
        var another = fixture.admission().window(UUID.randomUUID());
        assertThatThrownBy(() -> WorkerRetainedStageFileSource.bindOpenedClaim(
                fixture.opened(fixture.reference().uri()), another, (path, original) -> {
                    throw new AssertionError("No original claim was confirmed");
                })).isInstanceOf(IOException.class).hasMessageContaining("original window");
    }

    private static Fixture fixture() {
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex("data"), 20);
        var reference = new ExactManagedFileReference(UUID.randomUUID(), UUID.randomUUID(), object,
                MIME, "a".repeat(64));
        var worker = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var attempt = TaskAttemptId.newBuilder().setTaskId("retained-file-read").setQueryOrJobId("query")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1).setWorkerExecutionIdentity(worker.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("process").setFencingToken(7));
        var draft = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(100).build();
        var identity = new RetainedStageFileAdmission.Identity(new SourceCatalogDeployment("catalog", "inc", 1),
                new SourceTableKey("tenant", new SchemaTableName("db", "records")),
                new SourceRetentionIdentity(3, "b".repeat(64), "c".repeat(64), "d".repeat(64)), "data",
                reference.publicationId(), Sha256Digests.sha256Hex(reference.uri()), object.checksum(),
                new ExactObjectRevision(StorageType.OSS, "e".repeat(64), "files/object", "original", 20), 1, 7);
        var admission = new RetainedStageFileAdmission(draft.toBuilder()
                .setCanonicalRequestChecksum(RetainedStageFileAdmission.checksum(draft, identity)).build(), identity);
        return new Fixture(reference, admission, admission.window(UUID.randomUUID()));
    }

    private record Fixture(ExactManagedFileReference reference, RetainedStageFileAdmission admission,
            RetainedStageFileWindow window) {
        RetainedStageFileExchange.Opened opened(String locator) {
            return new RetainedStageFileExchange.Opened(window, admission.seal().toByteArray(), admission.identity(),
                    locator, MIME);
        }
    }
}
