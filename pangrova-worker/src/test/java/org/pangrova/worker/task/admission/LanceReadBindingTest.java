package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract;
import org.pangrova.protocol.catalog.ProtectedLanceTaskContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LanceReadBindingTest {
    private static final String DATASET = "s3://bucket/warehouse/t.lance";
    private static final ByteString SCOPE = ByteString.copyFrom(HexFormat.of().parseHex("a1".repeat(32)));
    private static final ByteString APPROVAL = OrdinaryLanceScalarTaskContract.MARKER.concat(ByteString.copyFromUtf8("original"));
    private static final TaskRequest TASK = task();
    private static final LanceReadObjectReceipt PART = receipt("data/v1.lance", "v1");

    @Test
    void aWholeTableApprovalCannotEnterTheOssIndexReader() {
        assertThrows(SecurityException.class, () -> new OrdinaryLanceOriginal.Btree(TASK, APPROVAL, () -> {}));
    }

    @Test
    void originalSealIncludesSubjectAndAttemptAndCannotBeReplacedWithAnotherApproval() {
        var read = new OrdinaryLanceOriginal.Table(binding(APPROVAL, List.of(PART)), () -> {});
        var original = read.binding();
        var issued = CanonicalTaskAdmissionSeals.create(TASK);
        assertEquals(issued.getCanonicalRequestChecksum().getDigest(), original.requireIssued(issued, APPROVAL, DATASET));
        var changedUser = TASK.toBuilder().setSecurity(TASK.getSecurity().toBuilder().setPrincipal("other")).build();
        var changedWorker = TASK.toBuilder().setAttempt(TASK.getAttempt().toBuilder().setWorkerExecutionIdentity(
                TASK.getAttempt().getWorkerExecutionIdentity().toBuilder()
                        .setIncarnationId("00000000-0000-0000-0000-000000000003"))).build();
        for (var task : List.of(changedUser, changedWorker)) {
            var different = CanonicalTaskAdmissionSeals.create(task);
            assertThrows(SecurityException.class, () -> original.requireIssued(different, APPROVAL, DATASET));
        }
        assertThrows(SecurityException.class, () -> original.requireIssued(issued, APPROVAL.concat(APPROVAL), DATASET));
        assertThrows(SecurityException.class, () -> original.requireIssued(issued, APPROVAL, DATASET + ".new"));
    }

    @Test
    void protectedProjectionCannotBeUsedAsAnOrdinaryReadOrExpandedBeyondItsPolicy() {
        var selected = binding(ProtectedLanceTaskContract.MARKER.concat(APPROVAL), List.of(PART));
        new ProtectedLanceOriginal(selected, Map.of("count", 0), () -> {});
        assertThrows(SecurityException.class, () -> new OrdinaryLanceOriginal.Table(selected, () -> {}));
        assertThrows(SecurityException.class, () -> new ProtectedLanceOriginal(selected, Map.of("other", 0), () -> {}));
    }

    @Test
    void exactObjectKeysAreUniqueAndCannotEscapeTheOriginalDataset() {
        assertThrows(SecurityException.class, () -> binding(APPROVAL, List.of(PART, receipt("data/v1.lance", "v2"))));
        var other = PART.toBuilder().setRevision(PART.getRevision().toBuilder()
                .setObjectKey("warehouse/other.lance/data/v1.lance")).build();
        var selected = binding(APPROVAL, List.of(other));
        assertThrows(SecurityException.class, () -> selected.requireIssued(selected.issued(), APPROVAL, DATASET));
    }

    private static LanceReadBinding binding(ByteString approval, List<LanceReadObjectReceipt> data) {
        return new LanceReadBinding(CanonicalTaskAdmissionSeals.create(TASK), approval, 1, SCOPE,
                List.of("count"), ProtocolChecksums.sha256(approval).getDigest(),
                receipt("_pangrova/prepared/" + "a".repeat(64) + ".manifest", "manifest-v1"), data);
    }

    private static LanceReadObjectReceipt receipt(String path, String version) {
        var revision = new ExactObjectRevision(StorageType.S3, HexFormat.of().formatHex(SCOPE.toByteArray()),
                "warehouse/t.lance/" + path, version, 1);
        return LanceReadObjectReceipt.newBuilder().setRelativePath(path).setRevision(ObjectRevisionCodec.encode(revision))
                .setContentSha256(ProtocolChecksums.sha256(new byte[] {1})).build();
    }

    private static TaskRequest task() {
        var request = CanonicalTaskRequestTestFixture.builder("scalar-read", "query", 0, 0,
                TaskKind.TASK_KIND_READ, new byte[] {1});
        var worker = new WorkerExecutionIdentity("00000000-0000-0000-0000-000000000001",
                "00000000-0000-0000-0000-000000000002");
        return request.setAttempt(request.getAttempt().toBuilder().setWorkerExecutionIdentity(worker.toProto())).build();
    }
}
