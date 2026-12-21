package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ExternalIcebergIssuedReadVerifierTest {
    @Test
    void exactLocatorBindsWholeOriginalRequestRatherThanOnlyAttempt() {
        // This is only the deterministic locator comparison, not a qualified task or a TLS fixture.
        var original = TaskRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder()
                .setQueryOrJobId("query").setTaskId("task")).setDeadlineEpochMs(100)
                .addSplits(DataSplit.newBuilder().setSplitId("original")).build();
        var locator = TaskAdmissionSealRequest.newBuilder().setAttempt(original.getAttempt())
                .setProtocol(original.getProtocol()).setDeadlineEpochMs(original.getDeadlineEpochMs())
                .setCanonicalRequestChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))).build();

        assertDoesNotThrow(() -> ExternalIcebergIssuedReadVerifier.requireExactLocator(original, locator));
        assertThrows(IllegalStateException.class, () -> ExternalIcebergIssuedReadVerifier.requireExactLocator(
                original, locator.toBuilder().setDeadlineEpochMs(101).build()));
        var changed = original.toBuilder().setSplits(0, DataSplit.newBuilder().setSplitId("different")).build();
        assertThrows(IllegalStateException.class, () -> ExternalIcebergIssuedReadVerifier.requireExactLocator(
                changed, locator));
    }
}
