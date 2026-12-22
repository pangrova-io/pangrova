package org.pangrova.server.coordinator.http.endpoint;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class ExternalIcebergIssuedReadProofResourceTest {
    private static final String DOMAIN = "e47a20c0-38d9-4d2d-8a89-540dd94b994c";
    private static final String INSTANCE = "329bf098-23f2-4b72-a36c-b4df0380848d";
    private static final WorkerRegistrationIdentity PEER = new WorkerRegistrationIdentity("worker", DOMAIN, INSTANCE);

    @Test
    void qualifiedExactSealReturnsNoContent() throws IOException {
        var seal = seal();
        var called = new AtomicInteger();
        try (var response = ExternalIcebergIssuedReadProofResource.verifyAuthenticated(
                new ByteArrayInputStream(seal.toByteArray()), PEER, (peer, original) -> {
                    assertEquals(PEER, peer);
                    assertEquals(seal, original);
                    called.incrementAndGet();
                })) {
            assertEquals(204, response.getStatus());
            assertFalse(response.hasEntity());
            assertEquals(1, called.get());
        }
    }

    @Test
    void malformedOversizedOrWrongProcessNeverReachesTaskVerifier() throws IOException {
        var seal = seal();
        var other = new WorkerRegistrationIdentity("worker", DOMAIN, "0d9dc845-aa16-49b1-972c-b4c73de9351b");
        ExternalIcebergIssuedReadProofResource.OriginalRead notCalled = (peer, original) -> {
            throw new AssertionError("Unaccepted proof must not consult task authority");
        };
        try (var malformed = ExternalIcebergIssuedReadProofResource.verifyAuthenticated(
                    new ByteArrayInputStream(new byte[] {1}), PEER, notCalled);
                var oversized = ExternalIcebergIssuedReadProofResource.verifyAuthenticated(
                    new ByteArrayInputStream(new byte[65_537]), PEER, notCalled);
                var wrong = ExternalIcebergIssuedReadProofResource.verifyAuthenticated(
                    new ByteArrayInputStream(seal.toByteArray()), other, notCalled)) {
            assertEquals(400, malformed.getStatus());
            assertEquals(413, oversized.getStatus());
            assertEquals(403, wrong.getStatus());
        }
    }

    @Test
    void deniedOriginalCannotReturnSuccessOrExposeTheTask() throws IOException {
        try (var response = ExternalIcebergIssuedReadProofResource.verifyAuthenticated(
                new ByteArrayInputStream(seal().toByteArray()), PEER, (peer, original) -> {
                    throw new IllegalStateException("original task no longer owns the V161 registration");
                })) {
            assertEquals(409, response.getStatus());
            assertFalse(response.hasEntity());
        }
    }

    private static TaskAdmissionSealRequest seal() {
        return TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setTaskId("task").setQueryOrJobId("query").setPlanEpoch(1)
                        .setControlEpoch(1).setFencingToken(1).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                                .setOwnerId("coordinator").setOwnerIncarnation("original").setFencingToken(1))
                        .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId(DOMAIN).setIncarnationId(INSTANCE)))
                .setDeadlineEpochMs(100).setCanonicalRequestChecksum(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
    }
}
