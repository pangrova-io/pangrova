package org.pangrova.metastore.client;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;

import java.util.Map;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The two current-actor RPCs use the same wire result and must agree on each failure. */
final class ActorFailureAssertions {
    private ActorFailureAssertions() {}

    static void check(Consumer<ReadCurrentSourceActorResponse> read) {
        var cases = Map.of(
                Reason.PERMISSION_DENIED, Status.Code.PERMISSION_DENIED,
                Reason.DEADLINE, Status.Code.DEADLINE_EXCEEDED,
                Reason.CAPACITY, Status.Code.RESOURCE_EXHAUSTED,
                Reason.CONFLICT, Status.Code.ABORTED,
                Reason.UNSUPPORTED, Status.Code.UNIMPLEMENTED,
                Reason.CLOCK_REGRESSION, Status.Code.FAILED_PRECONDITION,
                Reason.STALE_ROUTE, Status.Code.FAILED_PRECONDITION,
                Reason.NO_QUORUM, Status.Code.UNAVAILABLE,
                Reason.ARCHIVE_UNAVAILABLE, Status.Code.UNAVAILABLE,
                Reason.UNAVAILABLE, Status.Code.UNAVAILABLE);
        cases.forEach((reason, code) -> assertCode(read, unavailable(reason.getNumber()), code));
        assertCode(read, unavailable(Reason.STALE_PUBLICATION_EPOCH.getNumber()), Status.Code.FAILED_PRECONDITION);
        assertCode(read, unavailable(0), Status.Code.DATA_LOSS);
        assertCode(read, unavailable(999), Status.Code.DATA_LOSS);
        assertCode(read, ReadCurrentSourceActorResponse.getDefaultInstance(), Status.Code.DATA_LOSS);
    }

    private static ReadCurrentSourceActorResponse unavailable(int reason) {
        return ReadCurrentSourceActorResponse.newBuilder().setUnavailable(
                SourceAuthorityUnavailable.newBuilder().setReasonValue(reason)).build();
    }

    private static void assertCode(Consumer<ReadCurrentSourceActorResponse> read, ReadCurrentSourceActorResponse reply,
            Status.Code expected) {
        var failure = assertThrows(StatusRuntimeException.class, () -> read.accept(reply));
        assertEquals(expected, failure.getStatus().getCode(), reply::toString);
    }
}
