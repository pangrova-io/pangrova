package org.pangrova.metastore.client;

import io.grpc.StatusRuntimeException;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;

import java.time.Instant;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** Only an original ENTERED reply grants permission for an external effect. */
final class SourceEffectPermit {
    private static final int MAX_FRAME = 64 * 1024;

    private SourceEffectPermit() {}

    static void enter(SourceMutationCall<Boolean> mutation, SourceAuthorityEntered.Kind kind,
            Instant deadline, MetaCallDeadline workflow) {
        workflow.limit(deadline);
        try {
            var response = MetaClient.unary(mutation.channel(), SourceAuthorityChecks.mutationMethod(MAX_FRAME),
                    mutation.request(),
                    mutation.maxRequestBytes(), workflow);
            if (response.hasEntered()) {
                var permit = response.getEntered();
                if (permit.getKind() != kind || !permit.hasReceipt()) {
                    throw invalid("Unexpected source permission");
                }
                mutation.confirmed().apply(permit.getReceipt());
                workflow.requireLive();
                return;
            }
            if (response.hasReceipt()) {
                mutation.confirmed().apply(response.getReceipt());
                throw new IllegalStateException("Original source permission was already issued");
            }
            if (!response.hasUnavailable()
                    || SourceAuthorityChecks.requireReason(response.getUnavailable()) != Reason.UNAVAILABLE) {
                throw new IllegalStateException("Source entry refused");
            }
        } catch (StatusRuntimeException failure) {
            if (!SourceAuthorityChecks.unknownAck(failure.getStatus().getCode())) throw failure;
        }
        // Lookup can confirm START. Replaying the immutable receipt cannot authorize new I/O.
        var statusDeadline = SourceAuthorityChecks.statusDeadline(deadline, workflow);
        if (mutation.resolve(statusDeadline, workflow)) {
            throw new IllegalStateException("Original source entry was committed without delivery of its permit");
        }
        throw new IllegalStateException("Source entry remains unconfirmed");
    }
}
