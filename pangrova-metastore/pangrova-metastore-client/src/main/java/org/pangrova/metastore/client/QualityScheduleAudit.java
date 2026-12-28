package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One immutable observation of an interrupted timer. It does not admit or retry a query. */
@Internal
public final class QualityScheduleAudit {
    private static final int MAX_FRAME = 16 * 1024;
    private static final byte[] DOMAIN = ascii("PANGROVA-META-QUALITY-AUDIT-V17\0");

    private QualityScheduleAudit() {}

    public enum Report {
        SKIPPED(1), UNCONFIRMED(2), REJECTED(3);
        private final int code;

        Report(int code) { this.code = code; }
    }

    public enum Observation {
        RETIRED, INACTIVE, ABSENT, FROZEN, PENDING, CLOSED, ACCEPTED, FAILED, CANCELLED, FINISHED;

        static Observation decode(int code) {
            return switch (code) {
                case 1 -> RETIRED;
                case 2 -> INACTIVE;
                case 3 -> ABSENT;
                case 4 -> FROZEN;
                case 5 -> PENDING;
                case 6 -> CLOSED;
                case 7 -> ACCEPTED;
                case 8 -> FAILED;
                case 9 -> CANCELLED;
                case 10 -> FINISHED;
                default -> throw invalid("Unknown quality audit evidence");
            };
        }
    }

    public record Receipt(Observation observation, long evidenceRevision, long appliedRevision, Instant observedAt) {}

    record Original(long epoch, String tenant, UUID table, long ruleId, Instant scheduledAt, Report report) {
        private byte[] occurrence() {
            return digestBytes(SourceIssuerIntentCodec.scheduledRunKey(tenant, ruleId, scheduledAt));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, CoordinatorProcessFence holder,
                CurrentCoordinatorEnrollment enrollment, Instant deadline) {
            if (epoch <= 0 || !enrollment.hasIdentity() || !enrollment.getIdentity().equals(holder.getIdentity())
                    || enrollment.getEnrollmentRevision() <= 0 || table.equals(new UUID(0, 0))) {
                throw new IllegalArgumentException("Invalid quality schedule authority");
            }
            var operation = ByteString.copyFrom(hash(DOMAIN, encode(out -> {
                out.write(occurrence());
                out.writeLong(epoch);
            })));
            var body = encode(out -> {
                var certificate = enrollment.getCertificateSha256().toByteArray();
                SourceAuthorityChecks.requireNonzeroDigest(certificate, "Coordinator certificate");
                out.write(certificate);
                out.writeLong(enrollment.getEnrollmentRevision());
                CoordinatorMembershipIntentCodec.fence(out, holder);
                out.writeLong(epoch);
                text(out, tenant, 256);
                out.writeLong(table.getMostSignificantBits());
                out.writeLong(table.getLeastSignificantBits());
                out.writeLong(ruleId);
                out.writeLong(scheduledAt.getEpochSecond());
                out.writeByte(report.code);
            });
            var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_QUALITY_AUDIT_VALUE,
                    operation, body, deadline);
            return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                    .setQualityAudit(command.envelope()).build();
        }

        Receipt checked(SourceAuthorityMutationRequest request, SourceAuthorityMutationReceipt receipt) {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            var fact = receipt.getQualityAudit();
            if (!receipt.hasQualityAudit() || !fact.hasObservedAt() || fact.getRuleId() != ruleId
                    || fact.getEpoch() != epoch || fact.getReport() != report.code
                    || fact.getScheduledEpochSecond() != scheduledAt.getEpochSecond()
                    || !fact.getOccurrenceSha256().equals(ByteString.copyFrom(occurrence()))
                    || fact.getEvidenceRevision() < ruleId
                    || fact.getEvidenceRevision() >= receipt.getAppliedRevision()) {
                throw invalid("Changed quality audit receipt");
            }
            var when = ReadObservationChecks.requireInstant(fact.getObservedAt(), "Invalid quality audit time");
            if (when.getNano() % 1000 != 0 || when.isBefore(scheduledAt)
                    || !when.isBefore(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()))) {
                throw invalid("Invalid quality audit time");
            }
            return new Receipt(Observation.decode(fact.getObserved()), fact.getEvidenceRevision(),
                    receipt.getAppliedRevision(), when);
        }
    }

    static Receipt submit(Channel channel, Original original, SourceAuthorityMutationRequest request,
            Instant deadline, MetaCallDeadline budget) {
        budget.limit(deadline);
        var dispatched = new AtomicBoolean();
        try {
            var reply = MetaUnaryInvoker.invoke(channel, SourceAuthorityChecks.mutationMethod(MAX_FRAME),
                    request, MAX_FRAME, budget, () -> dispatched.set(true));
            if (reply.hasReceipt()) return original.checked(request, reply.getReceipt());
            if (!reply.hasUnavailable()) throw invalid("Missing quality audit disposition");
            var reason = SourceAuthorityChecks.requireReason(reply.getUnavailable());
            if (reason != SourceAuthorityUnavailable.Reason.DEADLINE
                    && reason != SourceAuthorityUnavailable.Reason.UNAVAILABLE) {
                throw new IllegalStateException("Quality audit declined: " + reason);
            }
        } catch (StatusRuntimeException failure) {
            if (!dispatched.get() || !SourceAuthorityChecks.unknownAck(failure.getStatus().getCode())) {
                throw failure;
            }
        }
        if (Thread.currentThread().isInterrupted() || Context.current().isCancelled()) {
            throw new IllegalStateException("Quality audit cancelled without a receipt");
        }
        var status = SourceAuthorityChecks.statusDeadline(deadline, budget);
        budget.limit(status);
        var resolved = MetaClient.unary(channel, SourceAuthorityChecks.resolutionMethod(MAX_FRAME),
                ResolveSourceAuthorityRequest.newBuilder().setOriginal(request)
                        .setStatusDeadline(MetaWireCodec.encodeInstant(status)).build(), MAX_FRAME, budget);
        if (resolved.hasReceipt()) return original.checked(request, resolved.getReceipt());
        if (resolved.hasMissing()) {
            SourceAuthorityChecks.requireMissing(request, status, resolved.getMissing());
        } else if (resolved.hasUnavailable()) {
            SourceAuthorityChecks.requireReason(resolved.getUnavailable());
        } else {
            throw invalid("Missing quality audit status");
        }
        throw new IllegalStateException("Quality audit is unconfirmed");
    }
}
