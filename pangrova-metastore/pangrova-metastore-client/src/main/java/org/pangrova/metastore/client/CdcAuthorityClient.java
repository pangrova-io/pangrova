package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One original command per CDC consumer registration or heartbeat. */
@Internal
public final class CdcAuthorityClient {
    private static final int MAX_FRAME = 64 * 1024;
    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    CdcAuthorityClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw invalid("CDC requires the source authority");
        }
    }

    public record Registration(String consumer, int concurrent, long pendingBytes) {
        public Registration {
            if (consumer == null || consumer.isBlank() || concurrent <= 0 || pendingBytes <= 0) {
                throw invalid("Invalid CDC registration");
            }
        }
    }

    public record Command(String tenant, String principal, UUID requestId, UUID streamId,
                          Optional<Registration> registration) {
        public Command {
            Objects.requireNonNull(tenant);
            Objects.requireNonNull(principal);
            Objects.requireNonNull(requestId);
            Objects.requireNonNull(streamId);
            Objects.requireNonNull(registration);
        }

        /** The request identifies one registration. Changed limits must conflict under the same key. */
        public static Command register(String tenant, String principal, UUID requestId, Registration registration) {
            return new Command(tenant, principal, requestId, registrationId(tenant, principal, requestId),
                    Optional.of(registration));
        }
    }

    public sealed interface Result permits Confirmed, Refused, Unknown {}

    public record Confirmed(Instant observedAt) implements Result {}

    public record Refused(Reason reason) implements Result {}

    public record Unknown() implements Result {}

    private static byte[] uuid(UUID id) {
        return ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array();
    }

    private static byte[] operation(String tenant, String principal, UUID requestId) {
        return hash(ascii("PANGROVA-CDC-LEASE-V1\0"), encode(out -> {
            text(out, tenant, 1024);
            text(out, principal, 1024);
            out.write(uuid(requestId));
        }));
    }

    private static UUID registrationId(String tenant, String principal, UUID requestId) {
        byte[] id = operation(tenant, principal, requestId);
        id[6] = (byte) ((id[6] & 0x0f) | 0x80);
        id[8] = (byte) ((id[8] & 0x3f) | 0x80);
        var bytes = ByteBuffer.wrap(id);
        return new UUID(bytes.getLong(), bytes.getLong());
    }

    static SourceAuthorityMutationRequest original(ReadRoute route, Command command,
            SourceCoordinatorActor actor, Instant deadline) {
        var operation = ByteString.copyFrom(operation(command.tenant(), command.principal(), command.requestId()));
        byte[] body = encode(out -> {
            actor.write(out);
            text(out, command.tenant(), 1024);
            text(out, command.principal(), 1024);
            out.write(uuid(command.streamId()));
            out.writeBoolean(command.registration().isPresent());
            if (command.registration().isPresent()) {
                var row = command.registration().orElseThrow();
                text(out, row.consumer(), 1024);
                out.writeInt(row.concurrent());
                out.writeLong(row.pendingBytes());
            }
        });
        var encoded = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_CDC_VALUE, operation, body, deadline);
        return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                .setCdc(encoded.envelope()).build();
    }

    static Confirmed checked(SourceAuthorityMutationRequest request, Command command,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        return outcome(command, receipt);
    }

    private static Confirmed outcome(Command command, SourceAuthorityMutationReceipt receipt) {
        var result = receipt.getCdc();
        if (!receipt.hasCdc() || !result.hasObservedAt()
                || !result.getStreamId().equals(ByteString.copyFrom(uuid(command.streamId())))
                || result.getRegistered() != command.registration().isPresent()) {
            throw invalid("Mismatched CDC receipt");
        }
        Instant observed = ReadObservationChecks.requireInstant(result.getObservedAt(), "Invalid CDC observation");
        if (!observed.isBefore(ReadObservationChecks.requireInstant(
                receipt.getOriginalDeadline(), "Invalid original CDC deadline"))) {
            throw invalid("CDC operation exceeded its original deadline");
        }
        return new Confirmed(observed);
    }

    /** Only Meta can match an older actor and deadline to the same authorized HTTP request. */
    static Confirmed projected(SourceAuthorityMutationRequest probe, Command command,
            SourceAuthorityMutationReceipt receipt) {
        if (!receipt.getOperationId().equals(probe.getOperationId())
                || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() <= 0
                || !receipt.hasOriginalDeadline() || receipt.getIntentSha256().size() != 32
                || receipt.getIntentSha256().equals(ByteString.copyFrom(new byte[32]))) {
            throw invalid("Invalid original CDC request receipt");
        }
        var result = outcome(command, receipt);
        if (!result.observedAt().isBefore(MetaWireCodec.decodeInstant(probe.getAbsoluteDeadline()))
                || result.observedAt().isAfter(Instant.now())) throw invalid("Future CDC receipt");
        return result;
    }

    /** Empty means an authenticated, current absence of this exact request. */
    private Optional<Result> status(SourceAuthorityMutationRequest request, Command command, Instant deadline,
            MetaCallDeadline workflow) {
        workflow.requireLive();
        var read = ResolveSourceAuthorityRequest.newBuilder().setOriginal(request).setCdcRequestStatus(true)
                .setCdcRequestId(ByteString.copyFrom(uuid(command.requestId())))
                .setStatusDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var response = MetaClient.unary(channel, SourceAuthorityChecks.resolutionMethod(MAX_FRAME),
                read, MAX_FRAME, workflow);
        return switch (response.getResultCase()) {
            case RECEIPT -> Optional.of(projected(request, command, response.getReceipt()));
            case MISSING -> {
                SourceAuthorityChecks.requireMissing(request, deadline, response.getMissing());
                yield Optional.empty();
            }
            case UNAVAILABLE -> {
                var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
                yield Optional.of(reason == Reason.CONFLICT || reason == Reason.PERMISSION_DENIED
                        ? new Refused(reason) : new Unknown());
            }
            default -> throw invalid("Missing CDC request status");
        };
    }

    /** HTTP retries are read first, including retries served by a different Coordinator. */
    public Result submitRequest(Command command, SourceCoordinatorActor actor,
            Instant deadline, MetaCallDeadline workflow, Runnable requireCurrent) {
        if (!certificate.equals(ByteString.copyFrom(actor.certificateSha256()))) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        if (command.registration().isPresent() && !command.streamId().equals(
                registrationId(command.tenant(), command.principal(), command.requestId()))) {
            throw invalid("Registration must use its original CDC request identity");
        }
        workflow.limit(deadline);
        var request = original(route, command, actor, deadline);
        requireCurrent.run();
        var existing = status(request, command, deadline, workflow);
        requireCurrent.run();
        if (existing.isPresent()) return existing.orElseThrow();
        var result = submit(command, actor, deadline, workflow);
        if (result instanceof Refused refused && refused.reason() == Reason.CONFLICT) {
            requireCurrent.run();
            result = status(request, command, deadline, workflow).orElse(refused);
        }
        requireCurrent.run();
        return result;
    }

    /** Submit once and resolve an ambiguous outcome from the original receipt. */
    public Result submit(Command command, SourceCoordinatorActor actor,
            Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(ByteString.copyFrom(actor.certificateSha256()))) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        var request = original(route, command, actor, deadline);
        return new SourceMutationCall<Result>(channel, request, row -> checked(request, command, row),
                Refused::new, new Unknown()).mutate(deadline, workflow);
    }
}
