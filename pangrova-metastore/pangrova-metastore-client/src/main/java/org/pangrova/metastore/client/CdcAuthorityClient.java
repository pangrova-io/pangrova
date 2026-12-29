package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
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
    }

    public sealed interface Result permits Confirmed, Refused, Unknown {}

    public record Confirmed(Instant observedAt) implements Result {}

    public record Refused(Reason reason) implements Result {}

    public record Unknown() implements Result {}

    private static byte[] uuid(UUID id) {
        return ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array();
    }

    static SourceAuthorityMutationRequest original(ReadRoute route, Command command,
            SourceCoordinatorActor actor, Instant deadline) {
        var operation = ByteString.copyFrom(hash(ascii("PANGROVA-CDC-LEASE-V1\0"), encode(out -> {
            text(out, command.tenant(), 1024);
            text(out, command.principal(), 1024);
            out.write(uuid(command.requestId()));
        })));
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
        var result = receipt.getCdc();
        if (!result.hasObservedAt() || !result.getStreamId().equals(ByteString.copyFrom(uuid(command.streamId())))
                || result.getRegistered() != command.registration().isPresent()) {
            throw invalid("Mismatched CDC receipt");
        }
        Instant observed = MetaWireCodec.decodeInstant(result.getObservedAt());
        if (!observed.isBefore(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()))) {
            throw invalid("CDC operation exceeded its original deadline");
        }
        return new Confirmed(observed);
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
