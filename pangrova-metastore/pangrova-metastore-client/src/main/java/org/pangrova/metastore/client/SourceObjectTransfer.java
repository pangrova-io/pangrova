package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

/** Separate Coordinator and provider channels share only the exact original operation. */
@Internal
public abstract sealed class SourceObjectTransfer<I extends SourceObjectTransfer.TransferIdentity,
        A extends SourceObjectTransfer.Action> permits SemanticDefinitionAuthorityClient, QualityResultAuthorityClient,
        MaterializationDefinitionClient, MaterializationSeedClient, OrdinaryIcebergSeedClient, OrdinaryIcebergAppendClient, StreamDefinitionClient, GeneratedPublicationClient {
    private static final int MAX_FRAME = 512 * 1024;
    private final RootEnrollmentRole role;
    private final SourceAuthorityEntered.Kind kind;
    final Channel channel;
    final ReadRoute route;
    private final String localCertificate;

    SourceObjectTransfer(Channel channel, MetaRoute route, String localCertificate,
            RootEnrollmentRole role, SourceAuthorityEntered.Kind kind) {
        this.role = role;
        this.kind = kind;
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.localCertificate = localCertificate;
        digestBytes(localCertificate);
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid object transfer route");
        }
    }

    public record ProviderActor(String certificate, long enrollmentRevision) {
        public ProviderActor {
            digestBytes(certificate);
            if (enrollmentRevision <= 0) throw new IllegalArgumentException("Invalid provider enrollment");
        }
    }

    public SourceAuthorityActorClient.VerifiedCurrentActor currentProviderActor(Instant deadline,
            MetaCallDeadline workflow) {
        return SourceAuthorityActorClient.read(channel, route, role, deadline, workflow);
    }

    public ProviderActor requireProviderActor(SourceAuthorityActorClient.VerifiedCurrentActor proof,
            MetaCallDeadline workflow) {
        proof.require(channel, route, role, workflow);
        if (!localCertificate.equals(proof.certificate())) throw invalid("Changed source object provider leaf");
        return new ProviderActor(proof.certificate(), proof.enrollmentRevision());
    }

    public sealed interface TransferIdentity permits Original, GeneratedPublicationClient.Intent {
        String coordinatorCertificate();
        ProviderActor provider();
    }

    public sealed interface Original extends TransferIdentity permits SemanticDefinitionAuthorityClient.Intent,
            QualityResultAuthorityClient.Intent, MaterializationDefinitionClient.Intent, StreamDefinitionClient.Intent, OrdinaryIcebergSeedClient.Intent, OrdinaryIcebergAppendClient.Slot {
        SourceCatalogIntentCodec.DdlOwner owner();

        @Override
        default String coordinatorCertificate() {
            return owner().coordinatorCertificate();
        }
    }

    public sealed interface Action permits Phase, SemanticDefinitionAuthorityClient.PublishVersion,
            MaterializationDefinitionClient.Change, StreamDefinitionClient.Control {
        int tag();
    }

    public sealed interface Phase extends Action permits Reserve, Start, Transferred {}

    public record Reserve() implements Phase {
        @Override public int tag() { return 1; }
    }

    public record Start() implements Phase {
        @Override public int tag() { return 2; }
    }

    public sealed interface Transferred extends Phase permits Ack, Verify, Commit {
        String startSha256();
        ExactObjectRevision original();
    }

    public record Ack(String startSha256, ExactObjectRevision original) implements Transferred {
        @Override public int tag() { return 3; }
    }

    public record Verify(String startSha256, ExactObjectRevision original) implements Transferred {
        @Override public int tag() { return 4; }
    }

    public record Commit(String startSha256, ExactObjectRevision original) implements Transferred {
        @Override public int tag() { return 5; }
    }

    public sealed interface MutationResult permits Entered, Committed, Unavailable {}

    public sealed interface ResolutionResult permits Missing, Committed, Unavailable {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason) implements MutationResult, ResolutionResult {}

    public record Missing(SourceAuthorityMissing observation) implements ResolutionResult {
        public Missing {
            observation = MetaWireCodec.snapshot(observation, SourceAuthorityMissing.parser());
        }
        @Override public SourceAuthorityMissing observation() { return observation.toBuilder().build(); }
    }

    public record Committed(SourceAuthorityMutationReceipt receipt) implements MutationResult, ResolutionResult {
        public Committed {
            receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
        }
        @Override public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }
    }

    /** Only the new committed START grants a single submission under the same workflow. */
    public static final class Entered implements MutationResult {
        private final TransferIdentity intent;
        private final Instant deadline;
        private final MetaCallDeadline workflow;
        private final String start;
        private final AtomicBoolean claimed = new AtomicBoolean();

        private Entered(TransferIdentity intent, Instant deadline, MetaCallDeadline workflow,
                SourceAuthorityMutationReceipt receipt) {
            this.intent = intent;
            this.deadline = deadline;
            this.workflow = workflow;
            this.start = HexFormat.of().formatHex(receipt.getIntentSha256().toByteArray());
        }

        /** Consume the grant for the same statement, deadline and provider call exactly once. */
        public String claimStart(TransferIdentity original, Instant originalDeadline, MetaCallDeadline originalWorkflow) {
            if (!intent.equals(original) || !deadline.equals(originalDeadline) || workflow != originalWorkflow) {
                throw new IllegalArgumentException("Changed source object START");
            }
            workflow.requireLive();
            if (!claimed.compareAndSet(false, true)) throw new IllegalStateException("START already claimed");
            workflow.requireLive();
            return start;
        }
    }

    abstract SourceAuthorityMutationRequest encode(ReadRoute selected, I intent, A action, Instant deadline);

    abstract SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, I intent, A action,
            SourceAuthorityMutationReceipt receipt);

    SourceAuthorityEntered.Kind entryKind(I intent){return kind;}

    private void requireChannel(I intent, A action) {
        // Coordinator-only transfers never borrow an external provider identity.
        boolean provider = role != RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR
                && (action instanceof Start || action instanceof Ack || action instanceof Verify);
        String expected = provider ? intent.provider().certificate() : intent.coordinatorCertificate();
        if (action instanceof Reserve && intent instanceof QualityResultAuthorityClient.Intent result
                && result.resultIssuer().isPresent()) {
            expected = result.resultIssuer().orElseThrow().certificateSha256();
        }
        if (!localCertificate.equals(expected)) throw Status.PERMISSION_DENIED.asRuntimeException();
    }

    /** Submit one original phase. Never retry the mutation after losing a reply. */
    public final MutationResult mutate(I intent, A action, Instant originalDeadline, MetaCallDeadline workflow) {
        requireChannel(intent, action);
        workflow.limit(originalDeadline);
        var request = encode(route, intent, action, originalDeadline);
        var reply = MetaClient.unary(channel, SourceAuthorityChecks.mutationMethod(MAX_FRAME),
                request, MAX_FRAME, workflow);
        return switch (reply.getResultCase()) {
            case RECEIPT -> new Committed(
                    checked(request, intent, action, reply.getReceipt()));
            case ENTERED -> {
                var entry = reply.getEntered();
                if (!(action instanceof Start) || entry.getKind() != entryKind(intent)
                        || !entry.hasReceipt()) throw invalid("Unexpected source object entry");
                yield new Entered(intent, originalDeadline, workflow,
                        checked(request, intent, action, entry.getReceipt()));
            }
            case UNAVAILABLE -> new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
            default -> throw invalid("Absent source object mutation result");
        };
    }

    /** Resolve an uncertain submission by its original request. Only a fresh START grants provider I/O. */
    public final MutationResult mutateOrResolve(I intent, A action, Instant deadline, MetaCallDeadline workflow) {
        if (action instanceof Start) throw new IllegalArgumentException("START requires a direct response");
        try {
            var result = mutate(intent, action, deadline, workflow);
            if (!(result instanceof Unavailable error)
                    || error.reason() != SourceAuthorityUnavailable.Reason.UNAVAILABLE) return result;
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) throw failure;
        }
        workflow.requireLive();
        var resolved = resolve(intent, action, deadline, deadline, workflow);
        if (resolved instanceof Committed committed) return committed;
        if (resolved instanceof Unavailable error) return error;
        return new Unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE);
    }

    /** Read the exact operation outcome without granting provider I/O on replay. */
    public final ResolutionResult resolve(I intent, A action, Instant originalDeadline, Instant statusDeadline,
            MetaCallDeadline workflow) {
        requireChannel(intent, action);
        workflow.limit(statusDeadline);
        var request = encode(route, intent, action, originalDeadline);
        var reply = MetaClient.unary(channel, SourceAuthorityChecks.resolutionMethod(MAX_FRAME),
                ResolveSourceAuthorityRequest.newBuilder().setOriginal(request)
                        .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(), MAX_FRAME, workflow);
        return switch (reply.getResultCase()) {
            case RECEIPT -> new Committed(
                    checked(request, intent, action, reply.getReceipt()));
            case MISSING -> new Missing(
                    SourceAuthorityChecks.requireMissing(request, statusDeadline, reply.getMissing()));
            case UNAVAILABLE -> new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
            default -> throw invalid("Absent source object resolution result");
        };
    }
}
