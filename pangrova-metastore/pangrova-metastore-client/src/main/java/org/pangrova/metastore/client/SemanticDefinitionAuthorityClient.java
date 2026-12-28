package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Scope;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Source;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

/** Separate Coordinator and provider channels share only the exact original operation. */
@Internal
public final class SemanticDefinitionAuthorityClient {
    private static final int MAX_FRAME = 512 * 1024;
    private static final RootEnrollmentRole ROLE = RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_SEMANTIC_DEFINITION_PROVIDER;
    private final Channel channel;
    private final ReadRoute route;
    private final String localCertificate;

    SemanticDefinitionAuthorityClient(Channel channel, MetaRoute route, String localCertificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.localCertificate = localCertificate;
        digestBytes(localCertificate);
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid Semantic View source route");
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
        return SourceAuthorityActorClient.read(channel, route, ROLE, deadline, workflow);
    }

    public ProviderActor requireProviderActor(SourceAuthorityActorClient.VerifiedCurrentActor proof,
            MetaCallDeadline workflow) {
        proof.require(channel, route, ROLE, workflow);
        if (!localCertificate.equals(proof.certificate())) throw invalid("Changed Semantic View provider leaf");
        return new ProviderActor(proof.certificate(), proof.enrollmentRevision());
    }

    public sealed interface Operation permits Create, Publish {}

    public record Create(ExactObjectRevision.Target target, boolean ifNotExists, ProviderActor actor)
            implements Operation {
        public Create {
            Objects.requireNonNull(actor);
            if (target.sizeBytes() <= 0 || target.sizeBytes() > 1024 * 1024) {
                throw new IllegalArgumentException("Invalid Semantic View definition size");
            }
        }
    }

    public record Publish(OptionalLong expectedEpoch) implements Operation {
        public Publish {
            if (expectedEpoch.isPresent()
                    && (expectedEpoch.getAsLong() <= 0 || expectedEpoch.getAsLong() == Long.MAX_VALUE)) {
                throw new IllegalArgumentException("Invalid Semantic View publication epoch");
            }
        }
    }

    public record Intent(String queryId, SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256,
            Scope scope, String view, long version, String definitionSha256, List<Source> sources,
            Operation operation) {
        public Intent {
            Objects.requireNonNull(scope);
            Objects.requireNonNull(operation);
            SemanticViewAuthorityClient.identifier(view);
            digestBytes(definitionSha256);
            digestBytes(acceptanceSha256);
            sources = List.copyOf(sources);
            if (!owner.anchor().executionId().equals(queryId) || version <= 0
                    || operation instanceof Create create && (sources.isEmpty()
                    || create.actor().certificate().equals(owner.coordinatorCertificate()))
                    || operation instanceof Publish && !sources.isEmpty()) {
                throw new IllegalArgumentException("Invalid Semantic View original intent");
            }
            for (int i = 1; i < sources.size(); i++) {
                if (SemanticViewAuthorityClient.DEPENDENCIES.compare(sources.get(i - 1), sources.get(i)) >= 0) {
                    throw new IllegalArgumentException("Unordered Semantic View dependencies");
                }
            }
        }
    }

    public sealed interface Action permits Reserve, Start, Transferred, PublishVersion {
        int tag();
    }

    public record Reserve() implements Action {
        @Override public int tag() { return 1; }
    }

    public record Start() implements Action {
        @Override public int tag() { return 2; }
    }

    public sealed interface Transferred extends Action permits Ack, Verify, Commit {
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

    public record PublishVersion() implements Action {
        @Override public int tag() { return 6; }
    }

    public static String statementSha256(Intent intent) {
        return SemanticDefinitionIntentCodec.statementSha256(intent);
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
        private final Intent intent;
        private final Instant deadline;
        private final MetaCallDeadline workflow;
        private final String start;
        private final AtomicBoolean claimed = new AtomicBoolean();

        private Entered(Intent intent, Instant deadline, MetaCallDeadline workflow,
                SourceAuthorityMutationReceipt receipt) {
            this.intent = intent;
            this.deadline = deadline;
            this.workflow = workflow;
            this.start = HexFormat.of().formatHex(receipt.getIntentSha256().toByteArray());
        }

        /** Consume the grant for the same statement, deadline and provider call exactly once. */
        public String claimStart(Intent original, Instant originalDeadline, MetaCallDeadline originalWorkflow) {
            if (!intent.equals(original) || !deadline.equals(originalDeadline) || workflow != originalWorkflow) {
                throw new IllegalArgumentException("Changed Semantic View START");
            }
            workflow.requireLive();
            if (!claimed.compareAndSet(false, true)) throw new IllegalStateException("START already claimed");
            workflow.requireLive();
            return start;
        }
    }

    private void requireChannel(Intent intent, Action action) {
        boolean provider = action instanceof Start || action instanceof Ack || action instanceof Verify;
        String expected = provider && intent.operation() instanceof Create create
                ? create.actor().certificate() : intent.owner().coordinatorCertificate();
        if (!localCertificate.equals(expected)) throw Status.PERMISSION_DENIED.asRuntimeException();
    }

    /** Submit one original phase. Never retry the mutation after losing a reply. */
    public MutationResult mutate(Intent intent, Action action, Instant originalDeadline, MetaCallDeadline workflow) {
        requireChannel(intent, action);
        workflow.limit(originalDeadline);
        var request = SemanticDefinitionIntentCodec.request(route, intent, action, originalDeadline);
        var reply = MetaClient.unary(channel, SourceAuthorityChecks.mutationMethod(MAX_FRAME),
                request, MAX_FRAME, workflow);
        return switch (reply.getResultCase()) {
            case RECEIPT -> new Committed(
                    SemanticDefinitionIntentCodec.checked(request, intent, action, reply.getReceipt()));
            case ENTERED -> {
                var entry = reply.getEntered();
                if (!(action instanceof Start) || entry.getKind() != SourceAuthorityEntered.Kind.SEMANTIC
                        || !entry.hasReceipt()) throw invalid("Unexpected Semantic View entry");
                yield new Entered(intent, originalDeadline, workflow,
                        SemanticDefinitionIntentCodec.checked(request, intent, action, entry.getReceipt()));
            }
            case UNAVAILABLE -> new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
            default -> throw invalid("Absent Semantic View mutation result");
        };
    }

    /** Read the exact operation outcome without granting provider I/O on replay. */
    public ResolutionResult resolve(Intent intent, Action action, Instant originalDeadline, Instant statusDeadline,
            MetaCallDeadline workflow) {
        requireChannel(intent, action);
        workflow.limit(statusDeadline);
        var request = SemanticDefinitionIntentCodec.request(route, intent, action, originalDeadline);
        var reply = MetaClient.unary(channel, SourceAuthorityChecks.resolutionMethod(MAX_FRAME),
                ResolveSourceAuthorityRequest.newBuilder().setOriginal(request)
                        .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(), MAX_FRAME, workflow);
        return switch (reply.getResultCase()) {
            case RECEIPT -> new Committed(
                    SemanticDefinitionIntentCodec.checked(request, intent, action, reply.getReceipt()));
            case MISSING -> new Missing(
                    SourceAuthorityChecks.requireMissing(request, statusDeadline, reply.getMissing()));
            case UNAVAILABLE -> new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
            default -> throw invalid("Absent Semantic View resolution result");
        };
    }
}
