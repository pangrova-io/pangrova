package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedTransfer;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.ReservationAttempt;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EncodedJournalIntent;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.ProviderActor;
import org.pangrova.metastore.client.QueryJournalIntentCodec.ProviderEvent;
import org.pangrova.metastore.client.QueryJournalIntentCodec.Selector;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalFields;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.QueryJournalProviderPolicyObservation;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPhase;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPurpose;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.SqlSessionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;

/** Publishes one accepted or terminal binary event through its original immutable provider slot. */
final class MetaQueryJournalTransfer {
    private static final Logger LOG = LoggerFactory.getLogger(MetaQueryJournalTransfer.class);
    private static final String CONTENT_TYPE = "application/octet-stream";

    private final QueryJournalAuthorityClient coordinator;
    private final QueryJournalAuthorityClient provider;
    private final Runnable requireReady;
    private final Runnable requireExistingExecution;
    private final ObjectLocation location;
    private final ObjectStoreAccessorProvider accessorProvider;
    private final Duration custodyTimeout;

    MetaQueryJournalTransfer(QueryJournalAuthorityClient coordinator, QueryJournalAuthorityClient provider,
            Runnable requireReady, Runnable requireExistingExecution, ObjectLocation location,
            ObjectStoreAccessorProvider accessorProvider, Duration custodyTimeout) {
        this.coordinator = Objects.requireNonNull(coordinator);
        this.provider = Objects.requireNonNull(provider);
        this.requireReady = Objects.requireNonNull(requireReady);
        this.requireExistingExecution = Objects.requireNonNull(requireExistingExecution);
        this.location = Objects.requireNonNull(location);
        this.accessorProvider = Objects.requireNonNull(accessorProvider);
        this.custodyTimeout = Objects.requireNonNull(custodyTimeout);
        if (location.profile().type() != StorageType.S3 && location.profile().type() != StorageType.OSS) {
            throw new IllegalArgumentException("Meta query journal provider requires exact versioned S3 or OSS");
        }
        if (accessorProvider.storageType() != location.profile().type()) {
            throw new IllegalArgumentException(
                    "Meta query journal accessor differs from its configured provider route");
        }
    }

    /** Recompute identity only. Retained confirmation must not open the provider or start a new transfer. */
    void requireReference(ProviderEvent event, ObjectRef observed) {
        var target = target(event, event.canonicalBytes());
        target.requireMatches(observed, target.target().sizeBytes());
    }

    private ObjectTarget target(ProviderEvent event, byte[] content) {
        return QueryJournalIntentCodec.providerTarget(location.baseKey(), location.revisionScopeSha256(),
                location.profile().type(), event.owner().anchor().executionId(), event.eventId(), content);
    }

    void publishInitial(EventFields event, Instant deadline, MetaCallDeadline workflow, Runnable requireCurrent)
            throws IOException {
        publish(event, deadline, workflow, new ReservationAttempt(), () -> {
            requireReady.run();
            requireCurrent.run();
        });
    }

    void publishTerminal(TerminalFields event, Instant deadline, MetaCallDeadline workflow,
            ReservationAttempt attempt) throws IOException {
        publish(event, deadline, workflow, attempt, requireExistingExecution);
    }

    /** The foreground budget is never restarted after a network or object-store operation. */
    private void publish(ProviderEvent event, Instant deadline, MetaCallDeadline workflow,
            ReservationAttempt attempt, Runnable requireReservation) throws IOException {
        workflow.limit(deadline);
        boolean terminal = event.terminal();
        Runnable requireLive = terminal ? requireExistingExecution : requireReady;
        var content = event.canonicalBytes();
        var target = target(event, content);
        String prefix = location.baseKey() + "/";
        String key = target.target().objectKey();
        if (!key.startsWith(prefix)) {
            throw new IllegalStateException("Meta query journal target is outside the configured root");
        }
        String path = key.substring(prefix.length());
        ObjectStoreAccessor accessor = accessorProvider.accessor(location.profile());
        var intent = ReservedObjectTransfer.preflight(accessor, location, path,
                content.length, target.contentSha256());
        if (!intent.target().equals(target.target())) {
            throw new IllegalStateException("Meta query journal target differs from configured route");
        }
        var reservation = event.reserve(target, deadline);
        var selector = reservation.selector();
        var actorProof = provider.currentProviderActor(deadline, workflow);
        var actor = provider.requireProviderActor(actorProof, workflow);
        // Only the first reservation requires a current foreground admission. Once submitted,
        // completion and recovery are fenced by the original operation and execution lease.
        requireReservation.run();
        long reserved = committed("reserve", coordinator.reserve(reservation, workflow, attempt), 0);
        var transfer = readTransfer(event, reservation, target, deadline, workflow);
        if (transfer.observation().getPhase() != QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_RESERVED
                || transfer.observation().getPrimaryRevision() != reserved) {
            throw new IllegalStateException("Meta query journal transfer is not the original reservation");
        }
        Instant startDeadline = decode(transfer.observation().getObservationExpiresAt());
        requireLive.run();
        var start = provider.mutate(QueryJournalIntentCodec.start(selector, actor, terminal, startDeadline), workflow);
        if (start instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("start", unavailable.reason());
        }
        if (!(start instanceof QueryJournalAuthorityClient.Entered entered)) {
            throw new IllegalStateException("Meta query journal start did not enter provider I/O");
        }
        long started = requireLater(entered.receipt().getAppliedRevision(), reserved);
        String startSha = entered.claimStart(selector, actorProof, transfer, terminal, startDeadline, workflow);
        requireLive.run();
        provider.requireProviderActor(actorProof, workflow);
        var revision = ReservedObjectTransfer.putOriginal(accessor, location, path, intent.target(),
                new ByteArrayInputStream(content), CONTENT_TYPE,
                Duration.ofNanos(transfer.remainingNanos(workflow)));
        var original = new ObjectRef(revision, target.contentSha256());
        long acknowledged = acknowledge(selector, actor, target, original, startSha, terminal, started);

        requireLive.run();
        var selected = readTransfer(event, reservation, target, startDeadline, workflow);
        selected.requirePhysicalVerification(workflow);
        var observation = selected.observation();
        if (observation.getPrimaryRevision() != acknowledged
                || !selected.acknowledged().orElseThrow().equals(original)
                || !observation.getOriginalStartSha256().equals(digest(startSha))
                || !observation.getOriginalStartCertificateSha256().equals(digest(actor.certificateSha256()))
                || observation.getOriginalStartEnrollmentRevision() != actor.enrollmentRevision()
                || !decode(observation.getOriginalStartDeadline()).equals(startDeadline)
                || !observation.getProviderPolicy().equals(transfer.observation().getProviderPolicy())) {
            throw new IllegalStateException("Meta query journal ACK does not match the original transfer");
        }
        Instant expiry = decode(observation.getObservationExpiresAt());
        workflow.limit(expiry);
        provider.requireProviderActor(actorProof, workflow);
        verifyContent(accessor, selected, original, workflow, requireLive);
        selected.requirePhysicalVerification(workflow);
        requireLive.run();
        provider.requireProviderActor(actorProof, workflow);
        long verified = committed("verify", provider.mutate(QueryJournalIntentCodec.verify(selector, actor, startSha,
                target, original, selector.draftSha256(), terminal, expiry), workflow), acknowledged);
        requireLive.run();
        committed("commit", coordinator.mutate(
                QueryJournalIntentCodec.commit(selector, event.owner(), terminal, expiry), workflow), verified);
    }

    private VerifiedTransfer readTransfer(ProviderEvent event, EncodedJournalIntent reservation, ObjectTarget target,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var read = provider.readTransfer(reservation.selector(), event.terminal(),
                QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER, deadline, workflow);
        if (read instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("transfer read", unavailable.reason());
        }
        if (!(read instanceof VerifiedTransfer verified)) {
            throw new IllegalStateException("Meta query journal transfer read has no verified value");
        }
        verified.requireLive(workflow);
        var observation = verified.observation();
        if (!verified.exactTarget().equals(target)
                || !observation.getCanonicalOriginalReserveBody().equals(reservation.canonicalOriginalBody())
                || !observation.getOriginalEventAcceptanceSha256().equals(digest(event.acceptanceSha256()))) {
            throw new IllegalStateException("Meta query journal transfer differs from original event");
        }
        validatePolicy(observation.getProviderPolicy(), target.target().sizeBytes());
        return verified;
    }

    private long acknowledge(Selector selector, ProviderActor actor, ObjectTarget target, ObjectRef original,
            String startSha, boolean terminal, long started) {
        // A joined PUT has already created an immutable version. Its custody-only ACK is mandatory even
        // after foreground expiry. This separate deadline cannot be used for readback or publication.
        Instant deadline = MetaCallDeadline.absoluteAfter(custodyTimeout);
        var custody = MetaCallDeadline.start(deadline, custodyTimeout);
        return committed("acknowledge", provider.mutate(QueryJournalIntentCodec.acknowledge(
                selector, actor, startSha, target, original, terminal, deadline), custody), started);
    }

    private static long committed(String step, QueryJournalAuthorityClient.MutationResult result, long previous) {
        if (result instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable(step, unavailable.reason());
        }
        if (!(result instanceof QueryJournalAuthorityClient.Committed committed)) {
            throw new IllegalStateException("Meta query journal " + step + " did not commit");
        }
        return requireLater(committed.receipt().getAppliedRevision(), previous);
    }

    private static long requireLater(long revision, long previous) {
        if (Long.compareUnsigned(revision, previous) <= 0) {
            throw new IllegalStateException("Meta query journal event did not advance its original revision");
        }
        return revision;
    }

    private static ByteString digest(String value) {
        return ByteString.copyFrom(HexFormat.of().parseHex(value));
    }

    private void validatePolicy(QueryJournalProviderPolicyObservation policy, long contentLength) {
        RootScopeArchivePolicy.Provider expectedProvider = switch (location.profile().type()) {
            case S3 -> RootScopeArchivePolicy.Provider.S3;
            case OSS -> RootScopeArchivePolicy.Provider.OSS;
            default -> throw new IllegalStateException("Unsupported query journal provider");
        };
        if (policy.getProvider() != expectedProvider
                || !policy.getExactKeyPrefix().equals(location.baseKey())
                || !HexFormat.of().formatHex(policy.getProviderScopeSha256().toByteArray())
                        .equals(location.revisionScopeSha256())
                || !policy.hasMaximumEventBytes() || policy.getMaximumEventBytes() < contentLength
                || policy.getMaximumEventBytes() <= 0) {
            throw new IllegalStateException(
                    "Meta query journal provider policy differs from the configured storage route");
        }
    }

    private void verifyContent(ObjectStoreAccessor accessor, VerifiedTransfer selected, ObjectRef original,
            MetaCallDeadline workflow, Runnable requireLive) throws IOException {
        var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("coordinator-meta-journal");
        try {
            ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, original.revision(),
                    original.contentSha256(), selected.exactTarget().target().sizeBytes(), bytes -> {
                        if (bytes != selected.exactTarget().target().sizeBytes()) {
                            throw new IllegalStateException("Journal readback differs from the admitted byte count");
                        }
                    },
                    () -> Duration.ofNanos(selected.remainingNanos(workflow)), cancellation, () -> {
                        requireLive.run();
                        selected.requirePhysicalVerification(workflow);
                    });
        } finally {
            cancellation.shutdownNow();
        }
    }

    private static Instant decode(AnchorInstant value) {
        return Instant.ofEpochSecond(value.getEpochSecond(), value.getNano());
    }

    static SqlSessionException unavailable(String step, SourceAuthorityUnavailable.Reason reason) {
        LOG.warn("event=meta_query_journal_step_unavailable step={} reason={}", step, reason);
        return new SqlSessionException(reason == SourceAuthorityUnavailable.Reason.CAPACITY
                ? SqlSessionFailureReason.ACTIVE_QUOTA : SqlSessionFailureReason.UNAVAILABLE);
    }
}
