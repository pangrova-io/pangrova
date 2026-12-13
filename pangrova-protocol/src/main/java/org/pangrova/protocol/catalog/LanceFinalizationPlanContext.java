package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

/** Immutable routing facts for a previously issued role, not a publication or provider grant. */
@Internal
public record LanceFinalizationPlanContext(CompactionPlan plan, SourceTableKey key, byte[] security, long deadline,
        byte[] accepted, LanceOrdinaryRewriteGroup.Profile profile, LanceCompactionAuthority.FinalIdentity identity,
        long tableRevision, int receiptProtocol, LanceCompactionFinalWorkerLease originalProducer) {
    private static final int MAX_CONTROL_BYTES = 8 * 1024;

    public LanceFinalizationPlanContext {
        Objects.requireNonNull(plan);
        Objects.requireNonNull(key);
        Objects.requireNonNull(profile);
        Objects.requireNonNull(identity);
        security = bounded(security);
        accepted = bounded(accepted);
        if (deadline <= 0 || tableRevision <= 0 || identity.timestampEpochNanos() <= 0
                || !plan.run().runId().equals(identity.transactionId())
                || !plan.table().location().equals(identity.root())) {
            throw new IllegalArgumentException("Invalid original Lance finalization plan context");
        }
        SourcePublicationReservation.requireReceiptProtocol(identity.scopeSha256(), receiptProtocol);
    }

    @Override public byte[] security() { return security.clone(); }
    @Override public byte[] accepted() { return accepted.clone(); }

    /** Serializes only the original admitted publication; provider and catalog implementation state stay local. */
    public static LanceFinalizationPlanContext from(LanceCompactionAuthority.FinalizationDispatch dispatch,
            LanceCompactionAuthority.FinalIdentity identity) {
        var request = dispatch.request();
        var admission = dispatch.admission();
        return new LanceFinalizationPlanContext(admission.plan(), request.key(), request.security().toByteArray(),
                request.deadlineEpochMs(), SourceSnapshotCodec.encode(admission.source().reference(), request.catalog())
                        .toByteArray(), dispatch.profile(), identity, admission.source().table().revision(),
                dispatch.reservation().receiptProtocol(),
                dispatch.originalProducer().orElse(null));
    }

    /** The locally loaded exact snapshot is required before constructing the Worker dispatch. */
    public Expected reopen(LanceCompactionFinalCommand locator, LanceFinalizationCatalogExchange.Opened opened)
            throws IOException {
        var catalog = opened.reopen(locator);
        var policy = SecurityContext.parseFrom(security);
        var source = AcceptedSourceSnapshotRef.parseFrom(accepted);
        if (!Arrays.equals(policy.toByteArray(), security) || !policy.getUnknownFields().asMap().isEmpty()
                || !Arrays.equals(source.toByteArray(), accepted) || !opened.tenant().equals(key.tenant())) {
            throw new IOException("Noncanonical original Lance finalization context");
        }
        var original = SourceSnapshotCodec.decode(source, catalog);
        var request = new CompactionPlanningRequest(plan.run(), key, plan.table(), plan.budget(),
                catalog, policy, deadline);
        var role = opened.roleInput();
        if (!locator.run().equals(plan.run().runId()) || !locator.intentSha256().equals(identity.intentSha256())
                || role.assignment().deadlineEpochMs() > deadline || !original.tenant().equals(request.tenant())
                || !original.datasetUri().equals(identity.root())
                || !original.exactRevisionScopeSha256().equals(identity.scopeSha256())
                || (locator.role() == LanceCompactionFinalWorkerLease.Role.OBSERVER) != (originalProducer != null)) {
            throw new IOException("Lance finalization context changed the original task");
        }
        var readPlan = new LanceFinalizationReadPlan(plan, original, tableRevision);
        identity.requireOriginalTargets(readPlan);
        LanceCompactionAuthority.requireOriginalWorkerPair(role.assignment(), Optional.ofNullable(originalProducer));
        return new Expected(request, profile, readPlan, identity, receiptProtocol, role, originalProducer);
    }

    /** Reconstitutes an exact dispatch from the Worker catalog, not from an incoming table-state payload. */
    public record Expected(CompactionPlanningRequest request, LanceOrdinaryRewriteGroup.Profile profile,
            LanceFinalizationReadPlan readPlan, LanceCompactionAuthority.FinalIdentity identity,
            int receiptProtocol, LanceFinalizationCatalogExchange.RoleInput role,
            LanceCompactionFinalWorkerLease originalProducer) {
        public CompactionPlan plan() { return readPlan.plan(); }
        public AcceptedSourceSnapshot source() { return readPlan.source(); }

        /** Rebuilds a dispatch only from the exact independently reopened source. */
        public LanceCompactionAuthority.FinalizationDispatch bind(SourceSnapshot local) {
            var catalog = request.catalog();
            if (!request.key().equals(local.table().key()) || local.table().revision() != readPlan.tableRevision()
                    || !canonical(source(), catalog).equals(canonical(local.reference(), catalog))) {
                throw new IllegalArgumentException("Local Lance catalog no longer has the original accepted source");
            }
            var admission = new LanceCompactionAuthority.Admission(request.principal(), plan(), local);
            var reservation = new SourcePublicationReservation(local.table(), identity.transactionId().toString(),
                    identity.intentSha256(),
                    LanceCompactionAuthority.finalManifestRelativePath(identity.intentSha256()),
                    Optional.of(local.reference()), identity.scopeSha256(), receiptProtocol);
            var expected = LanceCompactionAuthority.FinalIdentity.from(reservation,
                    Instant.ofEpochSecond(0, identity.timestampEpochNanos()));
            if (!identity.equals(expected)) {
                throw new IllegalArgumentException("Original Lance finalization metadata targets differ");
            }
            return new LanceCompactionAuthority.FinalizationDispatch(admission, reservation, request, profile,
                    role.assignment(), URI.create(role.invocation().workerEndpoint()),
                    Optional.ofNullable(originalProducer));
        }

        private static AcceptedSourceSnapshotRef canonical(AcceptedSourceSnapshot source,
                CatalogExecutionBinding catalog) {
            return SourceSnapshotCodec.encode(source, catalog);
        }
    }

    private static byte[] bounded(byte[] bytes) {
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_CONTROL_BYTES) {
            throw new IllegalArgumentException("Original finalization input exceeds its bound");
        }
        return bytes.clone();
    }
}
