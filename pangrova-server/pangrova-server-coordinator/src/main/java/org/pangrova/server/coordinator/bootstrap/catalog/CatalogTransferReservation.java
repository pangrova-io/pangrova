package org.pangrova.server.coordinator.bootstrap.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.metastore.client.TransferTarget;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Start;
import org.pangrova.protocol.meta.v1.CatalogConfigTransferReadPurpose;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;

/** One fresh provider START. A previously entered or ambiguous reservation cannot issue a PUT. */
final class CatalogTransferReservation implements ReservedObjectTransfer.OriginalReservation {
    record TransferAuthorization(DraftIntent draft, String subject, String policy,
            String acceptance, Instant deadline) {}

    private final SourceCatalogAuthorityClient provider;
    private final TransferAuthorization authorization;
    private final MetaCallDeadline workflow;
    private final ReservedObjectTransfer.Intent intent;
    private final Start start;
    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(5);
    private String proof;
    private SourceCatalogAuthorityClient.Committed acknowledgement;
    private boolean readbackAuthorized;
    private ExactObjectRevision acknowledged;
    private boolean attempted;

    CatalogTransferReservation(SourceCatalogAuthorityClient provider, TransferAuthorization authorization,
            MetaCallDeadline workflow, ReservedObjectTransfer.Intent intent) {
        this.provider = provider;
        this.authorization = authorization;
        this.workflow = workflow;
        this.intent = intent;
        if (!authorization.draft().draft().target().equals(new TransferTarget(intent.target(), intent.sha256()))) {
            throw new IllegalArgumentException("Catalog approval differs from the exact immutable target");
        }
        var actor = provider.currentProviderActor(authorization.deadline(), workflow);
        start = new Start(provider.requireProviderActor(actor, workflow));
    }

    @Override public ReservedObjectTransfer.Intent intent() { return intent; }
    @Override public void requireCurrent() { workflow.requireLive(); }

    @Override
    public synchronized void start() throws IOException {
        if (attempted) throw new IOException("Original catalog transfer has already attempted START");
        attempted = true;
        var result = provider.mutate(authorization.draft(), authorization.subject(), start,
                authorization.deadline(), workflow);
        if (!(result instanceof SourceCatalogAuthorityClient.Entered entered)) {
            throw new IOException("Catalog provider did not obtain a new durable START");
        }
        proof = entered.claimStart(authorization.draft(), authorization.subject(), start,
                authorization.deadline(), workflow);
    }

    @Override
    public void acknowledge(ExactObjectRevision original) throws IOException {
        if (proof == null || acknowledged != null) throw new IOException("Missing unique original catalog START");
        // The original provider owns the exact PUT result even if the foreground deadline elapsed during I/O.
        var custody = MetaCallDeadline.absoluteAfter(ACK_TIMEOUT);
        var action = new SourceCatalogIntentCodec.Ack(start.actor(), proof,
                new TransferObject(original, intent.sha256()));
        acknowledgement = commit(action, custody, MetaCallDeadline.start(custody, ACK_TIMEOUT));
        acknowledged = original;
    }

    @Override public ExactObjectRevision acknowledged() { return acknowledged; }

    void requireVerification() throws IOException {
        if (acknowledgement == null) throw new IOException("No committed original catalog ACK");
        var receipt = acknowledgement.receipt();
        var result = provider.readTransfer(authorization.draft(), authorization.subject(), start,
                authorization.deadline(), authorization.deadline(),
                CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_LIVE_ORIGINAL_DDL,
                authorization.policy(), authorization.acceptance(), workflow);
        if (!(result instanceof SourceCatalogAuthorityClient.VerifiedTransfer selected)
                || selected.observation().getCellRevision() != receipt.getAppliedRevision()
                || !selected.observation().getTransferSha256().equals(
                        receipt.getCatalogConfigProgress().getTransferSha256())
                || selected.originalStarter().filter(start.actor()::equals).isEmpty()
                || selected.acknowledged().filter(new TransferObject(acknowledged, intent.sha256())::equals)
                        .isEmpty()) {
            throw new IOException("Catalog readback requires the original provider and exact committed ACK");
        }
        selected.requireLiveVerification(workflow);
        readbackAuthorized = true;
    }

    @Override
    public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String sha256) throws IOException {
        if (!readbackAuthorized || !original.equals(acknowledged)
                || !Sha256Digests.equalSha256(intent.sha256(), sha256)) {
            throw new IOException("Catalog verification differs from the original ACK");
        }
        readbackAuthorized = false;
        var draft = authorization.draft().draft();
        commit(new SourceCatalogIntentCodec.Verify(start.actor(), proof, new TransferObject(original, sha256),
                draft.projection(), draft.configurationFingerprint()), authorization.deadline(), workflow);
        return new ReservedObjectTransfer.Verified(original, sha256);
    }

    private SourceCatalogAuthorityClient.Committed commit(SourceCatalogIntentCodec.CatalogAction action,
            Instant deadline, MetaCallDeadline budget) throws IOException {
        var result = provider.mutate(authorization.draft(), authorization.subject(), action, deadline, budget);
        if (!(result instanceof SourceCatalogAuthorityClient.Committed committed)) {
            throw new IOException("Original catalog transition lacks an authoritative receipt");
        }
        return committed;
    }
}
