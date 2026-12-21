package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole;
import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonObjectReservationAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Objects;
import java.util.function.LongConsumer;

/** Private writer for the actual SDK-generated names. All durable actions are bound to one original execution. */
final class PaimonReservedObjectWriter {
    private final PaimonStagedObject.Plan plan;
    private final PaimonObjectReservationAuthority ledger;
    private final ObjectStoreAccessor storage;
    private final ObjectLocation location;
    private final String tableRoot;
    private final LongConsumer reserveRead;
    private final Runnable checkpoint;

    PaimonReservedObjectWriter(PaimonStagedObject.Plan plan, PaimonObjectReservationAuthority ledger,
            ObjectStoreAccessor storage,
            ObjectLocation location) {
        this(plan, ledger, storage, location, ignored -> {}, () -> {});
    }

    PaimonReservedObjectWriter(PaimonStagedObject.Plan plan, PaimonObjectReservationAuthority ledger,
            ObjectStoreAccessor storage, ObjectLocation location, LongConsumer reserveRead, Runnable checkpoint) {
        this.reserveRead = Objects.requireNonNull(reserveRead);
        this.checkpoint = Objects.requireNonNull(checkpoint);
        this.plan = Objects.requireNonNull(plan);
        this.ledger = Objects.requireNonNull(ledger);
        this.storage = Objects.requireNonNull(storage);
        this.location = Objects.requireNonNull(location);
        tableRoot = plan.root().scope().tableRoot();
        var root = URI.create(tableRoot);
        PaimonObjectRoute.require(location, storage.storageType(), root);
        if (!storage.supportsExactVersionReads()
                || !Sha256Digests.equalSha256(plan.root().scope().namespaceId(), location.revisionScopeSha256())) {
            throw new IllegalArgumentException("Paimon writer must use its original table-rooted versioned provider");
        }
    }

    PaimonStagedObject reserve(String uri, long bytes, String sha256) {
        // Validate before making a ledger mutation, then validate the returned durable slot as well.
        var candidate = draft(uri, bytes, sha256);
        requireWritableTarget(candidate);
        var role = PaimonLookupOutputRole.fromSlot(candidate.kind());
        var reserved = switch (candidate.kind()) {
            case ORDINARY -> ledger.reserve(plan, uri, bytes, sha256);
            case MOW_DELETION_VECTOR -> ledger.reserveMowIndex(plan, uri, bytes, sha256);
            case LOOKUP_DATA, LOOKUP_CHANGELOG, LOOKUP_DELETION_VECTOR ->
                ledger.reserveLookupOutput(plan, uri, bytes, sha256, role.orElseThrow());
        };
        if (reserved.kind() != candidate.kind() || !reserved.uri().equals(uri) || reserved.bytes() != bytes
                || !Sha256Digests.equalSha256(reserved.sha256(), sha256)) {
            throw new IllegalStateException("Ledger did not reserve the intended SDK object");
        }
        requireWritableTarget(reserved);
        return reserved;
    }

    PaimonStagedObject draft(String uri, long bytes, String sha256) {
        var kind = PaimonStagedObjectKind.ORDINARY;
        if (ledger instanceof PaimonCompactionAuthority.StageReservations stage) {
            var group = stage.attempt().group();
            var lookup = PaimonLookupMorCompactionReference.fromOriginalGroup(group);
            if (lookup.isPresent()) {
                kind = lookup.orElseThrow().outputRole(plan, uri).orElseThrow(
                        () -> new IllegalArgumentException("SDK output differs from its original LOOKUP role")).slot();
            } else if (ownsDeletionIndex(plan, group, uri)) {
                kind = PaimonStagedObjectKind.MOW_DELETION_VECTOR;
            }
        }
        return new PaimonStagedObject(new java.util.UUID(0, 0), plan, uri, bytes, sha256, kind);
    }

    boolean ownsDeletionIndex(String uri) {
        return ledger instanceof PaimonCompactionAuthority.StageReservations stage
                && ownsDeletionIndex(plan, stage.attempt().group(), uri);
    }

    /** The SDK uses its overwrite hint even for a fresh immutable deletion index. */
    static boolean ownsDeletionIndex(PaimonStagedObject.Plan plan, CompactionPlan.Group group, String uri) {
        if (!PaimonStagedObject.isMowIndexUri(plan, uri)) return false;
        var lookup = PaimonLookupMorCompactionReference.fromOriginalGroup(group);
        if (lookup.isPresent()) {
            return lookup.orElseThrow().ownsOutput(plan, uri, PaimonLookupOutputRole.DELETION_VECTOR);
        }
        return PaimonMowCompactionReference.fromOriginalGroup(group)
                .filter(reference -> reference.snapshot() == plan.parentSnapshot()).isPresent();
    }

    record VerifiedWrite(PaimonStagedObject slot, CatalogObjectMembership.Receipt receipt) {}

    /** Reserve only the known exact readback of this frozen new draft, without changing the original ledger. */
    VerifiedWrite writeDraft(String uri, InputStream input, long bytes, String sha256) throws IOException {
        if (reserveRead instanceof PaimonStageReadBudget worker) {
            checkpoint.run();
            try (var readback = worker.reserveReadback(bytes)) {
                return writeDraft(uri, input, bytes, sha256, readback, readback::requireComplete);
            }
        }
        return writeDraft(uri, input, bytes, sha256, reserveRead, () -> {});
    }

    private VerifiedWrite writeDraft(String uri, InputStream input, long bytes, String sha256,
            LongConsumer readback, Runnable requireComplete) throws IOException {
        var slot = reserve(uri, bytes, sha256);
        submit(slot, input);
        return new VerifiedWrite(slot, verify(slot, readback, requireComplete));
    }

    /** A single durable START precedes the physical PUT. The caller owns the input. Never retransmit on uncertainty. */
    void submit(PaimonStagedObject slot, InputStream bytes) throws IOException {
        Objects.requireNonNull(bytes);
        String relative = requireWritableTarget(slot);
        ledger.start(slot);
        var version = ReservedObjectTransfer.putOriginal(storage, location, relative,
                location.exactTarget(relative, slot.bytes()), bytes, "application/octet-stream");
        slot.requireRevision(version);
        ledger.acknowledge(slot, version);
    }

    /** Repeatable after a process restart, and independent from the mutable current object. */
    CatalogObjectMembership.Receipt verify(PaimonStagedObject slot) throws IOException {
        return verify(slot, reserveRead, () -> {});
    }

    private CatalogObjectMembership.Receipt verify(PaimonStagedObject slot, LongConsumer readback,
            Runnable requireComplete) throws IOException {
        String relative = relative(slot);
        var version = ledger.observed(slot);
        slot.requireRevision(version);
        var observed = ReservedObjectTransfer.verifyOriginal(storage, location, relative,
                new ReservedObjectTransfer.Intent(location.exactTarget(relative, slot.bytes()), slot.sha256()),
                version, readback, checkpoint);
        requireComplete.run();
        var expected = slot.verified(version, observed.sha256());
        var confirmed = ledger.confirm(slot, version, observed.sha256());
        if (!expected.equals(confirmed)) throw new IllegalStateException("Paimon ledger changed verified receipt");
        return confirmed;
    }

    private String requireWritableTarget(PaimonStagedObject slot) {
        String relative = relative(slot);
        ReservedObjectTransfer.requireWritableTarget(storage, location, relative, slot.bytes());
        return relative;
    }

    private String relative(PaimonStagedObject slot) {
        if (!plan.equals(slot.plan())) throw new SecurityException("Paimon slot belongs to another original plan");
        String relative = slot.uri().substring(tableRoot.length() + 1);
        if (!slot.objectKey().equals(location.key(relative))) {
            throw new SecurityException("Paimon slot has another key");
        }
        return relative;
    }
}
