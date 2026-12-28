package org.pangrova.connector.iceberg;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.UUID;

/** Shared-provider original PUT receipt handling; no catalog pointer is published here. */
final class IcebergReservedObjectWriter implements IcebergOriginalObjectTransfer.Upload {

    /**
     * Private host contract. Every operation must be durable before returning and bound to the
     * original execution/table incarnation. Reservation keys cannot ever be reused in this
     * storage namespace, including after a failed or uncertain PUT. START must be a one-shot CAS.
     */
    interface Ledger {
        Slot reserve(String execution, CatalogObjectMembership.Scope scope, String uri, long size, String sha256)
                throws IOException;
        void start(Slot slot) throws IOException;
        void acknowledge(Slot slot, ExactObjectRevision original) throws IOException;
        ExactObjectRevision acknowledged(Slot slot) throws IOException;
        CatalogObjectMembership.Receipt confirm(Slot slot, ExactObjectRevision original, String observedSha256)
                throws IOException;
    }

    /** One original plan for the full lifetime of an SDK upload or ACK recovery. */
    static final class BoundLedger implements Ledger {
        private final CatalogWriteObjectReservation.Authority authority;
        private final CatalogWriteObjectReservation.Plan plan;

        BoundLedger(CatalogWriteObjectReservation.Authority authority) {
            this.authority = Objects.requireNonNull(authority);
            plan = Objects.requireNonNull(authority.plan());
        }

        static BoundLedger bind(CatalogWriteObjectReservation.Authority authority, ObjectStoreAccessorProvider owner) {
            try {
                return new BoundLedger(authority);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, owner);
                throw failure;
            }
        }

        CatalogWriteObjectReservation.Plan plan() { return plan; }

        private void requireCurrent() {
            if (!plan.equals(authority.plan())) {
                throw new IllegalStateException("Iceberg host changed its original write plan");
            }
        }

        @Override
        public Slot reserve(String execution, CatalogObjectMembership.Scope scope, String uri, long size, String sha)
                throws IOException {
            if (!plan.executionId().equals(execution) || !plan.scope().equals(scope)) {
                throw new IOException("SDK write plan differs from its durable host");
            }
            requireCurrent();
            var reserved = authority.reserve(uri, size, sha);
            if (!plan.equals(reserved.plan())) throw new IOException("Host reserved an object for another write plan");
            return new Slot(reserved.id(), execution, scope, reserved.uri(), reserved.bytes(), reserved.sha256());
        }

        private CatalogWriteObjectReservation shared(Slot slot) {
            if (!plan.executionId().equals(slot.execution()) || !plan.scope().equals(slot.scope())) {
                throw new IllegalArgumentException("SDK slot differs from its durable host plan");
            }
            return new CatalogWriteObjectReservation(slot.id(), plan, slot.uri(), slot.size(), slot.sha256());
        }

        @Override public void start(Slot slot) throws IOException {
            requireCurrent();
            authority.start(shared(slot));
            requireCurrent();
        }

        @Override public void acknowledge(Slot slot, ExactObjectRevision original) throws IOException {
            // A successful PUT must first deposit its exact version against the original slot.
            authority.acknowledge(shared(slot), original);
        }

        @Override public ExactObjectRevision acknowledged(Slot slot) throws IOException {
            requireCurrent();
            var original = authority.acknowledged(shared(slot));
            requireCurrent();
            return original;
        }

        @Override public CatalogObjectMembership.Receipt confirm(Slot slot, ExactObjectRevision original,
                String observedSha256) throws IOException {
            requireCurrent();
            var receipt = authority.confirm(shared(slot), original, observedSha256);
            requireCurrent();
            return receipt;
        }
    }

    static final class Slot {
        private final UUID id;
        private final String execution;
        private final CatalogObjectMembership.Scope scope;
        private final String uri;
        private final long size;
        private final String sha256;

        Slot(UUID id, String execution, CatalogObjectMembership.Scope scope, String uri, long size, String sha256) {
            this.id = Objects.requireNonNull(id);
            this.execution = Objects.requireNonNull(execution);
            this.scope = Objects.requireNonNull(scope);
            this.uri = Objects.requireNonNull(uri);
            if (execution.isBlank() || size < 0 || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid immutable Iceberg object reservation");
            }
            this.size = size;
            this.sha256 = sha256;
        }

        UUID id() { return id; }
        String execution() { return execution; }
        CatalogObjectMembership.Scope scope() { return scope; }
        String uri() { return uri; }
        long size() { return size; }
        String sha256() { return sha256; }
    }

    private final String execution;
    private final CatalogObjectMembership.Scope scope;
    private final IcebergOriginalObjectTransfer transfer;
    private final Ledger ledger;

    IcebergReservedObjectWriter(String execution, CatalogObjectMembership.Scope scope, IcebergExactObjectScope objects,
            ObjectLocation location, ObjectStoreAccessor storage, Ledger ledger) {
        this.execution = Objects.requireNonNull(execution);
        this.scope = Objects.requireNonNull(scope);
        this.transfer = new IcebergOriginalObjectTransfer(scope, objects, location, storage);
        this.ledger = Objects.requireNonNull(ledger);
        if (execution.isBlank()) throw new IllegalArgumentException("Iceberg writer requires an original execution");
    }

    @Override
    public CatalogObjectMembership.Receipt upload(String uri, InputStream input, long size, String sha256)
            throws IOException {
        Objects.requireNonNull(input);
        transfer.requireWritableTarget(uri, size);
        var slot = ledger.reserve(execution, scope, uri, size, sha256);
        if (!execution.equals(slot.execution()) || !scope.equals(slot.scope()) || !uri.equals(slot.uri())
                || size != slot.size() || !Sha256Digests.equalSha256(sha256, slot.sha256())) {
            throw new IOException("Iceberg ledger did not reserve the intended exact object");
        }
        transfer.requireWritableTarget(slot.uri(), slot.size());
        ledger.start(slot);
        var original = transfer.putOriginal(uri, input, size);
        // Preserve original acknowledged version before any subsequent I/O or publication.
        ledger.acknowledge(slot, original);
        var recorded = ledger.acknowledged(slot);
        if (!original.equals(recorded)) throw new IOException("Iceberg ledger changed the original PUT acknowledgment");
        return verify(slot, recorded);
    }

    /** Repeat only verification of a durable ACK after recovery; never another PUT for this slot. */
    CatalogObjectMembership.Receipt recoverAcknowledged(Slot slot) throws IOException {
        requireAuthority(slot);
        return verify(slot, ledger.acknowledged(slot));
    }

    boolean belongsTo(CatalogWriteObjectReservation.Plan plan) {
        return execution.equals(plan.executionId()) && scope.equals(plan.scope());
    }

    private void requireAuthority(Slot slot) throws IOException {
        if (!execution.equals(slot.execution()) || !scope.equals(slot.scope())) {
            throw new IOException("Iceberg reservation belongs to another original execution");
        }
        transfer.requireTarget(slot.uri(), slot.size());
    }

    private CatalogObjectMembership.Receipt verify(Slot slot, ExactObjectRevision original) throws IOException {
        requireAuthority(slot);
        var expected = transfer.verify(slot.uri(), original, slot.size(), slot.sha256());
        var confirmed = ledger.confirm(slot, original, expected.sha256());
        if (!expected.equals(confirmed)) throw new IOException("Iceberg ledger changed the verified original receipt");
        return confirmed;
    }
}
