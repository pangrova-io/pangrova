package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.CompactionObjectLedger;
import org.pangrova.metastore.client.CompactionObjectLedger.Admitted;
import org.pangrova.metastore.client.CompactionObjectLedger.ObjectSlot;
import org.pangrova.metastore.client.CompactionObjectLedger.Phase;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.CompletedObject;
import org.pangrova.protocol.catalog.PaimonObjectReservationAuthority;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonStagedObject.Plan;
import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Immutable SDK names. Each object advances on the original table term, in the same batch as the CAS. */
class MetaPaimonSlots implements PaimonObjectReservationAuthority {
    final MetaCompactionObjectSession session;
    final Plan plan;

    MetaPaimonSlots(MetaCompactionObjectSession session, Plan plan) {
        this.session = session;
        this.plan = plan;
    }

    private static int code(PaimonStagedObjectKind kind) {
        return switch (kind) {
            case ORDINARY -> 0;
            case MOW_DELETION_VECTOR -> 1;
            case LOOKUP_DATA -> 2;
            case LOOKUP_CHANGELOG -> 3;
            case LOOKUP_DELETION_VECTOR -> 4;
        };
    }

    private PaimonStagedObject slot(ObjectSlot row) {
        var kind = switch (row.kind()) {
            case 0 -> PaimonStagedObjectKind.ORDINARY;
            case 1 -> PaimonStagedObjectKind.MOW_DELETION_VECTOR;
            case 2 -> PaimonStagedObjectKind.LOOKUP_DATA;
            case 3 -> PaimonStagedObjectKind.LOOKUP_CHANGELOG;
            case 4 -> PaimonStagedObjectKind.LOOKUP_DELETION_VECTOR;
            default -> throw new SecurityException("Unexpected Paimon object role");
        };
        return new PaimonStagedObject(row.identity(), plan, row.uri(), row.bytes(), row.sha256(), kind);
    }

    final CompactionObjectLedger current() {
        return session.read().map(Admitted::ledger).orElse(session.header());
    }

    final void startWriter() {
        // Competing or restarted SDK writers must never get a second opportunity to generate output names.
        session.commit(current().begin(), false);
    }

    @Override
    public PaimonStagedObject reserve(Plan expected, String uri, long bytes, String sha256) {
        return allocate(expected, uri, bytes, sha256, PaimonStagedObjectKind.ORDINARY);
    }

    final PaimonStagedObject allocate(Plan expected, String uri, long bytes, String sha256,
            PaimonStagedObjectKind kind) {
        if (!plan.equals(expected)) throw new SecurityException("Paimon object plan differs from admission");
        var ledger = session.ledger();
        if (ledger.phase() != Phase.WRITING || ledger.slots().stream().anyMatch(s -> s.uri().equals(uri))) {
            throw new IllegalStateException("Paimon immutable object already reserved or writer not active");
        }
        var row = new ObjectSlot(UUID.randomUUID(), uri, bytes, sha256, 0, Optional.empty(), code(kind));
        var result = slot(row);
        var updated = new ArrayList<>(ledger.slots());
        updated.add(row);
        session.commit(ledger.withSlots(updated), false);
        return result;
    }

    private void advance(PaimonStagedObject object, int next, Optional<String> version) {
        var ledger = session.ledger();
        if (ledger.phase() != Phase.WRITING) throw new IllegalStateException("Paimon writer is closed");
        var rows = new ArrayList<>(ledger.slots());
        for (int n = 0; n < rows.size(); n++) {
            var row = rows.get(n);
            if (!slot(row).equals(object)) continue;
            if (row.state() >= next && next >= 2 && row.version().equals(version)) {
                session.commit(ledger, true);
                return;
            }
            if (row.state() + 1 != next || row.version().isPresent() && !row.version().equals(version)) {
                throw new SecurityException("Paimon object replay or changed original acknowledgement");
            }
            rows.set(n, new ObjectSlot(row.identity(), row.uri(), row.bytes(), row.sha256(), next, version, row.kind()));
            session.commit(ledger.withSlots(rows), false);
            return;
        }
        throw new SecurityException("Foreign Paimon object reservation");
    }

    @Override public void start(PaimonStagedObject slot) { advance(slot, 1, Optional.empty()); }

    @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
        slot.requireRevision(revision);
        advance(slot, 2, Optional.of(revision.versionId()));
    }

    private ExactObjectRevision revision(ObjectSlot row) {
        var object = slot(row);
        return new ExactObjectRevision(object.provider(), object.scope(), object.objectKey(),
                row.version().orElseThrow(), object.bytes());
    }

    @Override public ExactObjectRevision observed(PaimonStagedObject object) {
        var ledger = session.ledger();
        session.commit(ledger, true);
        var row = ledger.slots().stream().filter(s -> slot(s).equals(object)).findFirst().orElseThrow();
        return revision(row);
    }

    @Override public Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision, String digest) {
        var result = slot.verified(revision, digest);
        advance(slot, 3, Optional.of(revision.versionId()));
        return result;
    }

    final List<CompletedObject> outputs(CompactionObjectLedger ledger) {
        return ledger.slots().stream().map(row -> {
            if (row.state() != 3) throw new IllegalStateException("Paimon object lacks original readback");
            return new CompletedObject(slot(row), new ExactReceipt(row.uri(), revision(row), row.sha256()));
        }).toList();
    }
}
