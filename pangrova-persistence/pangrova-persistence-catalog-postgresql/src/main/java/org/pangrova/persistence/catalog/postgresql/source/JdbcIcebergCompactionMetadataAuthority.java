package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Final SDK metadata for the unchanged original, fully settled Iceberg COMPACT operation. */
final class JdbcIcebergCompactionMetadataAuthority implements CatalogWriteObjectReservation.Authority {
    private final CatalogWriteObjectReservation.Plan plan;
    private final JdbcMaintenanceObjectSlots.Transactions transactions;

    JdbcIcebergCompactionMetadataAuthority(CatalogWriteObjectReservation.Plan plan,
            JdbcMaintenanceObjectSlots.Transactions transactions) {
        this.plan = Objects.requireNonNull(plan);
        this.transactions = Objects.requireNonNull(transactions);
    }

    @Override public CatalogWriteObjectReservation.Plan plan() { return plan; }

    @Override
    public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after, int maximum) {
        if (maximum <= 0 || maximum > 256) {
            throw new IllegalArgumentException("Invalid Iceberg compaction metadata recovery page");
        }
        return transactions.run(c -> JdbcWriteReservedObjectRows.recoverPage(c, plan, after, maximum));
    }

    @Override
    public CatalogWriteObjectReservation reserve(String uri, long bytes, String sha256) {
        var slot = new CatalogWriteObjectReservation(UUID.randomUUID(), plan, uri, bytes, sha256);
        return execute(slot, c -> {
            JdbcWriteReservedObjectRows.reserve(c, slot);
            return slot;
        });
    }

    @Override
    public void start(CatalogWriteObjectReservation slot) {
        execute(slot, c -> {
            JdbcWriteReservedObjectRows.start(c, slot);
            return null;
        });
    }

    @Override
    public void acknowledge(CatalogWriteObjectReservation slot, ExactObjectRevision original) {
        slot.requireRevision(original);
        JdbcIcebergAcknowledgement.record(recorded -> execute(slot, c -> {
            JdbcWriteReservedObjectRows.acknowledge(c, slot, original);
            recorded.accept(original);
            return null;
        }), () -> acknowledged(slot));
    }

    @Override
    public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot) {
        return execute(slot, c -> JdbcWriteReservedObjectRows.acknowledged(c, slot));
    }

    @Override
    public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot, ExactObjectRevision original,
            String observedSha256) {
        return execute(slot, c -> JdbcWriteReservedObjectRows.confirm(c, slot, original, observedSha256));
    }

    private <T> T execute(CatalogWriteObjectReservation slot, JdbcMaintenanceObjectSlots.Operation<T> action) {
        if (!plan.equals(slot.plan()) || !slot.uri().startsWith(plan.scope().tableRoot() + "/metadata/")
                || slot.bytes() <= 0) {
            throw new IllegalArgumentException("Expected only the exact original Iceberg final metadata");
        }
        return transactions.run(action);
    }
}
