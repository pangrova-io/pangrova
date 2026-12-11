package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;

import static org.assertj.core.api.Assertions.assertThat;

/** Calls the actual private format transaction. Never publishes by inspecting or updating tables in the test. */
public final class OrdinaryPublicationAcceptanceProbe {
    private OrdinaryPublicationAcceptanceProbe() {}

    /** The actual already accepted Lance metadata supplies the new immutable index target state. */
    public static org.pangrova.protocol.catalog.LanceScalarIndexProposal scalarIndexProposal(
            ManagedSourceCatalog authority, LanceOutputHandle output, String executionId, int fieldId,
            org.pangrova.protocol.catalog.LanceScalarIndexProposal.Budget budget) {
        var store = new LanceCatalogStore(authority);
        var initial = output.table();
        var original = store.load(initial.catalog(), initial.tenantId(), initial.table());
        var accepted = store.loadSnapshot(original);
        var target = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                original.tableId(), original.datasetUri(), original.columns(), original.properties(),
                original.schemaFence(), original.version() + 1, original.revision() + 1, original.rowCount());
        var source = new org.pangrova.connector.api.metadata.SourceSnapshot(
                LanceCatalogStore.state(original), accepted.reference());
        var exact = (org.pangrova.protocol.catalog.SourceExactClosureAuthority) authority;
        var closure = exact.acceptedExactClosure(source.reference()).orElseThrow();
        var members = new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        exact.visitAcceptedExactMembers(source.reference(), members::add);
        return new org.pangrova.protocol.catalog.LanceScalarIndexProposal(executionId, "alice", source,
                LanceCatalogStore.state(target), closure, members, fieldId, "id", "scalar_id", budget);
    }

    public static AcceptedSourceSnapshot acceptAndReopen(ManagedSourceCatalog authority, LanceOutputHandle output,
            SourcePublicationReservation reservation, PreparedSourcePublication sealed, long rows) {
        var connector = new LanceCatalogStore(authority);
        var first = connector.accept(output, reservation, sealed, rows);
        var base = output.table();
        var reopened = connector.load(base.catalog(), base.tenantId(), base.table());
        long totalRows = output.allocation().operation() == org.pangrova.connector.api.enums.NativeWriteOperation.APPEND
                ? Math.addExact(base.rowCount(), rows) : rows;
        assertThat(reopened.rowCount()).isEqualTo(totalRows);
        assertThat(reopened.version()).isEqualTo(first.reference().version());
        var historical = connector.loadSnapshot(reopened).reference();
        assertThat(historical.manifestSha256()).containsExactly(first.reference().manifestSha256());
        var replay = connector.accept(output, reservation, sealed, rows);
        assertThat(replay.reference().manifestSha256()).containsExactly(historical.manifestSha256());
        assertThat(replay.reference().membershipId()).isEqualTo(historical.membershipId());
        return historical;
    }
}
