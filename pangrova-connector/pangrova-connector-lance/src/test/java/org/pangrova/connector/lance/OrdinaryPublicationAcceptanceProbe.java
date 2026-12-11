package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;

import static org.assertj.core.api.Assertions.assertThat;

/** Calls the actual private format transaction. Never publishes by inspecting or updating tables in the test. */
public final class OrdinaryPublicationAcceptanceProbe {
    private OrdinaryPublicationAcceptanceProbe() {}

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
