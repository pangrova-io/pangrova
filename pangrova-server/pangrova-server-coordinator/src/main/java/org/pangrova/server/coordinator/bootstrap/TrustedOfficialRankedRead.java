package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.v2.LanceOfficialIndexReadIntent;

import java.util.Objects;

/** In-process declared source selection; the admitted query still proves its own read authority and pins. */
@Internal
public final class TrustedOfficialRankedRead {
    private final String sourceSelect;
    private final QualifiedTableName table;
    private final ConnectorReadSelection selected;
    private final AcceptedSourceSnapshot accepted;
    private final byte[] intentBytes;

    /**
     * Snapshots the typed index request while preserving its original source selection.
     * @param sourceSelect protected source SELECT
     * @param table exact qualified table
     * @param selected original connector selection
     * @param accepted original accepted snapshot
     * @param intent typed official index read intent
     */
    public TrustedOfficialRankedRead(String sourceSelect, QualifiedTableName table,
            ConnectorReadSelection selected, AcceptedSourceSnapshot accepted, LanceOfficialIndexReadIntent intent) {
        this.sourceSelect = Objects.requireNonNull(sourceSelect);
        this.table = Objects.requireNonNull(table);
        this.selected = Objects.requireNonNull(selected);
        this.accepted = Objects.requireNonNull(accepted);
        this.intentBytes = Objects.requireNonNull(intent).toByteArray();
        if (sourceSelect.isBlank()) {
            throw new IllegalArgumentException("Expected a protected ranked source selection");
        }
    }

    public String sourceSelect() { return sourceSelect; }
    public QualifiedTableName table() { return table; }
    public ConnectorReadSelection selected() { return selected; }
    public AcceptedSourceSnapshot accepted() { return accepted; }

    /** Returns the typed intent captured before asynchronous query admission. */
    public LanceOfficialIndexReadIntent intent() {
        try {
            return LanceOfficialIndexReadIntent.parseFrom(intentBytes);
        } catch (InvalidProtocolBufferException impossible) {
            throw new IllegalStateException("Stored ranked read intent cannot be decoded", impossible);
        }
    }
}
