package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.v2.LanceOfficialIndexReadIntent;

import java.util.Objects;

/** In-process declared source selection; the admitted query still proves its own read authority and pins. */
@Internal
public record TrustedOfficialRankedRead(String sourceSelect, QualifiedTableName table,
        ConnectorReadSelection selected, AcceptedSourceSnapshot accepted, LanceOfficialIndexReadIntent intent) {
    public TrustedOfficialRankedRead {
        Objects.requireNonNull(sourceSelect);
        Objects.requireNonNull(table);
        Objects.requireNonNull(selected);
        Objects.requireNonNull(accepted);
        Objects.requireNonNull(intent);
        if (sourceSelect.isBlank()) {
            throw new IllegalArgumentException("Expected a protected ranked source selection");
        }
    }
}
