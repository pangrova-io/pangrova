package org.pangrova.materialization.strategy;

import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.materialization.api.enums.RefreshKind;

/** Recomputes groups of the actual fixed-schema snapshot CDC interval, not an append scan. */
final class SnapshotCdcRefreshStrategy extends KeyedRefreshStrategy {
    SnapshotCdcRefreshStrategy() {
        super(ChangeSetMode.CDC, RefreshKind.INCREMENTAL_CDC, "cdc-snapshot-refresh-v1", "pg_cdc_refresh");
    }
}
