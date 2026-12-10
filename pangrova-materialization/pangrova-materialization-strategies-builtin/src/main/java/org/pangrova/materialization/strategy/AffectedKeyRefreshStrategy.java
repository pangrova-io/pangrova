package org.pangrova.materialization.strategy;

import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.materialization.api.enums.RefreshKind;

/** Recomputes independently verified logical endpoint changes; registration remains private. */
public final class AffectedKeyRefreshStrategy extends KeyedRefreshStrategy {
    public AffectedKeyRefreshStrategy() {
        super(ChangeSetMode.AFFECTED_KEY, RefreshKind.INCREMENTAL_AFFECTED_KEY,
                "affected-key-refresh-v1", "pg_affected_key_refresh");
    }
}
