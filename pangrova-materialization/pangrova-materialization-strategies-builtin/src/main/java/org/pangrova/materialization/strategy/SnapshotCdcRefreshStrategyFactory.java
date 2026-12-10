package org.pangrova.materialization.strategy;

import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.refresh.RefreshStrategy;
import org.pangrova.materialization.api.refresh.RefreshStrategyFactory;

/** Private candidate; deliberately absent from the production service descriptor. */
public final class SnapshotCdcRefreshStrategyFactory implements RefreshStrategyFactory {
    @Override public int apiVersion() { return API_VERSION; }

    @Override public RefreshKind kind() { return RefreshKind.INCREMENTAL_CDC; }

    @Override public RefreshStrategy create() { return new SnapshotCdcRefreshStrategy(); }
}
