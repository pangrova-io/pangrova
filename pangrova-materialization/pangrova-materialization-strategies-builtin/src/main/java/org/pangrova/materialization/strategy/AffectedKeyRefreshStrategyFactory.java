package org.pangrova.materialization.strategy;

import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.refresh.RefreshStrategy;
import org.pangrova.materialization.api.refresh.RefreshStrategyFactory;

/** Candidate factory; not listed in the production service descriptor. */
public final class AffectedKeyRefreshStrategyFactory implements RefreshStrategyFactory {
    @Override
    public int apiVersion() {
        return API_VERSION;
    }

    @Override
    public RefreshKind kind() {
        return RefreshKind.INCREMENTAL_AFFECTED_KEY;
    }

    @Override
    public RefreshStrategy create() {
        return new AffectedKeyRefreshStrategy();
    }
}
