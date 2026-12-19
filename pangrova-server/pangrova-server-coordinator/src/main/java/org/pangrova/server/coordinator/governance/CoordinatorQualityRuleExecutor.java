package org.pangrova.server.coordinator.governance;

import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.QualityRuleExecutor;
import org.pangrova.governance.runtime.quality.UnconfiguredQualityRuleExecutor;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/** Fail-closed quality executor that accepts one production runner after query bootstrap. */
public final class CoordinatorQualityRuleExecutor implements QualityRuleExecutor {

    private final QualityRuleExecutor unconfigured = new UnconfiguredQualityRuleExecutor();
    private final AtomicReference<QualityRuleExecutor> delegate = new AtomicReference<>(unconfigured);

    /** Installs the authorized SQL executor exactly once, after the query runtime exists. */
    public void install(QualityRuleExecutor configured) {
        Objects.requireNonNull(configured, "configured");
        if (!delegate.compareAndSet(unconfigured, configured)) {
            throw new IllegalStateException("Quality rule executor is already installed");
        }
    }

    public boolean isInstalled() {
        return delegate.get() != unconfigured;
    }

    @Override
    public QualityCheckResult execute(DataQualityRule rule) {
        return delegate.get().execute(rule);
    }
}
