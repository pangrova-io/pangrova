package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metastore.client.MaterializationAuthorityClient.Frozen;
import org.pangrova.metastore.client.MaterializationAuthorityClient.RefreshResult;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Rejected;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** A SQL owner may attempt one freeze. Only its confirmed receipt admits a private writer. */
final class MetaRefreshAdmission {
    private final AtomicReference<Intent> submitted = new AtomicReference<>();
    private volatile boolean confirmed;

    Intent get() {
        var intent = submitted.get();
        if (intent != null && !confirmed) {
            throw new IllegalStateException("Materialization freeze has no confirmed receipt");
        }
        return intent;
    }

    void freeze(Intent intent, Supplier<RefreshResult> submit) {
        if (!(intent.operation() instanceof Refresh)) throw new SecurityException("Expected a refresh");
        var prior = submitted.compareAndExchange(null, intent);
        if (prior != null) {
            if (!prior.equals(intent)) throw new SecurityException("Changed refresh admission");
            get();
            return;
        }
        // The client resolves a lost response against the original operation. The
        // query must never issue another mutation, including after an exception.
        var result = submit.get();
        if (result instanceof Rejected rejected) {
            throw new SecurityException("Materialization freeze rejected by MetaServer: " + rejected.reason());
        }
        if (!(result instanceof Frozen frozen) || frozen.revision() <= 0) {
            throw new IllegalStateException("Materialization freeze outcome is unconfirmed");
        }
        confirmed = true;
    }
}
