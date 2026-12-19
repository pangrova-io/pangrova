package org.pangrova.coordinator.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class OriginalRetainedMediaHoldsTest {
    @Test
    void joinedOriginalRangesOfferTheSameHoldToTerminalQueryCleanupOnce() {
        var holds = new OriginalRetainedMediaHolds();
        var owner = new Owner();
        var key = new SourceTableKey("tenant", new SchemaTableName("schema", "media"));
        var identity = new SourceRetentionIdentity(2, "1a".repeat(32), "2b".repeat(32), "3c".repeat(32));
        var calls = new AtomicInteger();
        var catalog = (SourceExactClosureAuthority) Proxy.newProxyInstance(
                SourceExactClosureAuthority.class.getClassLoader(),
                new Class<?>[] {SourceExactClosureAuthority.class}, (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("releaseOriginalMediaBeforeWrite");
                    assertThat(List.of(args)).containsExactly(key, identity, owner.queryId());
                    assertThat(owner.drained).isTrue();
                    calls.incrementAndGet();
                    return true;
                });
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment("catalog", "incarnation", 1);
        try (var first = holds.begin(owner, key, deployment, identity, catalog)) {
            first.joined();
        }
        try (var second = holds.begin(owner, key, deployment, identity, catalog)) {
            second.joined();
        }
        owner.closed = true;
        holds.cleanup(owner, new org.pangrova.connector.api.metadata.SourceCatalogDeployment("other", "incarnation", 1));
        assertThat(calls.get()).isZero();
        holds.cleanup(owner, deployment);
        holds.cleanup(owner, deployment);
        assertThat(calls.get()).isOne();
    }

    @Test
    void earlierUnconfirmedRangeRetainsTheExactHoldAfterNormalRetry() {
        var holds = new OriginalRetainedMediaHolds();
        var owner = new Owner();
        var key = new SourceTableKey("tenant", new SchemaTableName("schema", "media"));
        var identity = new SourceRetentionIdentity(2, "1a".repeat(32), "2b".repeat(32), "3c".repeat(32));
        var calls = new AtomicInteger();
        var catalog = (SourceExactClosureAuthority) Proxy.newProxyInstance(
                SourceExactClosureAuthority.class.getClassLoader(),
                new Class<?>[] {SourceExactClosureAuthority.class}, (proxy, method, args) -> {
                    calls.incrementAndGet();
                    return true;
                });
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment("catalog", "incarnation", 1);
        try (var unknown = holds.begin(owner, key, deployment, identity, catalog)) {
            assertThat(unknown).isNotNull();
        }
        try (var retried = holds.begin(owner, key, deployment, identity, catalog)) {
            retried.joined();
        }
        owner.closed = true;
        holds.cleanup(owner, deployment);
        assertThat(owner.drained).isTrue();
        assertThat(calls.get()).isZero();
    }

    private static final class Owner implements ConnectorQueryAuthority {
        private boolean closed;
        private boolean drained;

        @Override public String queryId() { return "exact-original-query"; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() { drained = true; }
        @Override public ConnectorQueryOperation enterOperation() { return () -> { }; }
    }
}
