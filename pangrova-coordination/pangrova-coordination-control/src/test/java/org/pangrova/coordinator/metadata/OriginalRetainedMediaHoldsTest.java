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
        // Normal repeated same-owner exact range reads all joined before terminal.
        try (var first = holds.begin(owner, key, identity)) {
            first.joined();
        }
        try (var second = holds.begin(owner, key, identity)) {
            second.joined();
        }
        owner.closed = true;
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
        holds.cleanup(owner, catalog);
        holds.cleanup(owner, catalog);
        assertThat(calls.get()).isOne();
    }

    @Test
    void earlierUnconfirmedRangeRetainsTheExactHoldAfterNormalRetry() {
        var holds = new OriginalRetainedMediaHolds();
        var owner = new Owner();
        var key = new SourceTableKey("tenant", new SchemaTableName("schema", "media"));
        var identity = new SourceRetentionIdentity(2, "1a".repeat(32), "2b".repeat(32), "3c".repeat(32));
        // An ordinary lost RPC completion does not provide Native drain proof.
        try (var unknown = holds.begin(owner, key, identity)) {
            assertThat(unknown).isNotNull();
        }
        try (var retried = holds.begin(owner, key, identity)) {
            retried.joined();
        }
        owner.closed = true;
        var calls = new AtomicInteger();
        var catalog = (SourceExactClosureAuthority) Proxy.newProxyInstance(
                SourceExactClosureAuthority.class.getClassLoader(),
                new Class<?>[] {SourceExactClosureAuthority.class}, (proxy, method, args) -> {
                    calls.incrementAndGet();
                    return true;
                });
        holds.cleanup(owner, catalog);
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
