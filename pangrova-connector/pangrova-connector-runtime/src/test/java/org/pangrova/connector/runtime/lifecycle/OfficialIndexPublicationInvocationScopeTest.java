package org.pangrova.connector.runtime.lifecycle;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.OfficialIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.SourceOfficialIndexIntent;
import org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.SourceScalarIndexIntent;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.plugin.Connector;

import java.lang.reflect.Proxy;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OfficialIndexPublicationInvocationScopeTest {
    @Test
    void formatPublicationRetainsItsOriginalArgumentsAndCatalogLifetime() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        var selected = new ConnectorTableHandle() {};
        var specification = new SourceOfficialIndexIntent.IvfFlatL2(32);
        var budget = new SourceOfficialIndexIntent.Budget(8, 16, 1, 4, 28);
        var authorization = new byte[32];
        var calls = new AtomicInteger();
        var denied = new UnsupportedOperationException("test independent qualification is absent");
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            var delegate = metadata(plugin, true, (object, method, args) -> {
                assertThat(method.getName()).isEqualTo("publishQualifiedOfficialIndex");
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
                assertThat(args).containsExactly(null, selected, 7, "vector", "original_index", specification,
                        budget, authorization);
                calls.incrementAndGet();
                throw denied;
            });
            var scoped = new ConnectorInvocationScope(plugin, () -> {}).connector(connector(plugin, delegate));
            var publisher = (OfficialIndexPublicationMetadata) scoped.getMetadata(null);
            assertThat(publisher).isNotSameAs(delegate);
            assertThatThrownBy(() -> publisher.publishQualifiedOfficialIndex(
                    null, selected, 7, "vector", "original_index", specification, budget, authorization))
                    .isSameAs(denied);
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            scoped.shutdown();
            assertThatThrownBy(() -> publisher.publishQualifiedOfficialIndex(
                    null, selected, 7, "vector", "original_index", specification, budget, authorization))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("shutting down or closed");
            assertThat(calls).hasValue(1);
        }
    }

    @Test
    void scalarPublicationRemainsASeparateScopedCapability() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        var selected = new ConnectorTableHandle() {};
        var budget = new SourceScalarIndexIntent.Budget(8, 16, 1, 4, 28);
        var authorization = new byte[32];
        var calls = new AtomicInteger();
        var denied = new UnsupportedOperationException("test independent scalar qualification is absent");
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            var delegate = (ConnectorMetadata) Proxy.newProxyInstance(plugin,
                    new Class<?>[] {ConnectorMetadata.class, ScalarIndexPublicationMetadata.class},
                    (object, method, args) -> {
                        assertThat(method.getName()).isEqualTo("publishQualifiedScalarIndex");
                        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
                        assertThat(args).containsExactly(null, selected, 7, "amount", "amount_index",
                                budget, authorization, java.util.Optional.empty());
                        calls.incrementAndGet();
                        throw denied;
                    });
            var scoped = new ConnectorInvocationScope(plugin, () -> {}).connector(connector(plugin, delegate));
            assertThat(scoped.getMetadata(null)).isNotInstanceOf(OfficialIndexPublicationMetadata.class);
            var publisher = (ScalarIndexPublicationMetadata) scoped.getMetadata(null);
            assertThatThrownBy(() -> publisher.publishQualifiedScalarIndex(
                    null, selected, 7, "amount", "amount_index", budget, authorization, java.util.Optional.empty()))
                    .isSameAs(denied);
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            scoped.shutdown();
            assertThatThrownBy(() -> publisher.publishQualifiedScalarIndex(
                    null, selected, 7, "amount", "amount_index", budget, authorization, java.util.Optional.empty()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("shutting down or closed");
            assertThat(calls).hasValue(1);
        }
    }

    @Test
    void ordinaryMetadataIsNotAnOfficialIndexPublisher() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            var delegate = metadata(plugin, false, (object, method, args) -> {
                throw new AssertionError("Ordinary metadata does not offer official publication");
            });
            var scoped = new ConnectorInvocationScope(plugin, () -> {}).connector(connector(plugin, delegate));
            assertThat(scoped.getMetadata(null)).isNotInstanceOf(OfficialIndexPublicationMetadata.class)
                    .isNotInstanceOf(ScalarIndexPublicationMetadata.class);
            scoped.shutdown();
        }
    }

    private static ConnectorMetadata metadata(ClassLoader loader, boolean publication,
            java.lang.reflect.InvocationHandler handler) {
        var types = publication ? new Class<?>[] {ConnectorMetadata.class, OfficialIndexPublicationMetadata.class}
                : new Class<?>[] {ConnectorMetadata.class};
        return (ConnectorMetadata) Proxy.newProxyInstance(loader, types, handler);
    }

    private static Connector connector(ClassLoader plugin, ConnectorMetadata metadata) {
        return (Connector) Proxy.newProxyInstance(plugin, new Class<?>[] {Connector.class}, (object, method, args) -> {
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
            return switch (method.getName()) {
                case "getMetadata" -> metadata;
                case "shutdown" -> null;
                default -> throw new AssertionError("Unexpected catalog call " + method.getName());
            };
        });
    }
}
