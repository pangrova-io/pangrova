package org.pangrova.connector.runtime.lifecycle;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.RealtimeCdcWriteQualification;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.RealtimeCdcTableInitialization;
import org.pangrova.connector.api.metadata.RealtimeCdcWriteMetadata;
import org.pangrova.connector.api.plugin.Connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RealtimeCreateInvocationScopeTest {
    @Test
    void originalCreateInputAndResultCrossOnlyTheExistingScopedPluginInterface() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        var original = new ConnectorOutputTableHandle() {};
        var allocated = new ConnectorOutputTableHandle() {};
        var closed = new AtomicInteger();
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            var services = new Class<?>[] {ConnectorMetadata.class, RealtimeCdcTableInitialization.class};
            var delegate = (ConnectorMetadata) Proxy.newProxyInstance(plugin, services,
                    (object, method, args) -> {
                        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
                        assertThat(method.getName()).isEqualTo("beginOriginalRealtimeEventInsert");
                        assertThat(args[2]).isSameAs(original);
                        return allocated;
                    });
            var scope = new ConnectorInvocationScope(plugin, closed::incrementAndGet);
            var connector = scope.connector(connector(plugin, delegate));
            var metadata = connector.getMetadata(null);
            assertThat(metadata).isInstanceOf(RealtimeCdcTableInitialization.class)
                    .isNotInstanceOf(RealtimeCdcWriteMetadata.class);
            assertThat(metadata).isNotSameAs(delegate);
            assertThat(delegate.getClass().getClassLoader()).isSameAs(plugin);
            assertThat(((RealtimeCdcTableInitialization) metadata)
                    .beginOriginalRealtimeEventInsert(null, null, original)).isSameAs(allocated);
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);

            connector.shutdown();
            assertThat(closed).hasValue(1);
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
        }
    }

    @Test
    void ordinaryAndPreviouslyImplementedMetadataDoNotGainAnAllocator() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            var ordinary = (ConnectorMetadata) Proxy.newProxyInstance(plugin,
                    new Class<?>[] {ConnectorMetadata.class}, (object, method, args) -> {
                        throw new AssertionError("Ordinary metadata has no realtime capability");
                    });
            var previous = (ConnectorMetadata) Proxy.newProxyInstance(plugin,
                    new Class<?>[] {ConnectorMetadata.class, RealtimeCdcTableInitialization.class},
                    (object, method, args) -> {
                        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
                        return InvocationHandler.invokeDefault(object, method, args);
                    });
            var ordinaryScope = new ConnectorInvocationScope(plugin, () -> {});
            var ordinaryConnector = ordinaryScope.connector(connector(plugin, ordinary));
            assertThat(ordinaryConnector.getMetadata(null)).isNotInstanceOf(RealtimeCdcTableInitialization.class);
            ordinaryConnector.shutdown();

            var previousScope = new ConnectorInvocationScope(plugin, () -> {});
            var previousConnector = previousScope.connector(connector(plugin, previous));
            var realtime = (RealtimeCdcTableInitialization) previousConnector.getMetadata(null);
            assertThatThrownBy(() -> realtime.beginOriginalRealtimeEventInsert(null, null,
                    new ConnectorOutputTableHandle() {}))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Original realtime event empty write is not supported");
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            previousConnector.shutdown();
        }
    }

    @Test
    void initializationAndPublicationRemainIndependentScopedServices() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            var delegate = (ConnectorMetadata) Proxy.newProxyInstance(plugin,
                    new Class<?>[] {ConnectorMetadata.class, RealtimeCdcWriteMetadata.class},
                    (object, method, args) -> {
                        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
                        assertThat(method.getName()).isEqualTo("realtimeCdcWriteQualification");
                        return RealtimeCdcWriteQualification.RUNTIME_UNAVAILABLE;
                    });
            var scope = new ConnectorInvocationScope(plugin, () -> {});
            var connector = scope.connector(connector(plugin, delegate));
            var metadata = connector.getMetadata(null);
            assertThat(metadata).isNotSameAs(delegate).isNotInstanceOf(RealtimeCdcTableInitialization.class);
            assertThat(((RealtimeCdcWriteMetadata) metadata).realtimeCdcWriteQualification(null, null))
                    .isEqualTo(RealtimeCdcWriteQualification.RUNTIME_UNAVAILABLE);
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            connector.shutdown();
        }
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
