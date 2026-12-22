package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.connector.api.plugin.ConnectorServiceDiscovery;

import java.util.List;
import java.util.ServiceLoader;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

/** Literal test-only service contracts for the runtime inventory fixtures. */
final class TestConnectorServiceDiscovery implements ConnectorServiceDiscovery {
    static final TestConnectorServiceDiscovery INSTANCE = new TestConnectorServiceDiscovery();

    private TestConnectorServiceDiscovery() {}

    @Override
    public <T> List<ServiceLoader.Provider<T>> providers(Class<T> service, ClassLoader loader) {
        if (service == Runnable.class) {
            return cast(ServiceLoader.load(Runnable.class, loader).stream().toList());
        }
        if (service == Callable.class) {
            return cast(ServiceLoader.load(Callable.class, loader).stream().toList());
        }
        if (service == Supplier.class) {
            return cast(ServiceLoader.load(Supplier.class, loader).stream().toList());
        }
        throw new IllegalArgumentException("Unsupported test connector service contract: " + service.getName());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static <T> List<ServiceLoader.Provider<T>> cast(List<? extends ServiceLoader.Provider<?>> providers) {
        return (List) providers;
    }
}
