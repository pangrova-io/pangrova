package org.pangrova.connector.api.plugin;

import org.pangrova.common.api.annotation.Internal;

import java.util.List;
import java.util.ServiceLoader;

/** Explicit finite discovery of bundled services for connector plugin class loaders. */
@Internal
public interface ConnectorServiceDiscovery {
    <T> List<ServiceLoader.Provider<T>> providers(Class<T> service, ClassLoader loader);
}
