package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.util.HashMap;
import java.util.Map;

/** Resolve only the existing sealed format options under the admitted catalog tenant. */
final class CompactionCatalogStorage {
    private CompactionCatalogStorage() {}

    static Map<String, String> resolved(CatalogDescriptor descriptor, String tenant,
            PluginConnectorHandleFactory plugins, SecretResolver secrets) {
        var storage = plugins.sealForPublication(descriptor).storageContract();
        CatalogStorageRoutingContract.validateRaw(storage, descriptor.properties());
        var properties = new HashMap<String, String>();
        descriptor.providerProperties().forEach((key, value) ->
                properties.put(key, SecretTemplates.resolve(secrets, value, tenant)));
        CatalogStorageRoutingContract.validateResolved(storage, descriptor.properties(), properties);
        return Map.copyOf(properties);
    }
}
