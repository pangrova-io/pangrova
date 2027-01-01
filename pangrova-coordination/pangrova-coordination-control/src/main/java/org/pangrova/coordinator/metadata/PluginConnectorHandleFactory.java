package org.pangrova.coordinator.metadata;

import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.protocol.catalog.PaimonInsertContext;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.exception.CatalogProviderNotFoundException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * Creates Coordinator catalog handles from the role-owned connector inventory.
 */
public final class PluginConnectorHandleFactory implements ConnectorHandleFactory,
        org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess {

    private static final Logger LOG = LoggerFactory.getLogger(PluginConnectorHandleFactory.class);

    private final ConnectorPluginInventory plugins;
    private final SecretResolver secretResolver;
    private final Function<CatalogDescriptor, Optional<NativeDatasetControlPlane>> nativeControl;
    private final Function<CatalogDescriptor, Optional<ExternalSourceRegistrationService>> externalRegistration;
    private final Function<CatalogDescriptor,
            Optional<org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery>> originalRead;
    private final Function<CatalogDescriptor, Optional<org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery>>
            externalReadDiscovery;
    private final Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>>
            sourceCatalog;
    private final Function<CatalogDescriptor, Optional<ManagedTableCatalogAuthority>> tableCatalog;

    /** Creates a factory for catalogs with no managed source publication capability. */
    public PluginConnectorHandleFactory(ClassLoader spiClassLoader, SecretResolver secretResolver,
            Function<CatalogDescriptor, Optional<NativeDatasetControlPlane>> nativeControl) {
        this(spiClassLoader, secretResolver, nativeControl, descriptor -> Optional.empty());
    }

    /** Creates a factory with managed source publication wiring. */
    public PluginConnectorHandleFactory(ClassLoader spiClassLoader, SecretResolver secretResolver,
            Function<CatalogDescriptor, Optional<NativeDatasetControlPlane>> nativeControl,
            Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>>
                    sourceCatalog) {
        this(spiClassLoader, secretResolver, nativeControl, sourceCatalog,
                Optional.empty());
    }

    /** Creates a factory with an optional external plugin root. */
    public PluginConnectorHandleFactory(ClassLoader spiClassLoader, SecretResolver secretResolver,
            Function<CatalogDescriptor, Optional<NativeDatasetControlPlane>> nativeControl,
            Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>>
                    sourceCatalog,
            Optional<Path> pluginDirectory) {
        this(spiClassLoader, secretResolver, nativeControl, sourceCatalog, pluginDirectory,
                descriptor -> Optional.empty());
    }

    /** Explicit qualified host metadata-only registration; existing constructors remain unavailable. */
    public PluginConnectorHandleFactory(ClassLoader spiClassLoader, SecretResolver secretResolver,
            Function<CatalogDescriptor, Optional<NativeDatasetControlPlane>> nativeControl,
            Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>>
                    sourceCatalog, Optional<Path> pluginDirectory,
            Function<CatalogDescriptor, Optional<ExternalSourceRegistrationService>> externalRegistration) {
        this(spiClassLoader, secretResolver, nativeControl, sourceCatalog, pluginDirectory, externalRegistration,
                descriptor -> Optional.empty());
    }

    /** Supplies catalog read discovery without conferring registration or plugin privileges. */
    public PluginConnectorHandleFactory(ClassLoader spiClassLoader, SecretResolver secretResolver,
            Function<CatalogDescriptor, Optional<NativeDatasetControlPlane>> nativeControl,
            Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>>
                    sourceCatalog, Optional<Path> pluginDirectory,
            Function<CatalogDescriptor, Optional<ExternalSourceRegistrationService>> externalRegistration,
            Function<CatalogDescriptor, Optional<org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery>>
                    externalReadDiscovery) {
        this(spiClassLoader, secretResolver, nativeControl, sourceCatalog, pluginDirectory, externalRegistration,
                externalReadDiscovery, descriptor -> Optional.empty());
    }

    /** Supplies catalog read discovery without conferring registration or plugin privileges. */
    public PluginConnectorHandleFactory(ClassLoader spiClassLoader, SecretResolver secretResolver,
            Function<CatalogDescriptor, Optional<NativeDatasetControlPlane>> nativeControl,
            Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>>
                    sourceCatalog, Optional<Path> pluginDirectory,
            Function<CatalogDescriptor, Optional<ExternalSourceRegistrationService>> externalRegistration,
            Function<CatalogDescriptor, Optional<org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery>>
                    externalReadDiscovery,
            Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery>>
                    originalRead) {
        this(spiClassLoader, secretResolver, nativeControl, sourceCatalog, pluginDirectory, externalRegistration,
                externalReadDiscovery, originalRead, descriptor -> Optional.empty());
    }

    /** Adds verified internal Meta managed table-catalog authority; existing constructors stay unavailable. */
    public PluginConnectorHandleFactory(ClassLoader spiClassLoader, SecretResolver secretResolver,
            Function<CatalogDescriptor, Optional<NativeDatasetControlPlane>> nativeControl,
            Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>>
                    sourceCatalog, Optional<Path> pluginDirectory,
            Function<CatalogDescriptor, Optional<ExternalSourceRegistrationService>> externalRegistration,
            Function<CatalogDescriptor, Optional<org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery>>
                    externalReadDiscovery,
            Function<CatalogDescriptor, Optional<org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery>>
                    originalRead,
            Function<CatalogDescriptor, Optional<ManagedTableCatalogAuthority>> tableCatalog) {
        this.tableCatalog = java.util.Objects.requireNonNull(tableCatalog, "tableCatalog");
        this.originalRead = java.util.Objects.requireNonNull(originalRead);
        this.externalReadDiscovery = java.util.Objects.requireNonNull(externalReadDiscovery);
        this.secretResolver = secretResolver;
        this.nativeControl = java.util.Objects.requireNonNull(nativeControl, "nativeControl");
        this.sourceCatalog = java.util.Objects.requireNonNull(sourceCatalog);
        this.externalRegistration = java.util.Objects.requireNonNull(externalRegistration);
        this.plugins = ConnectorPluginInventory.open(spiClassLoader, ConnectorRole.COORDINATOR, pluginDirectory,
                ConnectorServiceContracts.INSTANCE);
    }

    @Override
    public Optional<org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery> externalIcebergReadDiscovery(
            CatalogDescriptor descriptor) {
        return externalReadDiscovery.apply(descriptor);
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery>
            externalRegistrationReadDiscovery(
            CatalogDescriptor descriptor) {
        if ("lance".equals(descriptor.provider())) return originalRead.apply(descriptor);
        if (!"paimon".equals(descriptor.provider()) || !descriptor.properties().containsKey("external_read_root")) {
            return Optional.empty();
        }
        return externalRegistration.apply(descriptor)
                .filter(org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery.class::isInstance)
                .map(org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery.class::cast);
    }

    @Override
    public CatalogHandle create(CatalogDescriptor descriptor) {
        if (descriptor.deploymentUse() != CatalogDeploymentUse.SERVING) {
            throw new IllegalArgumentException("A private metadata declaration has no serving connector handle");
        }
        String provider = descriptor.provider();
        ConnectorFactory factory = resolveFactory(provider);
        var storage = installedStorageContract(descriptor);
        Connector connector = createConnector(factory, descriptor, storage);
        LOG.info("event=connector_created connector={} provider={}", descriptor.name(), provider);
        return new ConnectorCatalogHandle(descriptor, connector, storage);
    }

    /**
     * Shuts down all isolated classloaders. Call on registry shutdown.
     */
    public void shutdown() {
        plugins.close();
    }

    /** Borrow a qualified bundled private service from this Coordinator role inventory. */
    @Internal
    public <T> Optional<T> bundledService(String provider, Class<T> service) {
        return plugins.bundledService(provider, service);
    }

    /** An installed connector must supply its required service from its own artifact. */
    @Internal
    public <T> Optional<ConnectorServiceLease<T>> acquireRequiredServiceIfInstalled(String provider, Class<T> service) {
        if (plugins.registry().find(provider).isEmpty()) return Optional.empty();
        return Optional.of(plugins.acquireService(provider, service).orElseThrow(() ->
                new IllegalStateException("Installed connector " + provider + " requires service "
                        + service.getName())));
    }

    /** Borrow from the exact Coordinator role, including a separately installed catalog plugin. */
    @Override
    public <T> Optional<ConnectorServiceLease<T>> acquireService(String provider, Class<T> service) {
        return plugins.acquireService(provider, service);
    }

    @Override
    public CatalogDescriptor sealForPublication(CatalogDescriptor descriptor) {
        resolveFactory(descriptor.provider());
        var installed = installedStorageContract(descriptor);
        CatalogStorageRoutingContract.validateRaw(installed, descriptor.properties());
        return descriptor.withStorageContract(installed);
    }

    private ConnectorStorageContract installedStorageContract(CatalogDescriptor descriptor) {
        var storage = plugins.registry().storageContract(descriptor.provider());
        return CatalogStorageRoutingContract.requireInstalledIdentity(storage, descriptor.storageContract());
    }

    /** Open a statement-owned handle with no other catalog or mutation capabilities. */
    @Internal
    public ConnectorCatalogHandle openPaimonInsert(CatalogDescriptor descriptor, PaimonInsertContext context) {
        var initial = context.original();
        var declaration = initial.declaration();
        var deployment = declaration.deployment();
        if (descriptor.deploymentUse() != CatalogDeploymentUse.SERVING || !"paimon".equals(descriptor.provider())
                || !descriptor.provider().equals(declaration.provider())
                || !descriptor.name().equals(deployment.catalog())
                || !descriptor.incarnationId().equals(deployment.incarnation())
                || descriptor.revision() != deployment.revision()
                || !descriptor.allowedTenants().equals(declaration.allowedTenants())
                || !descriptor.properties().equals(declaration.properties())
                || !java.util.Objects.equals(descriptor.storageContract(), declaration.storageContract())) {
            throw new SecurityException("Paimon INSERT catalog declaration changed");
        }
        var factory = resolveFactory(descriptor.provider());
        var storage = installedStorageContract(descriptor);
        CatalogStorageRoutingContract.validateRaw(storage, descriptor.properties());
        var resolved = resolveProperties(descriptor.providerProperties(), initial.root().tenant());
        CatalogStorageRoutingContract.validateResolved(storage, descriptor.properties(), resolved);
        factory.validateConfiguration(resolved);
        context.requireCurrent().run();
        return new ConnectorCatalogHandle(descriptor, factory.create(descriptor.name(), resolved, context), storage);
    }

    private ConnectorFactory resolveFactory(String provider) {
        return plugins.registry().find(provider).orElseThrow(() -> new CatalogProviderNotFoundException(
                "No ConnectorFactory found for provider '" + provider + "'"));
    }

    private Connector createConnector(ConnectorFactory factory, CatalogDescriptor descriptor,
            ConnectorStorageContract storage) {
        CatalogStorageRoutingContract.validateRaw(storage, descriptor.properties());
        Map<String, String> resolvedProps = resolveProperties(descriptor.providerProperties(), null);
        CatalogStorageRoutingContract.validateResolved(storage, descriptor.properties(), resolvedProps);
        Optional<NativeDatasetControlPlane> port = java.util.Objects.requireNonNull(nativeControl.apply(descriptor));
        var source = java.util.Objects.requireNonNull(sourceCatalog.apply(descriptor));
        var external = java.util.Objects.requireNonNull(externalRegistration.apply(descriptor));
        var table = java.util.Objects.requireNonNull(tableCatalog.apply(descriptor));
        ConnectorContext context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return port; }
            @Override public Optional<ExternalSourceRegistrationService> externalSourceRegistration() { return external; }
            @Override public Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog> managedSourceCatalog() { return source; }
            @Override public Optional<ManagedTableCatalogAuthority> managedTableCatalogAuthority() { return table; }
        };
        factory.validateConfiguration(resolvedProps);
        return factory.create(descriptor.name(), resolvedProps, context);
    }

    private Map<String, String> resolveProperties(Map<String, String> properties, String tenant) {
        Map<String, String> resolved = new HashMap<>(properties.size());
        properties.forEach((key, value) -> resolved.put(
                key, SecretTemplates.resolve(secretResolver, value, tenant)));
        return resolved;
    }
}
