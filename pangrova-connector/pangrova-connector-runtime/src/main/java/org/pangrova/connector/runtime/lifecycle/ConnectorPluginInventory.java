package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.common.client.query.PublicQuerySettingSchema;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.ConfigurationException;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorServiceDiscovery;
import org.pangrova.connector.runtime.classloader.DefaultConnectorClassLoaderFactory;
import org.pangrova.connector.runtime.classloader.ConnectorClassLoaderFactory;
import org.pangrova.connector.runtime.classloader.PluginClassLoader;
import org.pangrova.connector.runtime.discovery.ConnectorFactoryRegistry;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;

/** Role inventory; closing admission retains undrained plugin installations for a sequential retry. */
public final class ConnectorPluginInventory implements ConnectorServiceAccess, AutoCloseable {
    private final List<ConnectorPluginInstallation> installations;
    private final ConnectorServiceDiscovery serviceDiscovery;
    private ConnectorFactoryRegistry registry;
    // Bundled providers borrow the host loader, but their executable service
    // lifetimes still belong to this role's inventory.
    @GuardedBy("this")
    private int bundledServices;

    private ConnectorPluginInventory(ConnectorFactoryRegistry registry,
            List<ConnectorPluginInstallation> installations, ConnectorServiceDiscovery serviceDiscovery) {
        this.registry = registry;
        this.installations = installations;
        this.serviceDiscovery = serviceDiscovery;
    }

    /** Discovers bundled factories and every configured plugin before publishing any factories. */
    public static ConnectorPluginInventory open(ClassLoader parent, ConnectorRole role, Optional<Path> root,
            ConnectorServiceDiscovery serviceDiscovery) {
        return open(parent, role, root,
                new DefaultConnectorClassLoaderFactory(SharedPackagePolicy.NARROW, Set.of()), serviceDiscovery);
    }

    static ConnectorPluginInventory open(ClassLoader parent, ConnectorRole role, Optional<Path> root,
            ConnectorClassLoaderFactory isolation, ConnectorServiceDiscovery serviceDiscovery) {
        Objects.requireNonNull(role, "role");
        Objects.requireNonNull(parent, "parent");
        Objects.requireNonNull(serviceDiscovery, "serviceDiscovery");
        var factories = new ArrayList<ConnectorFactory>();
        ServiceLoader.load(ConnectorFactory.class, parent).forEach(factories::add);
        List<ConnectorPluginInstallation> installations = new ArrayList<>();
        try {
            if (root.isPresent()) {
                try (var entries = Files.list(root.get())) {
                    for (Path directory : entries.filter(Files::isDirectory).sorted().toList()) {
                        Path pluginName = directory.getFileName();
                        if (pluginName == null) {
                            throw new IllegalStateException("Connector plugin directory has no name: " + directory);
                        }
                        PluginClassLoader loader = isolation.createClassLoader(
                                pluginName.toString(), jarUrls(directory), parent);
                        var installation = new ConnectorPluginInstallation(loader);
                        installations.add(installation);
                        loadFactories(directory, installation, factories);
                    }
                }
            }
            return new ConnectorPluginInventory(ConnectorFactoryRegistry.of(factories, role), installations,
                    serviceDiscovery);
        } catch (IOException failure) {
            var invalid = new ConfigurationException(PangrovaErrorCode.CONFIG_INVALID_VALUE,
                    "Cannot scan connector plugin directory " + root, failure);
            release(installations, invalid);
            throw invalid;
        } catch (RuntimeException | Error failure) {
            release(installations, failure);
            throw failure;
        }
    }

    private static URL[] jarUrls(Path directory) throws IOException {
        List<URL> urls = new ArrayList<>();
        try (var entries = Files.list(directory)) {
            for (Path file : entries.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".jar")).sorted().toList()) {
                urls.add(file.toUri().toURL());
            }
        }
        return urls.toArray(URL[]::new);
    }

    private static void loadFactories(Path directory, ConnectorPluginInstallation installation,
            List<ConnectorFactory> factories) {
        var loader = installation.loader();
        int previous = factories.size();
        for (var provider : ServiceLoader.load(ConnectorFactory.class, loader).stream().toList()) {
            if (provider.type().getClassLoader() != loader) {
                throw new ConfigurationException(PangrovaErrorCode.CONFIG_INVALID_VALUE,
                        "Plugin " + directory + " does not contain its declared factory " + provider.type().getName());
            }
            var factory = loader.withContext(provider::get);
            factories.add(new IsolatedFactory(installation, factory));
        }
        if (previous == factories.size()) {
            throw new ConfigurationException(PangrovaErrorCode.CONFIG_INVALID_VALUE,
                    "No connector factory declared in plugin directory " + directory);
        }
    }

    /** Each entry point into a plugin factory sees its own SDK services and resources. */
    private record IsolatedFactory(ConnectorPluginInstallation installation, ConnectorFactory delegate)
            implements ConnectorFactory {
        @Override public String getName() { return installation.invoke(delegate::getName); }
        @Override public int apiVersion() { return installation.invoke(delegate::apiVersion); }
        @Override public Set<ConnectorRole> roles() { return installation.invoke(delegate::roles); }
        @Override public ConnectorStorageContract storageContract() {
            return installation.invoke(delegate::storageContract);
        }
        @Override
        public Map<String, PublicQuerySettingSchema.Rule> publicQuerySettings(
                PublicQuerySettingSchema.CatalogResourceBounds bounds) {
            return installation.invoke(() ->
                    PublicQuerySettingSchema.copyCatalogRules(delegate.publicQuerySettings(bounds)));
        }

        @Override
        public void validateConfiguration(Map<String, String> config) {
            installation.invoke(() -> {
                delegate.validateConfiguration(config);
                return null;
            });
        }

        @Override
        public Connector create(String catalogName, Map<String, String> config, ConnectorContext context) {
            var hostContext = ConnectorHostContext.capture(context, installation.loader());
            return installation.invoke(() -> {
                Connector connector = delegate.create(catalogName, config, hostContext);
                var scope = new ConnectorInvocationScope(installation.loader(), installation::releaseCatalog);
                Connector scoped = scope.connector(connector);
                installation.retainCatalog();
                return scoped;
            });
        }
    }

    /** Returns the published factories while the role still owns this inventory. */
    public synchronized ConnectorFactoryRegistry registry() {
        if (registry == null) throw new IllegalStateException("Connector plugin inventory is closed");
        return registry;
    }

    /**
     * Resolve a private service from the admitted bundled factory's own artifact.
     * Isolated installations deliberately cannot borrow an unqualified private service.
     */
    @Internal
    public synchronized <T> Optional<T> bundledService(String provider, Class<T> service) {
        return resolveBundledService(provider, service);
    }

    /** The same strict bundled discovery as the private legacy entry point, with a counted owner. */
    @Internal
    public synchronized <T> Optional<ConnectorServiceLease<T>> acquireBundledService(
            String provider, Class<T> service) {
        Objects.requireNonNull(service, "service");
        if (ConnectorFactory.class.isAssignableFrom(service)) {
            throw new IllegalArgumentException("Connector factories must use the scoped factory registry");
        }
        var installed = registry().find(provider);
        if (installed.isEmpty() || installed.get() instanceof IsolatedFactory) return Optional.empty();
        var owner = installed.orElseThrow().getClass().getClassLoader();
        return ConnectorServiceLease.withContext(owner, () -> resolveBundledService(provider, service)
                .map(instance -> retainBundledService(service, instance, owner)));
    }

    private <T> Optional<T> resolveBundledService(String provider, Class<T> service) {
        Objects.requireNonNull(service, "service");
        var installed = registry().find(provider);
        if (installed.isEmpty() || installed.get() instanceof IsolatedFactory) {
            return Optional.empty();
        }
        var factory = installed.get().getClass();
        var providers = serviceDiscovery.providers(service, factory.getClassLoader());
        if (providers.size() != 1 || !sameArtifact(factory, providers.get(0).type())) {
            throw new ConfigurationException(PangrovaErrorCode.CONFIG_INVALID_VALUE,
                    "Expected one bundled " + service.getName() + " from connector '" + provider + "'");
        }
        return Optional.of(providers.get(0).get());
    }

    /**
     * Opens a service only from the exact factory artifact admitted for this role. Dependencies
     * and unrelated bundled providers cannot supply it. Every active service lease pins its role
     * inventory; isolated leases additionally pin the owning installation's loader.
     */
    @Internal
    @Override
    public synchronized <T> Optional<ConnectorServiceLease<T>> acquireService(String provider, Class<T> service) {
        Objects.requireNonNull(service);
        if (ConnectorFactory.class.isAssignableFrom(service)) {
            throw new IllegalArgumentException("Connector factories must use the scoped factory registry");
        }
        var selected = registry().find(provider);
        if (selected.isEmpty()) return Optional.empty();
        var factory = selected.orElseThrow();
        if (factory instanceof IsolatedFactory isolated) {
            var installation = isolated.installation();
            return installation.invoke(() -> findService(isolated.delegate().getClass(), service).map(instance -> {
                var lease = new ConnectorServiceLease<>(service, instance, installation.loader(),
                        installation::releaseService);
                installation.retainService();
                return lease;
            }));
        }
        var owner = factory.getClass();
        return ConnectorServiceLease.withContext(owner.getClassLoader(), () -> findService(owner, service)
                .map(instance -> retainBundledService(service, instance, owner.getClassLoader())));
    }

    // Both admission paths hold this monitor; keep ownership accounting explicit at the mutator.
    private synchronized <T> ConnectorServiceLease<T> retainBundledService(
            Class<T> service, T instance, ClassLoader loader) {
        var lease = new ConnectorServiceLease<>(service, instance, loader, this::releaseBundledService);
        bundledServices = Math.incrementExact(bundledServices);
        return lease;
    }

    private synchronized void releaseBundledService() {
        bundledServices--;
    }

    private <T> Optional<T> findService(Class<?> factory, Class<T> service) {
        var matching = serviceDiscovery.providers(service, factory.getClassLoader()).stream()
                .filter(provider -> sameArtifact(factory, provider.type())).limit(2).toList();
        if (matching.size() > 1) {
            throw new ConfigurationException(PangrovaErrorCode.CONFIG_INVALID_VALUE,
                    "Multiple artifact-owned services for " + service.getName());
        }
        return matching.isEmpty() ? Optional.empty() : Optional.of(matching.get(0).get());
    }

    private static boolean sameArtifact(Class<?> factory, Class<?> service) {
        var owner = factory.getProtectionDomain().getCodeSource();
        var candidate = service.getProtectionDomain().getCodeSource();
        return factory.getClassLoader() == service.getClassLoader()
                && owner != null && candidate != null
                && owner.getLocation() != null && candidate.getLocation() != null
                && owner.getLocation().toExternalForm().equals(candidate.getLocation().toExternalForm());
    }

    @Override
    public synchronized void close() {
        registry = null;
        // Closing admission does not establish that a joined host service has drained.
        // Keep its lease owner until a subsequent successful physical release, just as
        // for an isolated installation. Other drainable installations may still close.
        var pending = bundledServices == 0 ? null : new IllegalStateException(
                "Connector plugin inventory has undrained bundled services: " + bundledServices);
        release(installations, pending);
        if (pending != null) throw pending;
    }

    private static void release(List<ConnectorPluginInstallation> installations, Throwable primary) {
        var releases = new ArrayList<Runnable>(installations.size());
        for (int index = installations.size() - 1; index >= 0; index--) {
            ConnectorPluginInstallation installation = installations.get(index);
            releases.add(() -> {
                installation.close();
                installations.remove(installation);
            });
        }
        ResourceCloser.closeAll(primary, releases.toArray(Runnable[]::new));
    }
}
