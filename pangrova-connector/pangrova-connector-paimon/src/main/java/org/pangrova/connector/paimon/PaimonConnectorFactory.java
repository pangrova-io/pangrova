package org.pangrova.connector.paimon;

import org.pangrova.connector.api.metadata.ManagedPaimonCatalogProperties;
import org.pangrova.common.client.query.PublicQuerySettingSchema;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.options.Options;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.connector.api.constants.ConnectorFactoryContract;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;

import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.Set;

/**
 * Factory for creating Paimon connector instances with real Catalog.
 * The official SDK constructs filesystem and REST catalogs. Enrolled S3 reads use the host catalog.
 */
public class PaimonConnectorFactory implements ConnectorFactory {

    private static final String METASTORE_KEY = "metastore";
    private static final String METASTORE_REST = "rest";
    private static final String REST_URI_KEY = "uri";
    private static final String REST_CONTENT_TYPE_KEY = "header.Content-Type";

    private final Function<StorageProfile, ObjectStoreAccessorProvider> compactionProviders;

    /** Uses the process-owned filesystem SPI with each original, resolved catalog profile. */
    public PaimonConnectorFactory() {
        this(ObjectStoreProviders::openExplicit);
    }

    /** Allows a trusted host to supply the same filesystem SPI implementation explicitly. */
    public PaimonConnectorFactory(Function<StorageProfile, ObjectStoreAccessorProvider> compactionProviders) {
        this.compactionProviders = Objects.requireNonNull(compactionProviders);
    }

    @Override
    public Map<String, PublicQuerySettingSchema.Rule> publicQuerySettings(
            PublicQuerySettingSchema.CatalogResourceBounds bounds) {
        return bounds.eagerFirstStripeDeclaration();
    }

    @Override
    public int apiVersion() {
        return ConnectorFactoryContract.CURRENT_API_VERSION;
    }

    @Override
    public Set<ConnectorRole> roles() {
        return Set.of(ConnectorRole.COORDINATOR, ConnectorRole.WORKER);
    }

    @Override
    public ConnectorStorageContract storageContract() {
        return new ConnectorStorageContract(getName(), 1, Map.of(
                WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OTHER, RoutePolicy.REQUIRE_STANDARD_BINDING));
    }

    @Override
    public void validateConfiguration(Map<String, String> config) {
        String warehouse = config.getOrDefault("warehouse", "");
        if (ManagedPaimonCatalogProperties.usesMeta(config)) {
            if (!warehouse.startsWith("s3://") && !warehouse.startsWith("oss://")) {
                throw new IllegalArgumentException("Paimon accepted snapshot reads require an S3 or OSS warehouse");
            }
            PaimonObjectStoreCatalog.route(config);
            return;
        }
        if (warehouse.startsWith("oss:") || warehouse.startsWith("s3:")
                || warehouse.startsWith("s3a:") || warehouse.startsWith("s3n:")) {
            throw new IllegalArgumentException("Paimon object storage is not qualified for scoped Native execution");
        }
        if (METASTORE_REST.equalsIgnoreCase(config.get(METASTORE_KEY))
                && config.getOrDefault(REST_URI_KEY, "").isBlank()) {
            throw new IllegalArgumentException("REST catalog requires a nonblank 'uri' property");
        }
        for (String key : java.util.List.of("metastore", "warehouse", "temp-dir")) {
            if (config.containsKey(key) && config.get(key).isBlank()) {
                throw new IllegalArgumentException("Paimon " + key + " must not be blank");
            }
        }
    }

    static String defaultTempDir() {
        return java.nio.file.Path.of(System.getProperty("java.io.tmpdir"), "paimon-io").toString();
    }

    @Override
    public String getName() {
        return "paimon";
    }

    @Override
    public Connector create(String catalogName, Map<String, String> config, ConnectorContext context) {
        validateConfiguration(config);
        var external = context == null
                ? java.util.Optional.<org.pangrova.connector.api.metadata.ExternalSourceRegistrationService>empty()
                : context.externalSourceRegistration();
        if (ManagedPaimonCatalogProperties.usesMeta(config)) {
            var managed = context.managedSourceCatalog();
            var host = context instanceof org.pangrova.protocol.catalog.PaimonServingCatalog.InsertContext initial
                    ? java.util.Optional.<org.pangrova.protocol.catalog.PaimonServingCatalog>of(initial)
                    : managed.map(source -> {
                        if (!(source instanceof org.pangrova.protocol.catalog.PaimonServingCatalog.Provider provider)) {
                            throw new IllegalStateException(
                                    "Paimon serving requires its catalog publication authority");
                        }
                        return provider.paimonServingCatalog();
                    });
            var compaction = managed.filter(PaimonCompactionAuthority.Provider.class::isInstance)
                    .map(PaimonCompactionAuthority.Provider.class::cast)
                    .map(PaimonCompactionAuthority.Provider::paimonCompactionAuthority);
            var mow = managed.filter(PaimonCompactionAuthority.Provider.class::isInstance)
                    .map(PaimonCompactionAuthority.Provider.class::cast)
                    .map(PaimonCompactionAuthority.Provider::paimonMowCompactionQualification)
                    .orElse(PaimonCompactionAuthority.MowQualification.NONE);
            var dynamicHash = managed.filter(PaimonCompactionAuthority.Provider.class::isInstance)
                    .map(PaimonCompactionAuthority.Provider.class::cast)
                    .map(PaimonCompactionAuthority.Provider::paimonDynamicHashQualification)
                    .orElse(PaimonCompactionAuthority.DynamicHashQualification.NONE);
            var lookupMor = managed.filter(PaimonCompactionAuthority.Provider.class::isInstance)
                    .map(PaimonCompactionAuthority.Provider.class::cast)
                    .map(PaimonCompactionAuthority.Provider::paimonLookupMorCompactionQualification)
                    .orElse(PaimonCompactionAuthority.LookupMorQualification.NONE);
            return new PaimonServingConnector(catalogName, config, host, compaction,
                    compactionProviders, mow, dynamicHash, lookupMor, external);
        }
        String tempDir = config.getOrDefault("temp-dir", defaultTempDir());
        Catalog catalog = buildCatalog(config);
        try {
            return new PaimonConnector(catalogName, catalog, tempDir, external);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, catalog);
            throw failure;
        }
    }

    private Catalog buildCatalog(Map<String, String> config) {
        String metastore = config.get(METASTORE_KEY);
        if (METASTORE_REST.equalsIgnoreCase(metastore)) {
            return buildRestCatalog(config);
        }
        return buildFilesystemCatalog(config);
    }

    private Catalog buildRestCatalog(Map<String, String> config) {
        Options options = new Options();
        config.forEach(options::setString);
        options.setString("metastore", "rest");
        // Paimon's REST client sends a StringEntity for JSON requests, whose
        // default content type is text/plain. REST servers parsing JSON bodies
        // require an explicit application/json request header.
        if (!config.containsKey(REST_CONTENT_TYPE_KEY)) {
            options.setString(REST_CONTENT_TYPE_KEY, "application/json");
        }
        CatalogContext context = CatalogContext.create(options);
        return CatalogFactory.createCatalog(context);
    }

    private Catalog buildFilesystemCatalog(Map<String, String> config) {
        Options options = new Options();
        config.forEach(options::setString);
        if (!config.containsKey("warehouse")) {
            options.setString("warehouse", System.getProperty("java.io.tmpdir") + "/paimon-warehouse");
        }
        if (!config.containsKey("temp-dir")) {
            options.setString("temp-dir", defaultTempDir());
        }
        CatalogContext context = CatalogContext.create(options);
        return CatalogFactory.createCatalog(context);
    }
}
