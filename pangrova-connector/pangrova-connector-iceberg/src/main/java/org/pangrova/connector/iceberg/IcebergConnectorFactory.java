package org.pangrova.connector.iceberg;

import org.pangrova.common.client.query.PublicQuerySettingSchema;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.common.enums.StorageType;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;

import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.constants.ConnectorFactoryContract;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;

import java.net.URI;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Factory for creating Iceberg connector instances with real Catalog.
 * Resolves the configured SDK catalog type without substituting another backend.
 * Delegates catalog construction to Iceberg CatalogUtil or RESTCatalog directly.
 */
public class IcebergConnectorFactory implements ConnectorFactory,
        org.pangrova.connector.api.plugin.ManagedInsertFactory {
    @Override
    public org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec managedOutputCodec() {
        return new org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec();
    }

    @Override
    public Sink bindManagedInsert(Map<String, String> resolved, Metadata metadata,
            org.pangrova.connector.api.session.ConnectorSession session,
            org.pangrova.connector.api.metadata.ConnectorOutputTableHandle handle, long deadlineEpochMs) {
        var properties = normalizeCatalogProperties(resolved);
        if (!"meta".equals(properties.get("type")) || !IcebergScopedFileIO.isScoped(properties)) {
            throw new IllegalArgumentException("Managed INSERT requires its selected Meta object-store deployment");
        }
        IcebergScopedFileIO.validate(properties);
        return new IcebergManagedInsert(properties, metadata, session,
                (org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle) handle, deadlineEpochMs);
    }

    private static final String CATALOG_TYPE_KEY = "catalog-type";
    private static final String CATALOG_TYPE_REST = "rest";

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
                WarehouseRoute.OSS, RoutePolicy.VALIDATE_ONLY,
                WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY));
    }

    @Override
    public void validateConfiguration(Map<String, String> config) {
        var properties = normalizeCatalogProperties(config);
        IcebergScopedFileIO.validate(properties);
    }

    @Override
    public String getName() {
        return "iceberg";
    }

    private static final String ENCRYPTION_ACCESSIBLE_KEYS = "encryption.accessible-keys";

    @Override
    public Connector create(String catalogName, Map<String, String> config, ConnectorContext context) {
        Map<String, String> properties = normalizeCatalogProperties(config);
        IcebergScopedFileIO.validate(properties);
        boolean metaType = "meta".equals(properties.get("type"));
        var tableAuthority = context == null
                ? java.util.Optional.<ManagedTableCatalogAuthority>empty()
                : context.managedTableCatalogAuthority();
        if (metaType && tableAuthority.isEmpty()) {
            throw new IllegalArgumentException(
                    "Iceberg catalog type=meta requires verified internal Meta managed catalog authority");
        }
        var source = context == null ? java.util.Optional.<ManagedSourceCatalog>empty()
                : context.managedSourceCatalog();
        if (source.orElse(null) instanceof ManagedSourceCatalog.SelectedNative selected) {
            var declaration = selected.selectedDeclaration();
            if (!metaType || !IcebergScopedFileIO.isScoped(properties)
                    || !"iceberg".equals(declaration.provider())
                    || !catalogName.equals(declaration.deployment().catalog())
                    || !selected.deployment().equals(declaration.deployment())
                    || !properties.get("warehouse").equals(declaration.properties().get("warehouse"))) {
                throw new SecurityException("Selected Iceberg owner must match the managed catalog deployment");
            }
        } else if (metaType && source.isPresent()) {
            throw new SecurityException("Managed Iceberg reads require a session-qualified source owner");
        }
        Set<String> accessibleKeys = parseAccessibleKeys(properties.get(ENCRYPTION_ACCESSIBLE_KEYS));
        var hadoopConf = new org.apache.hadoop.conf.Configuration();
        Catalog catalog;
        FileIO fileIO = null;
        if (tableAuthority.isPresent() && !metaType) {
            throw new IllegalArgumentException(
                    "Managed Meta table catalog authority requires an explicit Iceberg type=meta catalog");
        }
        if (tableAuthority.isPresent()) {
            hadoopConf.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
            hadoopConf.setBoolean("fs.file.impl.disable.cache", true);
            hadoopConf.set("fs.defaultFS", "file:///");
            properties.forEach(hadoopConf::set);
            FileIO selected;
            if (IcebergScopedFileIO.isScoped(properties)) {
                selected = IcebergScopedFileIO.managed(properties, tableAuthority.orElseThrow());
            } else {
                selected = new HadoopFileIO(hadoopConf);
            }
            try {
                catalog = new MetaIcebergCatalog(catalogName, tableAuthority.orElseThrow(),
                        IcebergCatalogSessionScope::requireCurrent, selected, properties,
                        properties.get("warehouse"));
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, selected);
                throw failure;
            }
            fileIO = selected;
        } else if (IcebergScopedFileIO.isScoped(properties)) {
            var scoped = IcebergScopedFileIO.create(properties);
            try {
                catalog = IcebergJdbcCatalogScope.open(catalogName, properties, hadoopConf, scoped);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, scoped);
                throw failure;
            }
            fileIO = scoped;
        } else if (CATALOG_TYPE_REST.equals(properties.get("type"))) {
            properties.forEach(hadoopConf::set);
            hadoopConf.set("fs.defaultFS", "file:///");
            hadoopConf.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
            hadoopConf.setBoolean("fs.file.impl.disable.cache", true);
            var rest = new IcebergRestCatalogWithoutImplicitS3();
            try {
                rest.setConf(hadoopConf);
                rest.initialize(catalogName, properties);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, rest);
                throw failure;
            }
            catalog = rest;
        } else {
            // Keep local catalogs isolated from Hadoop's process-wide filesystem cache.
            hadoopConf.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
            hadoopConf.setBoolean("fs.file.impl.disable.cache", true);
            properties.forEach(hadoopConf::set);
            fileIO = new HadoopFileIO(hadoopConf);
            try {
                catalog = "jdbc".equals(properties.get("type"))
                        ? IcebergJdbcCatalogScope.open(catalogName, properties, hadoopConf, null)
                        : CatalogUtil.buildIcebergCatalog(catalogName, properties, hadoopConf);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, fileIO);
                throw failure;
            }
        }
        try {
            boolean exactTableNameLookup = catalog.getClass() == JdbcCatalog.class
                    && properties.getOrDefault("uri", "").startsWith("jdbc:postgresql:");
            var accepted = IcebergAcceptedReads.NONE;
            // Dedicated CREATE and INSERT handles carry only the table authority.
            if (IcebergScopedFileIO.isScoped(properties) && source.isPresent()) {
                String warehouse = properties.get("warehouse");
                String scheme = URI.create(warehouse).getScheme();
                StorageType type = StorageType.valueOf(scheme.toUpperCase(Locale.ROOT));
                var profile = IcebergStorageProfile.from(warehouse, type, properties);
                accepted = new IcebergAcceptedReads(source, () ->
                        ObjectStoreProviders.openExplicit(profile));
            }
            var external = context == null
                    ? java.util.Optional.<org.pangrova.connector.api.metadata.ExternalSourceRegistrationService>empty()
                    : context.externalSourceRegistration();
            return new IcebergConnector(catalogName, catalog, fileIO, accessibleKeys,
                    exactTableNameLookup, accepted, external);
        } catch (RuntimeException | Error failure) {
            if (fileIO != null) ResourceCloser.closeOnFailure(failure, fileIO);
            if (catalog instanceof AutoCloseable owned) ResourceCloser.closeOnFailure(failure, owned);
            throw failure;
        }
    }

    private static java.util.Set<String> parseAccessibleKeys(String value) {
        if (value == null || value.isBlank()) {
            return java.util.Set.of();
        }
        java.util.Set<String> keys = new java.util.HashSet<>();
        for (String key : value.split(",")) {
            String trimmed = key.trim();
            if (!trimmed.isEmpty()) {
                keys.add(trimmed);
            }
        }
        return keys;
    }

    private static Map<String, String> normalizeCatalogProperties(Map<String, String> config) {
        Map<String, String> properties = new HashMap<>(config);
        String type = catalogType(config.get("type"), "type");
        String alias = catalogType(properties.remove(CATALOG_TYPE_KEY), CATALOG_TYPE_KEY);
        if (type != null && alias != null && !type.equals(alias)) {
            throw new IllegalArgumentException("Conflicting Iceberg catalog properties: type and catalog-type");
        }
        String selected = type != null ? type : alias;
        if (properties.containsKey("catalog-impl")) {
            requireProperty(properties, "catalog-impl", "custom");
            if (selected != null) {
                throw new IllegalArgumentException("Use either catalog-impl or a catalog type, not both");
            }
        } else {
            selected = selected != null ? selected : "hadoop";
            properties.put("type", selected);
        }
        if ("hadoop".equals(selected) || "jdbc".equals(selected) || "meta".equals(selected)) {
            requireProperty(properties, "warehouse", selected);
        }
        if ("jdbc".equals(selected) || "rest".equals(selected)) {
            requireProperty(properties, "uri", selected);
        }
        if ("rest".equals(selected) && properties.containsKey("catalog-impl")) {
            throw new IllegalArgumentException("REST Iceberg cannot mix type=rest and catalog-impl");
        }
        return properties;
    }

    private static String catalogType(String value, String key) {
        if (value == null) return null;
        if (value.isBlank()) throw new IllegalArgumentException("Iceberg " + key + " must not be blank");
        return value.trim().toLowerCase(Locale.ROOT);
    }

    private static void requireProperty(Map<String, String> properties, String key, String type) {
        String value = properties.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Iceberg " + type + " catalog requires '" + key + "'");
        }
    }

}
