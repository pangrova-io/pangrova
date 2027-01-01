package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.plugin.ConnectorServiceDiscovery;

import java.util.List;
import java.util.Objects;
import java.util.ServiceLoader;

/** Every bundled connector service contract is resolved from an explicit literal ServiceLoader site. */
public final class ConnectorServiceContracts implements ConnectorServiceDiscovery {
    public static final ConnectorServiceContracts INSTANCE = new ConnectorServiceContracts();

    private ConnectorServiceContracts() {}

    @Override
    public <T> List<ServiceLoader.Provider<T>> providers(Class<T> service, ClassLoader loader) {
        Objects.requireNonNull(service, "service");
        Objects.requireNonNull(loader, "loader");
        if (service == PaimonCatalogFormat.class) {
            return cast(ServiceLoader.load(PaimonCatalogFormat.class, loader).stream().toList());
        }
        if (service == IcebergOriginalSdkWriteFormat.class) {
            return cast(ServiceLoader.load(IcebergOriginalSdkWriteFormat.class, loader).stream().toList());
        }
        if (service == IcebergCompactionCatalogFormat.class) {
            return cast(ServiceLoader.load(IcebergCompactionCatalogFormat.class, loader).stream().toList());
        }
        if (service == IcebergCompactionPlanningFormat.class) {
            return cast(ServiceLoader.load(IcebergCompactionPlanningFormat.class, loader).stream().toList());
        }
        if (service == IcebergCompactionFinalizationFormat.class) {
            return cast(ServiceLoader.load(IcebergCompactionFinalizationFormat.class, loader).stream().toList());
        }
        if (service == LanceCompactionCatalogFormat.class) {
            return cast(ServiceLoader.load(LanceCompactionCatalogFormat.class, loader).stream().toList());
        }
        if (service == LanceDeclarationFormat.class) {
            return cast(ServiceLoader.load(LanceDeclarationFormat.class, loader).stream().toList());
        }
        if (service == LanceRecordedCompactionPlanningFormat.class) {
            return cast(ServiceLoader.load(LanceRecordedCompactionPlanningFormat.class, loader).stream().toList());
        }
        if (service == RecordedCompactionPlanningFactory.class) {
            return cast(ServiceLoader.load(RecordedCompactionPlanningFactory.class, loader).stream().toList());
        }
        if (service == ExternalTableMetadataFormat.class) {
            return cast(ServiceLoader.load(ExternalTableMetadataFormat.class, loader).stream().toList());
        }
        throw new IllegalArgumentException("Unsupported bundled connector service contract: " + service.getName());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static <T> List<ServiceLoader.Provider<T>> cast(List<? extends ServiceLoader.Provider<?>> providers) {
        return (List) providers;
    }
}
