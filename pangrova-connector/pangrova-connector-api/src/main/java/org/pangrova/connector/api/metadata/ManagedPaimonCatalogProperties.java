package org.pangrova.connector.api.metadata;

import java.util.Map;

/** The Paimon SDK does not own a "pangrova" metastore. One catalog selects one V17 authority. */
public final class ManagedPaimonCatalogProperties {
    private ManagedPaimonCatalogProperties() {}

    /** This selects a configuration, not a storage, SQL, or access grant. External catalogs remain independent. */
    public static boolean usesMeta(Map<String, String> properties) {
        boolean managed = isMeta(properties.get("type"));
        String sdkMetastore = properties.get("metastore");
        if (isMeta(properties.get("catalog-type"))
                || sdkMetastore != null && "pangrova".equalsIgnoreCase(sdkMetastore.trim())
                || managed && (sdkMetastore != null || properties.containsKey("catalog-impl")
                        || properties.containsKey("catalog-type"))) {
            throw new IllegalArgumentException("Managed Paimon requires type=meta without another catalog owner");
        }
        return managed;
    }

    private static boolean isMeta(String value) {
        return value != null && "meta".equalsIgnoreCase(value.trim());
    }
}
