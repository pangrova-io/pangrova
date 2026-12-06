package org.pangrova.connector.api.plugin;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Connector-owned, immutable declaration of the standard catalog storage routing contract.
 *
 * <p>The declaration describes routing validation and execution binding requirements, not
 * the availability of a Native backend, operation or exact revision reader. It contains
 * no credentials, SDK types, resource handles or process-dependent values.</p>
 */
public record ConnectorStorageContract(String provider, int revision, Map<WarehouseRoute, RoutePolicy> routes) {

    public ConnectorStorageContract {
        if (provider == null || provider.isBlank() || revision <= 0) {
            throw new IllegalArgumentException(
                    "A connector storage contract requires a provider and positive revision");
        }
        routes = Map.copyOf(routes);
        if (!routes.keySet().equals(Set.of(WarehouseRoute.values()))) {
            throw new IllegalArgumentException("Connector storage contract must declare every warehouse route");
        }
    }

    /** Unrelated connectors explicitly opt out of the standard warehouse routing contract. */
    public static ConnectorStorageContract unscoped(String provider) {
        return new ConnectorStorageContract(provider, 1, Map.of(
                WarehouseRoute.S3, RoutePolicy.OUTSIDE_STANDARD_ROUTING,
                WarehouseRoute.OSS, RoutePolicy.OUTSIDE_STANDARD_ROUTING,
                WarehouseRoute.OTHER, RoutePolicy.OUTSIDE_STANDARD_ROUTING));
    }

    /** Classifies an unresolved declaration; malformed or hidden routes still require validation. */
    public RoutePolicy policyFor(Map<String, String> properties) {
        Objects.requireNonNull(properties, "properties");
        String warehouse = properties.getOrDefault("warehouse", "");
        WarehouseRoute route = warehouse.startsWith("s3://") ? WarehouseRoute.S3
                : warehouse.startsWith("oss://") ? WarehouseRoute.OSS : WarehouseRoute.OTHER;
        return routes.get(route);
    }

    /** Raw declaration categories, not a list of supported physical backends. */
    public enum WarehouseRoute {
        S3,
        OSS,
        OTHER
    }

    /** Validation and standard Native binding requirements remain separate from backend qualification. */
    public enum RoutePolicy {
        OUTSIDE_STANDARD_ROUTING,
        VALIDATE_ONLY,
        REQUIRE_STANDARD_BINDING
    }
}
