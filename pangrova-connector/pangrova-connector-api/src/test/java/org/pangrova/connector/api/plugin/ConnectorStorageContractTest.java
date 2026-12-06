package org.pangrova.connector.api.plugin;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.plugin.ConnectorStorageContract.RoutePolicy;
import org.pangrova.connector.api.plugin.ConnectorStorageContract.WarehouseRoute;

import java.util.EnumMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConnectorStorageContractTest {
    @Test
    void freezesCompleteRouteDeclaration() {
        var routes = new EnumMap<WarehouseRoute, RoutePolicy>(WarehouseRoute.class);
        routes.put(WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING);
        routes.put(WarehouseRoute.OSS, RoutePolicy.VALIDATE_ONLY);
        routes.put(WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY);
        var contract = new ConnectorStorageContract("lake", 1, routes);
        routes.clear();
        assertThat(contract.policyFor(Map.of("warehouse", "s3://bucket/root")))
                .isEqualTo(RoutePolicy.REQUIRE_STANDARD_BINDING);
        assertThat(contract.policyFor(Map.of("warehouse", "oss://bucket/root")))
                .isEqualTo(RoutePolicy.VALIDATE_ONLY);
        assertThat(contract.policyFor(Map.of("warehouse", "/tmp/lake")))
                .isEqualTo(RoutePolicy.VALIDATE_ONLY);
        assertThat(contract.policyFor(Map.of())).isEqualTo(RoutePolicy.VALIDATE_ONLY);
        assertThat(contract.routes()).hasSize(3);
    }

    @Test
    void requiresAnExplicitCompleteDeclaration() {
        assertThatThrownBy(() -> new ConnectorStorageContract("lake", 1, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectorStorageContract("lake", 0, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(ConnectorStorageContract.unscoped("plugin").routes().values())
                .containsOnly(RoutePolicy.OUTSIDE_STANDARD_ROUTING);
    }
}
