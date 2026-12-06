package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.plugin.ConnectorStorageContract.RoutePolicy;
import org.pangrova.connector.api.enums.ConnectorRole;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonConnectorStorageContractTest {
    @Test
    void declaresStandardRoutingIndependentlyOfNativeQualification() {
        var factory = new PaimonConnectorFactory();
        var contract = factory.storageContract();
        assertThat(factory.roles()).containsExactlyInAnyOrder(ConnectorRole.COORDINATOR, ConnectorRole.WORKER);
        assertThat(contract.provider()).isEqualTo(factory.getName());
        assertThat(contract.policyFor(Map.of("warehouse", "s3://bucket/root")))
                .isEqualTo(RoutePolicy.REQUIRE_STANDARD_BINDING);
        assertThat(contract.policyFor(Map.of("warehouse", "oss://bucket/root")))
                .isEqualTo(RoutePolicy.REQUIRE_STANDARD_BINDING);
        assertThat(contract.policyFor(Map.of("warehouse", "/tmp/lake")))
                .isEqualTo(RoutePolicy.REQUIRE_STANDARD_BINDING);
    }
}
