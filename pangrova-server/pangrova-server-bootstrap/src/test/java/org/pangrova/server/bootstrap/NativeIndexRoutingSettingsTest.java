package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeIndexRoutingSettingsTest {
    @Test
    void bothDeploymentRecordsRetainOnlyTheirOriginalRoutingAndCatalogBytes() {
        var routing = new HashMap<>(Map.of("path-style-access", "true"));
        byte[] binding = {1, 2, 3};
        var read = new NativeIndexDeploymentInputs.Settings("tenant", "s3://bucket/root", StorageType.S3,
                "https://storage.example", "test", routing, binding, 4, 5, "env:FIXTURE_KEY");
        var write = new NativeIndexDeploymentInputs.OutputSettings("tenant", "s3://bucket/root", StorageType.S3,
                "https://storage.example", "test", routing, binding, 4, 5);
        routing.put("path-style-access", "false");
        binding[0] = 0;
        read.catalogBinding()[1] = 0;
        write.catalogBinding()[2] = 0;
        assertThat(read.catalogBinding()).containsExactly(1, 2, 3);
        assertThat(write.catalogBinding()).containsExactly(1, 2, 3);
        assertThat(read.routingOptions()).containsExactlyEntriesOf(Map.of("path-style-access", "true"));
        assertThat(write.routingOptions()).isEqualTo(read.routingOptions());
        assertThatThrownBy(() -> read.routingOptions().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> write.routingOptions().clear()).isInstanceOf(UnsupportedOperationException.class);
    }
}
