package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaNativeTableReadTest {
    private static final String ROOT = "s3://native-data/warehouse";
    private static final String PRIVATE = ROOT + "/__pangrova_materializations/tenant/first";
    private static final String ENDPOINT = "https://127.0.0.1:29000";
    private static final String FIRST_SCOPE = "51bb7b5fa7bd9d9b534d979ae1d84b7aea9b29fc6935aef21029aee79498d582";

    private static ObjectLocation local(String root, String endpoint) {
        return ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE,
                StorageType.S3, root, endpoint, "us-east-1", Map.of(), Map.of("path-style-access", "true"));
    }

    @Test
    void observerReopensOnlyTheExactPrivateOrOrdinaryRoot() {
        var warehouse = local(ROOT, ENDPOINT);
        var read = MetaNativeTableRead.select(warehouse, PRIVATE, FIRST_SCOPE).orElseThrow();
        assertThat(read).isEqualTo(local(PRIVATE, ENDPOINT));
        var receipt = read.exactTarget("metadata/v1.json", 21);
        assertThat(receipt.objectKey()).isEqualTo("warehouse/__pangrova_materializations/tenant/first/metadata/v1.json");
        assertThat(receipt.scopeSha256()).isEqualTo(FIRST_SCOPE);
        var ordinary = ROOT + "/default/orders";
        var selected = local(ordinary, ENDPOINT);
        assertThat(MetaNativeTableRead.select(warehouse, ordinary, selected.revisionScopeSha256())).contains(selected);
        assertThat(MetaNativeTableRead.select(warehouse, ordinary, FIRST_SCOPE)).isEmpty();
        assertThat(MetaNativeTableRead.select(warehouse, PRIVATE, warehouse.revisionScopeSha256())).isEmpty();
        assertThat(MetaNativeTableRead.select(warehouse, PRIVATE + "-second", FIRST_SCOPE)).isEmpty();
    }

    @Test
    void rejectAChangedRouteOrAnObjectOutsideTheGrantedPrefix() {
        var warehouse = local(ROOT, ENDPOINT);
        assertThat(MetaNativeTableRead.select(local(ROOT, "https://127.0.0.1:29001"), PRIVATE, FIRST_SCOPE)).isEmpty();
        for (var other : new String[]{ROOT, ROOT + "-shadow/db/t", "s3://native-proof/warehouse/db/t"}) {
            assertThat(MetaNativeTableRead.select(warehouse, other, local(other, ENDPOINT).revisionScopeSha256())).isEmpty();
        }
        assertThatThrownBy(() -> MetaNativeTableRead.select(warehouse, ROOT + "/../other", FIRST_SCOPE))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void awsRetainsItsAccountBoundOriginalWithoutLocalDerivation() {
        var options = Map.of("path-style-access", "false", "expected-bucket-owner", "123456789012",
                "sse-type", "AES256");
        var warehouse = ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE,
                StorageType.S3, ROOT, "", "us-east-1", Map.of(), options);
        assertThat(MetaNativeTableRead.select(warehouse, PRIVATE, warehouse.revisionScopeSha256()))
                .contains(warehouse);
        assertThat(MetaNativeTableRead.select(warehouse, PRIVATE, FIRST_SCOPE)).isEmpty();
    }
}
