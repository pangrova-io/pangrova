package org.pangrova.query.api.journal;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PhysicalWriteIssuanceTest {
    @ParameterizedTest
    @ValueSource(strings = {"/data/my table/file.lance", "file:/data/table/file.lance",
            "file:///data/caf%C3%A9/file.lance", "s3://warehouse/db/bucket-0/file.lance",
            "oss://warehouse/db/bucket-0/file.lance"})
    void retainsTheExactPhysicalProviderLocation(String location) {
        assertThat(allocation(location).objectLocation()).isEqualTo(location);
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3://warehouse/opaque?signature=private", "s3://user:token@warehouse/file",
            "https://warehouse/file", "file://remote/file", "s3://warehouse/file#private",
            "oss://warehouse/file?temporary=private"})
    void credentialBearingAndEndpointUrisCannotEnterOperatorInventory(String location) {
        assertThatThrownBy(() -> allocation(location))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("Invalid physical storage location");
    }

    private static PhysicalWriteIssuance allocation(String location) {
        return new PhysicalWriteIssuance("tenant", "paimon", "catalog", "incarnation", 1,
                "db.table", "f".repeat(64), -1, "write", "generation", location, "a".repeat(64));
    }
}
