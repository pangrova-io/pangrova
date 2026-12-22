package org.pangrova.execution.api.ownership;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.util.List;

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

    @Test
    void canonicalInventoryPreservesTheDurableSingleOutputShape() throws Exception {
        String oldPayload = """
                {"tenantId":"tenant","provider":"paimon","catalogName":"catalog","catalogIncarnation":"incarnation",
                 "catalogRevision":1,"targetTable":"db.table","outputHandleSha256":"%s","baseSnapshotId":-1,
                 "writeId":"write","generation":"generation","objectLocation":"s3://warehouse/data/first",
                 "allocationSha256":"%s"}
                """.formatted("f".repeat(64), "a".repeat(64));

        var issuance = CanonicalJsonMapper.readValue(oldPayload, PhysicalWriteIssuance.class);
        assertThat(issuance).isEqualTo(allocation("s3://warehouse/data/first"));
        assertThat(issuance.locations()).containsExactly("s3://warehouse/data/first");
        String serialized = CanonicalJsonMapper.writeValueAsString(issuance);
        assertThat(CanonicalJsonMapper.readTree(serialized)).isEqualTo(CanonicalJsonMapper.readTree(oldPayload));
        assertThat(CanonicalJsonMapper.readTree(serialized).has("outputLocations")).isFalse();
    }

    @Test
    void canonicalInventoryPreservesTheOrderedMultiOutputShape() throws Exception {
        var outputs = List.of("oss://warehouse/data/first", "oss://warehouse/data/second");
        var issuance = new PhysicalWriteIssuance("tenant", "paimon", "catalog", "incarnation", 1,
                "db.table", "f".repeat(64), -1, "write", "generation", outputs.get(0), "a".repeat(64), outputs);

        String serialized = CanonicalJsonMapper.writeValueAsString(issuance);
        var document = CanonicalJsonMapper.readTree(serialized);
        assertThat(document.size()).isEqualTo(13);
        assertThat(document.get("outputLocations").get(0).asText()).isEqualTo(outputs.get(0));
        assertThat(document.get("outputLocations").get(1).asText()).isEqualTo(outputs.get(1));
        assertThat(document.has("locations")).isFalse();
        var reopened = CanonicalJsonMapper.readValue(serialized, PhysicalWriteIssuance.class);
        assertThat(reopened).isEqualTo(issuance);
        assertThat(reopened.locations()).containsExactlyElementsOf(outputs);
    }

    private static PhysicalWriteIssuance allocation(String location) {
        return new PhysicalWriteIssuance("tenant", "paimon", "catalog", "incarnation", 1,
                "db.table", "f".repeat(64), -1, "write", "generation", location, "a".repeat(64));
    }
}
