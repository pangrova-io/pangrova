package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalLanceObservationTest {
    @Test
    void retainsOneImmutableOriginalObjectInventory() {
        verifyInventory("s3", StorageType.S3);
    }

    @Test
    void retainsOriginalOssInventoryWithoutTranslatingProvider() {
        verifyInventory("oss", StorageType.OSS);
    }

    private static void verifyInventory(String scheme, StorageType provider) {
        var deployment = new SourceCatalogDeployment("lake", "incarnation", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("raw", "events"));
        String root = scheme + "://lake-bucket/events";
        byte[] schema = "schema".getBytes(StandardCharsets.UTF_8);
        byte[] manifest = "manifest".getBytes(StandardCharsets.UTF_8);
        String digest = Sha256Digests.sha256Hex(manifest);
        String uri = root + "/_versions/1.manifest";
        var receipt = new Receipt("a".repeat(64), uri, "provider-version", manifest.length, digest);
        var registration = new ExternalSourceRegistration(key, "registration", root, 1,
                HexFormat.of().parseHex(Sha256Digests.sha256Hex(schema)), HexFormat.of().parseHex(digest),
                schema, deployment.revision());
        var original = new ArrayList<>(List.of(receipt));
        var observation = new ExternalLanceObservation(deployment, registration, uri, original);
        assertThat(observation.storageType()).isEqualTo(provider);
        original.clear();
        assertThat(observation.objects()).containsExactly(receipt);
        assertThatThrownBy(() -> observation.objects().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThat(observation.objects()).containsExactly(receipt);
    }
}
