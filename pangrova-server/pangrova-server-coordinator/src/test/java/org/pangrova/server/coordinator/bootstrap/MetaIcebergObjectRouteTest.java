package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.security.api.secret.SecretResolver;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaIcebergObjectRouteTest {
    private static final String ROOT = "oss://warehouse/iceberg/db/orders";
    private static final String PROFILE = "iceberg-warehouse";

    @Test
    void nativeReadAndCapturedOutputBindTheSameKmsRouteWithoutUsingExternalRegistrationSecrets() {
        var raw = new HashMap<>(Map.of("warehouse", "oss://warehouse/iceberg",
                "native.storage.oss.endpoint", "https://managed.example",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.sse-type", "KMS", "native.storage.oss.sse-kms-key-id", "key-a",
                "native.storage.oss.access-key", "${ENV:MANAGED_ID}",
                "native.storage.oss.secret-key", "${ENV:MANAGED_SECRET}"));
        raw.put("external.storage.oss.endpoint", "https://external.example");
        raw.put("external.storage.oss.access-key", "${ENV:EXTERNAL_ID}");
        var selected = new ArrayList<String>();
        SecretResolver resolver = ref -> {
            assertThat(ref.tenantId()).isEqualTo("tenant");
            selected.add(ref.key());
            return "resolved-" + ref.key();
        };
        var read = CatalogMetadataLocation.managedIceberg(raw, resolver, "tenant", ROOT, PROFILE, false);
        var output = CatalogMetadataLocation.managedIceberg(raw, resolver, "tenant", ROOT, PROFILE, true);
        assertThat(read.revisionScopeSha256()).isEqualTo(output.revisionScopeSha256());
        assertThat(selected).containsExactly("MANAGED_ID", "MANAGED_SECRET", "MANAGED_ID", "MANAGED_SECRET");
        assertThat(read.profile().endpoint()).isEqualTo("https://managed.example");
        var revision = read.exactRevision("metadata/v1.metadata.json", "original-version", 16);
        var receipt = new MetadataReceipt(ROOT + "/metadata/v1.metadata.json", revision, "a".repeat(64));
        MetaIcebergOriginals.requireReceipt(ROOT + "/", read, receipt);
        var foreignBucket = new MetadataReceipt(receipt.uri().replace("://warehouse/", "://sibling/"),
                revision, receipt.sha256());
        assertThatThrownBy(() -> MetaIcebergOriginals.requireReceipt(ROOT + "/", read, foreignBucket))
                .isInstanceOf(PangrovaException.class);
        raw.put("native.storage.oss.sse-kms-key-id", "key-b");
        var changed = CatalogMetadataLocation.managedIceberg(raw, resolver, "tenant", ROOT, PROFILE, false);
        assertThatThrownBy(() -> MetaIcebergOriginals.requireReceipt(ROOT + "/", changed, receipt))
                .isInstanceOf(PangrovaException.class);
        raw.remove("native.storage.oss.sse-type");
        raw.remove("native.storage.oss.sse-kms-key-id");
        assertThatThrownBy(() -> CatalogMetadataLocation.managedIceberg(raw, resolver, "tenant", ROOT, PROFILE, true))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
