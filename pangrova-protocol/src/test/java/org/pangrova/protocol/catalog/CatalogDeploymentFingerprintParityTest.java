package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.metadata.ConnectorCatalogProperties;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.json.JsonMapperFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class CatalogDeploymentFingerprintParityTest {
    @Test
    void catalogAndTransportShareTheExactLegacyWireDigest() {
        var deployment = new SourceCatalogDeployment("湖", "rev-A", 7);
        var properties = new HashMap<>(Map.of("é", "📁", "a", "z"));
        var tenants = new HashSet<>(Set.of("β", "a"));
        var declaration = new SourceCatalogDeclaration(deployment, "paimon", properties, tenants);
        var transport = new CatalogDeploymentResponse("湖", "paimon", "rev-A", 7, properties, tenants);
        properties.clear();
        tenants.clear();
        var digest = CatalogDeploymentFingerprint.checksum(transport);
        assertThat(HexFormat.of().formatHex(digest.getDigest().toByteArray()))
                .isEqualTo("ee45b644b831b5541fffa5443a776798580e784ab393c756a2b35a986ccf2eba");
        assertThat(CatalogDeploymentFingerprint.matches(digest, declaration)).isTrue();
        assertThat(CatalogDeploymentFingerprint.matches(digest, transport)).isTrue();
        for (var changed : java.util.List.of(new SourceCatalogDeclaration(deployment, "iceberg",
                declaration.properties(), declaration.allowedTenants()),
                new SourceCatalogDeclaration(deployment, "paimon", declaration.properties(), Set.of("a")),
                new SourceCatalogDeclaration(deployment, "paimon", Map.of("a", "z"), declaration.allowedTenants()),
                new SourceCatalogDeclaration(new SourceCatalogDeployment("湖", "rev-B", 7), "paimon",
                        declaration.properties(), declaration.allowedTenants()))) {
            assertThat(CatalogDeploymentFingerprint.matches(digest, changed)).isFalse();
        }
    }

    @Test
    void providerViewLeavesOrdinarySettingsIntactButCannotReplaceTheWireFingerprint() {
        var deployment = new SourceCatalogDeployment("lake", "catalog-inc", 2);
        var regular = Map.of("warehouse", "s3://models/warehouse", "native.storage.s3.region", "us-east-1",
                "custom.provider.option", "keep-this-verbatim");
        var raw = new HashMap<>(regular);
        raw.put(ConnectorCatalogProperties.ARTIFACT_PROFILE_NAME, "媒体");
        raw.put(ConnectorCatalogProperties.ARTIFACT_PROFILE_INCARNATION, "88b9c9e9-2231-490a-a300-c39027a728c7");
        raw.put(ConnectorCatalogProperties.ARTIFACT_PROFILE_REVISION, "7");
        raw.put(ConnectorCatalogProperties.EXTERNAL_OSS_ACCESS_KEY, "${TEST:observer-access}");
        raw.put(ConnectorCatalogProperties.EXTERNAL_OSS_SECRET_KEY, "${TEST:observer-secret}");
        raw.put(ConnectorCatalogProperties.EXTERNAL_OSS_SECURITY_TOKEN, "${TEST:observer-session}");
        var selected = new SourceCatalogDeclaration(deployment, "iceberg", raw, Set.of("tenant"));
        var ordinary = new SourceCatalogDeclaration(deployment, "iceberg", regular, Set.of("tenant"));
        assertThat(selected.providerProperties()).isEqualTo(ordinary.properties());
        assertThat(ordinary.providerProperties()).isEqualTo(regular);
        assertThat(selected.properties()).isEqualTo(raw);
        assertThat(CatalogDeploymentFingerprint.checksum(selected))
                .isNotEqualTo(CatalogDeploymentFingerprint.checksum(ordinary));
    }

    @Test
    void externalOssUsesItsUnaffectedLiteralRouteWithOriginalManagedS3Settings() {
        String prefix = ConnectorCatalogProperties.EXTERNAL_OSS_PREFIX;
        var external = CatalogStorageRoutingContract.externalOssMetadataRoute(Map.of(
                "native.storage.s3.endpoint", "https://managed.invalid",
                prefix + "endpoint", "https://observed.invalid",
                prefix + "region", "cn-hangzhou",
                prefix + "path-style-access", "false",
                prefix + "tls-enabled", "true",
                prefix + StorageAddressingMode.OPTION, "cname",
                ConnectorCatalogProperties.EXTERNAL_OSS_SECRET_KEY, "${TEST:observer-secret}"));
        assertThat(external.endpoint()).isEqualTo("https://observed.invalid");
        assertThat(external.region()).isEqualTo("cn-hangzhou");
        assertThat(external.options()).containsOnly(
                Map.entry("path-style-access", "false"), Map.entry(StorageAddressingMode.OPTION, "cname"));
    }

    @Test
    void sealedRevisionCommitsTheTypedStorageContractAcrossTheWire() throws Exception {
        var deployment = new SourceCatalogDeployment("lake", "revision-A", 2);
        var contract = ConnectorStorageContract.unscoped("other");
        var declaration = new SourceCatalogDeclaration(deployment, "other", Map.of("warehouse", "local"),
                Set.of("tenant"), contract);
        var transport = new CatalogDeploymentResponse("lake", "other", "revision-A", 2,
                declaration.properties(), declaration.allowedTenants(), contract);
        var legacy = new CatalogDeploymentResponse("lake", "other", "revision-A", 2,
                declaration.properties(), declaration.allowedTenants());
        var mapper = JsonMapperFactory.create();
        var decoded = mapper.readValue(mapper.writeValueAsBytes(transport), CatalogDeploymentResponse.class);
        assertThat(decoded.storageContract()).isEqualTo(contract);
        var digest = CatalogDeploymentFingerprint.checksum(transport);
        assertThat(CatalogDeploymentFingerprint.checksum(decoded)).isEqualTo(digest);
        assertThat(CatalogDeploymentFingerprint.checksum(declaration)).isEqualTo(digest);
        assertThat(CatalogDeploymentFingerprint.checksum(legacy)).isNotEqualTo(digest);
        assertThat(mapper.writeValueAsString(legacy)).doesNotContain("storage_contract");
        assertThat(mapper.readValue(mapper.writeValueAsBytes(legacy), CatalogDeploymentResponse.class)
                .storageContract()).isNull();
    }
}
