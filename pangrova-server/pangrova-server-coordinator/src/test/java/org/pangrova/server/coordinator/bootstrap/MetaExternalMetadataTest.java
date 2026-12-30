package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalIcebergReadClosure;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.ExternalRegistrationClient.Registration;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaExternalMetadataTest {
    private static final String ROOT = "s3://fixture/tables/original";
    private static final String SHA = Sha256Digests.sha256Hex("original");
    private static final String ID = "fce806b8-14bf-446a-a353-2442abfc6ba0";
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("s", "t"));

    @Test
    void icebergInventoryCannotMoveToARecreatedCatalogOrAnotherTable() throws Exception {
        var descriptor = catalog("iceberg", "original");
        var metadata = receipt("metadata/v7.metadata.json");
        var id = new ExternalIcebergReadClosure.Identity(MetaExternalMetadata.deployment(descriptor),
                KEY.tenant(), KEY.table().schema(), KEY.table().table(), ID, ROOT, UUID.randomUUID(), 7, 3,
                metadata.uri(), SHA, SHA);
        var row = row(ExternalIcebergReadClosure.encode(id, List.of(metadata)));
        var original = MetaExternalMetadata.encode(descriptor, row);
        assertThat(original.snapshot().registrationProvider()).isEqualTo("iceberg");
        assertThat(MetaExternalMetadata.decode(descriptor, KEY, original).sameRegistration(row)).isTrue();
        assertThatThrownBy(() -> MetaExternalMetadata.decode(catalog("iceberg", "other"), KEY, original))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaExternalMetadata.decode(descriptor,
                new SourceTableKey("tenant", new SchemaTableName("s", "renamed")), original))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void paimonBindsActorScopeAndOriginalIdAndRejectsProviderSubstitution() throws Exception {
        var descriptor = catalog("paimon", "original");
        var payload = new ExternalMetadataObservation.MetadataPayload(ExternalTableMetadataFormat.OBSERVATION_PROFILE,
                "paimon", ROOT, 7, SHA, null, "snapshot-7", List.of(receipt("snapshot/snapshot-7")));
        var row = row(JsonMapperFactory.shared().writeValueAsBytes(payload));
        var original = MetaExternalMetadata.encode(descriptor, row);
        assertThat(original.snapshot().registrationProvider()).isEqualTo("paimon");
        assertThat(MetaExternalMetadata.decode(descriptor, KEY, original).sameRegistration(row)).isTrue();
        assertThatThrownBy(() -> MetaExternalMetadata.decode(descriptor,
                new SourceTableKey("other", KEY.table()), original)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaExternalMetadata.decode(catalog("iceberg", "original"), KEY, original))
                .isInstanceOf(SecurityException.class);
        var different = new Registration(UUID.randomUUID(), original.snapshot(), original.evidence());
        assertThatThrownBy(() -> MetaExternalMetadata.decode(descriptor, KEY, different))
                .isInstanceOf(SecurityException.class);
    }

    private static CatalogDescriptor catalog(String provider, String incarnation) {
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, provider, CatalogState.ACTIVE,
                Map.of("warehouse", "s3://fixture/managed", "external_read_root", "s3://fixture/tables"),
                "", Set.of("tenant"), incarnation, 1L);
    }

    private static MetadataReceipt receipt(String path) {
        return new MetadataReceipt(ROOT + "/" + path, new ExactObjectRevision(StorageType.S3, SHA,
                "tables/original/" + path, "version-original", 1L), SHA);
    }

    private static ExternalSourceRegistration row(byte[] payload) {
        var sha = HexFormat.of().parseHex(SHA);
        return new ExternalSourceRegistration(KEY, ID, ROOT, 7, sha, sha, payload, 1L);
    }
}
