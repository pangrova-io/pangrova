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
    void externalIcebergReadClosureRefusesForeignOwnerBadDigestAndNonCanonicalInventory() throws Exception {
        var descriptor = catalog("iceberg", "original");
        var metadata = receipt("metadata/v7.metadata.json");
        var data = receipt("data/original.parquet");
        var id = new ExternalIcebergReadClosure.Identity(MetaExternalMetadata.deployment(descriptor),
                KEY.tenant(), KEY.table().schema(), KEY.table().table(), ID, ROOT, UUID.randomUUID(), 7, 3,
                metadata.uri(), SHA, SHA);
        var encoded = ExternalIcebergReadClosure.encode(id, List.of(data, metadata));
        assertThat(encoded).isEqualTo(ExternalIcebergReadClosure.encode(id, List.of(metadata, data)));
        var body = ExternalIcebergReadClosure.decode(row(encoded), MetaExternalMetadata.deployment(descriptor));
        assertThat(body.identity()).isEqualTo(id);
        assertThat(body.members()).containsExactly(data, metadata);
        assertThatThrownBy(() -> ExternalIcebergReadClosure.decode(row("different", encoded),
                MetaExternalMetadata.deployment(descriptor)))
                .hasMessage("External Iceberg read closure differs from its durable owner");
        assertThatThrownBy(() -> MetaExternalMetadata.encode(descriptor, row("different", encoded)))
                .hasMessage("External Iceberg read closure differs from its durable owner");

        var mapper = JsonMapperFactory.shared();
        var tree = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(encoded);
        tree.put("digest", SHA);
        var corrupt = mapper.writeValueAsBytes(tree);
        assertThatThrownBy(() -> ExternalIcebergReadClosure.decode(row(corrupt),
                MetaExternalMetadata.deployment(descriptor)))
                .hasMessage("External Iceberg read closure digest differs");
        assertThatThrownBy(() -> MetaExternalMetadata.encode(descriptor, row(corrupt)))
                .hasMessage("External Iceberg read closure digest differs");

        var canonical = new String(encoded, java.nio.charset.StandardCharsets.UTF_8);
        var digest = mapper.readTree(encoded).get("digest").asText();
        var duplicate = "{\"digest\":\"" + digest + "\"," + canonical.substring(1);
        for (var ambiguous : List.of(duplicate, canonical + canonical)) {
            assertThatThrownBy(() -> ExternalIcebergReadClosure.decode(
                    row(ambiguous.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                    MetaExternalMetadata.deployment(descriptor)))
                    .isInstanceOfAny(IllegalArgumentException.class, java.io.IOException.class);
        }
        var legacy = "{\"profile\":\"external-iceberg-read-closure-v0\"}".getBytes(
                java.nio.charset.StandardCharsets.UTF_8);
        assertThatThrownBy(() -> ExternalIcebergReadClosure.decode(row(legacy),
                MetaExternalMetadata.deployment(descriptor)))
                .isInstanceOfAny(IllegalArgumentException.class, java.io.IOException.class);
        var excessive = java.util.Collections.nCopies(1025, metadata);
        assertThatThrownBy(() -> ExternalIcebergReadClosure.encode(id, excessive))
                .hasMessage("Invalid bounded external Iceberg read closure");

        var digestHex = Sha256Digests.sha256Hex(encoded);
        var verified = ExternalIcebergReadClosure.authenticate(encoded, digestHex);
        assertThat(verified.body().identity()).isEqualTo(id);
        encoded[0] = 0;
        assertThat(verified.encoded()[0]).isEqualTo((byte) '{');
        assertThatThrownBy(() -> ExternalIcebergReadClosure.authenticate(encoded, digestHex))
                .hasMessage("External Iceberg inventory differs from its signed document");
        assertThatThrownBy(() -> ExternalIcebergReadClosure.authenticate(verified.encoded(), null))
                .hasMessage("External Iceberg inventory differs from its signed document");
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
        return row(ID, payload);
    }

    private static ExternalSourceRegistration row(String registrationId, byte[] payload) {
        var sha = HexFormat.of().parseHex(SHA);
        return new ExternalSourceRegistration(KEY, registrationId, ROOT, 7, sha, sha, payload, 1L);
    }
}
