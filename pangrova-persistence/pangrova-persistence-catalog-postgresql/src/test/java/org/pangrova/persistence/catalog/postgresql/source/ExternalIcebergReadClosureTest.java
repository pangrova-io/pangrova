package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalIcebergReadClosureTest {
    private static final String ROOT = "s3://fixture/tables/original";
    private static final String SHA = Sha256Digests.sha256Hex("original");
    private static final String METADATA_PATH = "metadata/v7.json";
    private static final String DATA_PATH = "data/original.parquet";
    private static final long SNAPSHOT = 7L;
    private static final long SEQUENCE = 3L;
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("ice", "original", 1L);
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("s", "t"));

    @Test
    void canonicalRoundTripRejectsDifferentOwnerAndBadDigest() throws Exception {
        var identity = identity();
        var metadata = receipt(METADATA_PATH, 1L);
        var data = receipt(DATA_PATH, 2L);
        var encoded = ExternalIcebergReadClosure.encode(identity, List.of(metadata, data));
        assertThat(encoded).isEqualTo(ExternalIcebergReadClosure.encode(identity, List.of(data, metadata)));
        var restored = ExternalIcebergReadClosure.decode(row("original", encoded), DEPLOYMENT);
        assertThat(restored.identity()).isEqualTo(identity);
        assertThat(restored.members()).containsExactly(data, metadata);
        assertThatThrownBy(() -> ExternalIcebergReadClosure.decode(row("different", encoded), DEPLOYMENT))
                .hasMessage("External Iceberg read closure differs from its durable owner");

        var mapper = JsonMapperFactory.shared();
        var tree = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(encoded);
        tree.put("digest", SHA);
        var corrupt = mapper.writeValueAsBytes(tree);
        assertThatThrownBy(() -> ExternalIcebergReadClosure.decode(row("original", corrupt), DEPLOYMENT))
                .hasMessage("External Iceberg read closure digest differs");
    }

    @Test
    void rejectsRepeatedKeysAndConcatenatedDocuments() throws Exception {
        var encoded = ExternalIcebergReadClosure.encode(identity(), List.of(receipt(METADATA_PATH, 1L)));
        String canonical = new String(encoded, StandardCharsets.UTF_8);
        // A byte-identical duplicate may collapse on parsing and retain the correct Body checksum.
        String digest = JsonMapperFactory.shared().readTree(encoded).get("digest").asText();
        String duplicate = "{\"digest\":\"" + digest + "\"," + canonical.substring(1);
        for (String ambiguous : List.of(duplicate, canonical + canonical)) {
            byte[] bytes = ambiguous.getBytes(StandardCharsets.UTF_8);
            assertThatThrownBy(() -> ExternalIcebergReadClosure.decode(row("original", bytes), DEPLOYMENT))
                    .isInstanceOfAny(IllegalArgumentException.class, java.io.IOException.class);
        }
    }

    @Test
    void rejectsLegacyMetadataAndOversizedInventory() throws Exception {
        var old = ("{\"profile\":\"" + JdbcExternalTableMetadata.PROFILE + "\"}")
                .getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> ExternalIcebergReadClosure.decode(row("original", old), DEPLOYMENT))
                .isInstanceOfAny(IllegalArgumentException.class, java.io.IOException.class);
        var metadata = receipt(METADATA_PATH, 1L);
        var large = receipt(DATA_PATH, Long.MAX_VALUE);
        var encoded = ExternalIcebergReadClosure.encode(identity(), List.of(metadata, large));
        assertThat(ExternalIcebergReadClosure.decode(row("original", encoded), DEPLOYMENT).members())
                .contains(large);
        var excessive = java.util.Collections.nCopies(ExternalIcebergReadClosure.MAX_OBJECTS + 1, metadata);
        assertThatThrownBy(() -> ExternalIcebergReadClosure.encode(identity(), excessive))
                .hasMessage("Invalid bounded external Iceberg read closure");
    }

    @Test
    void bindsTheExactInventoryDocumentToTheExpectedSignedDigest() throws Exception {
        var encoded = ExternalIcebergReadClosure.encode(identity(), List.of(receipt(METADATA_PATH, 1L)));
        String digest = Sha256Digests.sha256Hex(encoded);
        var verified = ExternalIcebergReadClosure.authenticate(encoded, digest);
        assertThat(verified.body().identity()).isEqualTo(identity());
        encoded[0] = 0;
        assertThat(verified.encoded()[0]).isEqualTo((byte) '{');
        assertThatThrownBy(() -> ExternalIcebergReadClosure.authenticate(encoded, digest))
                .hasMessage("External Iceberg inventory differs from its signed document");
        assertThatThrownBy(() -> ExternalIcebergReadClosure.authenticate(verified.encoded(), null))
                .hasMessage("External Iceberg inventory differs from its signed document");
    }

    @Test
    void selectsOnlyOriginalTableAndUnregistersOnlyTheIntactReadOnlyRecord() throws Exception {
        var identity = identity();
        var encoded = ExternalIcebergReadClosure.encode(identity, List.of(receipt(METADATA_PATH, 1L)));
        var digest = Sha256Digests.sha256Hex(encoded);
        assertThat(JdbcExternalTableMetadata.readClosureRegistrationId(DEPLOYMENT, KEY, identity.metadataUri(),
                SNAPSHOT, encoded, digest)).contains("original");
        var foreign = new SourceTableKey("tenant", new SchemaTableName("s", "other"));
        assertThat(JdbcExternalTableMetadata.readClosureRegistrationId(DEPLOYMENT, foreign, identity.metadataUri(),
                SNAPSHOT, encoded, digest)).isEmpty();
        assertThatThrownBy(() -> JdbcExternalTableMetadata.readClosureRegistrationId(
                DEPLOYMENT, KEY, identity.metadataUri(), SNAPSHOT + 1, encoded, digest))
                .hasMessage("External Iceberg closure must preserve its original snapshot");
        assertThat(JdbcExternalTableMetadata.isReadClosureRetirement(row("original", encoded), "iceberg",
                DEPLOYMENT)).isTrue();
        assertThat(JdbcExternalTableMetadata.isReadClosureRetirement(row("original", encoded), "paimon",
                DEPLOYMENT)).isFalse();
        assertThatThrownBy(() -> JdbcExternalTableMetadata.isReadClosureRetirement(
                row("different", encoded), "iceberg", DEPLOYMENT))
                .hasMessage("External Iceberg read closure differs from its durable owner");
    }

    @Test
    void projectsExternalReadsWithoutAcceptingLegacyRecordsOrAnotherSnapshot() throws Exception {
        var encoded = ExternalIcebergReadClosure.encode(identity(), List.of(receipt(METADATA_PATH, 1L)));
        var stored = row("original", encoded);
        var selected = JdbcExternalTableMetadata.projectReadClosure(stored, DEPLOYMENT,
                java.util.Optional.of(SNAPSHOT)).orElseThrow();
        assertThat(selected.registrationId()).isEqualTo("original");
        assertThat(selected.registrationSha256()).isEqualTo(Sha256Digests.sha256Hex(encoded));
        assertThat(selected.storageScopeSha256()).isEqualTo(SHA);
        assertThatThrownBy(() -> JdbcExternalTableMetadata.projectReadClosure(stored, DEPLOYMENT,
                java.util.Optional.of(SNAPSHOT + 1))).hasMessage("External Iceberg read requires its registered snapshot");
        var old = "{}".getBytes(StandardCharsets.UTF_8);
        assertThat(JdbcExternalTableMetadata.projectReadClosure(row("original", old), DEPLOYMENT,
                java.util.Optional.of(SNAPSHOT))).isEmpty();
    }

    private static ExternalIcebergReadClosure.Identity identity() {
        return new ExternalIcebergReadClosure.Identity(DEPLOYMENT, KEY.tenant(), KEY.table().schema(),
                KEY.table().table(), "original", ROOT, UUID.fromString("fce806b8-14bf-446a-a353-2442abfc6ba0"),
                SNAPSHOT, SEQUENCE, ROOT + "/" + METADATA_PATH, SHA, SHA);
    }

    private static MetadataReceipt receipt(String path, long bytes) {
        return new MetadataReceipt(ROOT + "/" + path, new ExactObjectRevision(StorageType.S3, SHA,
                "tables/original/" + path, "version-original", bytes), SHA);
    }

    private static ExternalSourceRegistration row(String registrationId, byte[] payload) {
        var sha = HexFormat.of().parseHex(SHA);
        return new ExternalSourceRegistration(KEY, registrationId, ROOT, SNAPSHOT, sha, sha, payload,
                DEPLOYMENT.revision());
    }
}
