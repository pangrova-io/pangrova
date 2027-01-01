package org.pangrova.connector.iceberg;

import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.IcebergInitialSeed;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK metadata planning at an exact selected root. No physical authority is synthesized. */
final class IcebergSelectedInitialSeedTest {
    @Test
    void originalSdkKeepsTableUuidDistinctFromSourceAllocatedRoot() {
        var sdk = new IcebergSdkOriginalWriteFormat();
        var rootId = UUID.fromString("50414e47-5452-8000-8000-000000000001");
        var definition = new ConnectorTableMetadata(new SchemaTableName("db", "events"), List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), Map.of("format-version", "2"));
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            String scheme = provider.name().toLowerCase(Locale.ROOT);
            String warehouse = scheme + "://fixture-bucket/warehouse";
            var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", "original", 1),
                    "iceberg", Map.of("type", "jdbc", "warehouse", warehouse,
                            "native.storage." + scheme + ".endpoint", "https://storage.example.com",
                            "native.storage." + scheme + ".region", provider == StorageType.S3 ? "us-east-1" : "cn-hangzhou",
                            "native.storage." + scheme + ".path-style-access", "true"), Set.of("tenant"));
            var selected = new IcebergInitialSeed.RootAllocation(rootId, warehouse);
            assertThat(sdk.supportsInitialSeed(definition)).isTrue();
            var seed = sdk.initialSeed(declaration, definition, selected);
            var metadata = TableMetadataParser.read(new InMemoryInputFile(seed.metadataUri(), seed.wire()));
            assertThat(seed.provider()).isEqualTo(provider);
            assertThat(seed.scope().tableRoot()).isEqualTo(selected.tableRoot());
            assertThat(seed.tableUuid().version()).isEqualTo(4);
            assertThat(seed.tableUuid()).isNotEqualTo(rootId);
            assertThat(metadata.uuid()).isEqualTo(seed.tableUuid().toString());
            assertThat(metadata.location()).isEqualTo(selected.tableRoot());
            assertThat(metadata.currentSnapshot()).isNull();
            var recovered = sdk.reopenInitialSeed(declaration, selected, definition, seed.identity(), seed.metadataUri(),
                    seed.sha256(), seed.wire());
            assertThat(recovered).isEqualTo(seed);
            byte[] changed = seed.wire();
            changed[changed.length - 1] ^= 1;
            assertThatThrownBy(() -> sdk.reopenInitialSeed(declaration, selected, definition, seed.identity(), seed.metadataUri(),
                    seed.sha256(), changed)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> sdk.reopenInitialSeed(declaration, selected, definition, seed.identity(),
                    selected.tableRoot() + "/metadata/foreign.metadata.json", seed.sha256(), seed.wire()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> sdk.reopenInitialSeed(declaration,
                    new IcebergInitialSeed.RootAllocation(UUID.fromString("50414e47-5452-8000-8000-000000000003"),
                            warehouse), definition, seed.identity(), seed.metadataUri(), seed.sha256(), seed.wire()))
                    .isInstanceOf(IllegalArgumentException.class);
            // Generate a valid alternate official metadata object and rebind its UUID
            // to the exact original one. Even a recomputed matching SHA/identity cannot
            // replace the independently authorized original schema or properties.
            for (var alternate : List.of(
                    new ConnectorTableMetadata(new SchemaTableName("db", "events"), List.of("id"),
                            List.of(new ConnectorTableMetadata.Column("id", PangrovaType.VARCHAR)),
                            Map.of("format-version", "2")),
                    new ConnectorTableMetadata(new SchemaTableName("db", "events"), List.of("id"),
                            List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                            Map.of("format-version", "2", "write.parquet.compression-codec", "gzip")))) {
                var other = sdk.initialSeed(declaration, alternate, selected);
                var changedMetadata = TableMetadataParser.read(new InMemoryInputFile(other.metadataUri(), other.wire()));
                String substituted = TableMetadataParser.toJson(changedMetadata)
                        .replace(other.tableUuid().toString(), seed.tableUuid().toString());
                byte[] alternateBytes = substituted.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                var parsed = TableMetadataParser.read(new InMemoryInputFile(seed.metadataUri(), alternateBytes));
                var alternateIdentity = org.pangrova.connector.iceberg.handle.IcebergTableIdentity.of(parsed);
                String alternateSha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(alternateBytes);
                assertThat(parsed.uuid()).isEqualTo(seed.tableUuid().toString());
                assertThat(parsed.location()).isEqualTo(seed.scope().tableRoot());
                assertThat(parsed.schema().sameSchema(metadata.schema())
                        && parsed.properties().equals(metadata.properties())).isFalse();
                assertThatThrownBy(() -> sdk.reopenInitialSeed(declaration, selected, definition, alternateIdentity,
                        seed.metadataUri(), alternateSha, alternateBytes)).isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("Original Iceberg seed differs from authorized schema/properties");
            }
            sdk.requireInitialSeed(declaration, seed);
            assertThatThrownBy(() -> sdk.initialSeed(declaration, definition,
                    new IcebergInitialSeed.RootAllocation(rootId, scheme + "://fixture-bucket/foreign")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new IcebergInitialSeed.RootAllocation(UUID.randomUUID(), "s3://fixture-bucket/warehouse"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
