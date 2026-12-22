package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.types.enums.VectorElementType;

import org.junit.jupiter.api.Test;
import org.pangrova.types.ArrayType;
import org.pangrova.types.MapType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.types.RowField;
import org.pangrova.types.RowType;
import org.pangrova.types.Type;
import org.pangrova.types.VectorType;
import org.pangrova.types.primitive.CharType;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.primitive.IntegerType;
import org.pangrova.types.primitive.VarcharType;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceOutputHandleCodecTest {
    @Test
    void preservesExactStructuralTypesAndCanonicalAllocation() {
        List<Type> types = List.of(new VarcharType(30), new CharType(20), new DecimalType(19, 3),
                new VectorType(3, VectorElementType.DOUBLE), new ArrayType(new VarcharType(40)),
                new MapType(IntegerType.INSTANCE, new ArrayType(new DecimalType(20, 4))),
                new RowType(List.of(new RowField("text", new CharType(17)), new RowField("id", IntegerType.INSTANCE))));
        List<LanceColumn> columns = java.util.stream.IntStream.range(0, types.size()).mapToObj(index ->
                LanceColumn.from(new ConnectorTableMetadata.Column("col" + index,
                        PangrovaTypeConverter.toPangrovaType(types.get(index)), OptionalInt.empty(), types.get(index)))).toList();
        LanceTableHandle table = new LanceTableHandle("lance_catalog", "tenant-1", new SchemaTableName("db", "vectors"),
                "table-1", "s3://warehouse/table-1.lance", columns, Map.of("b", "2", "a", "1"), new byte[32], 0, 1, 0);
        var allocation = new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.CREATE,
                0, table.schemaFence(), "write-1", "staging/write-1", "generation-1", columns.stream().map(LanceColumn::name).toList());
        var handle = new LanceOutputHandle(table, allocation, "INSERT", null);
        // The old positive-version input without membership is now an explicit invalid allocation.
        var unproven = new LanceTableHandle(table.catalog(), table.tenantId(), table.table(), table.tableId(),
                table.datasetUri(), table.columns(), table.properties(), table.schemaFence(), 7, 2, 20);
        var unprovenAllocation = new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.APPEND,
                7, table.schemaFence(), "write-1", "staging/write-1", "generation-1", columns.stream().map(LanceColumn::name).toList());
        assertThatThrownBy(() -> new LanceOutputHandle(unproven, unprovenAllocation, "INSERT", null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("exact accepted base membership");
        var codec = new LanceOutputHandleCodec();
        byte[] bytes = codec.serialize(handle);
        var decoded = (LanceOutputHandle) codec.deserialize(1, bytes);
        assertThat(handle.tableIdentity()).contains(handle.table().tableIdentity().orElseThrow());
        assertThat(decoded.tableIdentity()).isEqualTo(handle.tableIdentity());
        assertThat(decoded.writeBaseSnapshotId()).hasValue(handle.table().version());
        assertThat(codec.serialize(decoded)).containsExactly(bytes);
        assertThat(decoded.table().columns().stream().map(column -> column.metadata().parameterizedType()).toList())
                .containsExactlyElementsOf(types);
        assertThat(decoded.nativeWriteAllocation().orElseThrow().writeId()).isEqualTo("write-1");
        assertThat(decoded.nativeWriteFileFormat()).isEqualTo("lance");
        assertThatThrownBy(() -> codec.deserialize(2, bytes)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.deserialize(1, java.util.Arrays.copyOf(bytes, bytes.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.deserialize(1, (new String(bytes, java.nio.charset.StandardCharsets.UTF_8) + " {}").getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void historicalPositiveHandleBytesRemainCanonicalAndScopedHandlesCarryTheirRoute() throws Exception {
        var table = new LanceTableHandle("lance_catalog", "tenant-1", new SchemaTableName("db", "records"),
                "table-1", "s3://warehouse/table-1.lance",
                List.of(LanceColumn.from(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER))),
                Map.of(), new byte[32], 1, 2, 1);
        var allocation = new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.APPEND,
                table.version(), table.schemaFence(), "write-1", "staging/write-1", "generation-1", List.of("id"));
        String membership = "a".repeat(64);
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lance_catalog", "instance", 1);
        var legacy = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(deployment,
                table.tenantId(), table.tableId(), 1, table.datasetUri(), 1, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], new byte[32], 7, "V2", membership, 1);
        var codec = new LanceOutputHandleCodec();
        byte[] bytes = codec.serialize(new LanceOutputHandle(table, allocation, "INSERT", legacy));
        assertThat(new String(bytes, java.nio.charset.StandardCharsets.UTF_8))
                .doesNotContain("exactRevisionScopeSha256");
        // Actual pre-V181 codec fixture (not a digest recomputed from the changed implementation).
        var digest = java.security.MessageDigest.getInstance("SHA-256").digest(bytes);
        assertThat(java.util.HexFormat.of().formatHex(digest))
                .isEqualTo("e2f660d9690aff976aba48990048fc6d5d7ce50ccab3c227ba9bc5c037c7eff9");
        assertThat(codec.serialize(codec.deserialize(1, bytes))).containsExactly(bytes);
        var scoped = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(deployment,
                table.tenantId(), table.tableId(), 1, table.datasetUri(), 1, legacy.manifestRelativePath(),
                new byte[32], new byte[32], 7, "V2", membership, 1, "b".repeat(64));
        byte[] current = codec.serialize(new LanceOutputHandle(table, allocation, "INSERT", scoped));
        assertThat(new String(current, java.nio.charset.StandardCharsets.UTF_8))
                .contains("exactRevisionScopeSha256");
        var parsed = (LanceOutputHandle) codec.deserialize(1, current);
        assertThat(parsed.acceptedBase().exactRevisionScopeSha256()).isEqualTo("b".repeat(64));
        assertThat(codec.serialize(parsed)).containsExactly(current);
    }

    @Test
    void ordinaryOssFileLimitsReopenFromTheExistingDurableConnectorHandle() {
        var oss = new LanceTableHandle("lance_catalog", "tenant-1", new SchemaTableName("db", "records"),
                "table-1", "oss://warehouse/table-1.lance",
                List.of(LanceColumn.from(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER))),
                Map.of(), new byte[32], 0, 1, 0);
        var codec = new LanceOutputHandleCodec();
        var original = output(oss);
        byte[] bytes = codec.serialize(original);
        var reopened = (LanceOutputHandle) codec.deserialize(1, bytes);
        assertThat(reopened.nativeDatasetFileLimits()).contains(original.nativeDatasetFileLimits().orElseThrow());
        assertThat(reopened.nativeDatasetFileLimits().orElseThrow().maximumFileBytes())
                .isEqualTo(64L * 1024 * 1024);
        assertThat(codec.serialize(reopened)).containsExactly(bytes);
        assertThat(output(table("tenant-1", "ordinary")).nativeDatasetFileLimits()).isEmpty();
    }

    @Test
    void stableMutationReopensOnlyWithItsExactVersionAndOrdinaryS3Revision() {
        var definition = table("tenant-1", "replacements");
        assertThat(definition.supportsStableRowUpdate()).isFalse();
        assertThat(definition.supportsStableRowTake()).isFalse();
        var table = new LanceTableHandle(definition.catalog(), definition.tenantId(), definition.table(),
                definition.tableId(), definition.datasetUri(), definition.columns(), definition.properties(),
                definition.schemaFence(), 1, 2, 3);
        assertThat(table.supportsStableRowUpdate()).isTrue();
        assertThat(table.supportsStableRowTake()).isTrue();
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(table.catalog(), "instance", 1);
        String membership = "a".repeat(64);
        String scope = "b".repeat(64);
        String manifest = "_pangrova/prepared/" + membership + ".manifest";
        var base = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(deployment, table.tenantId(),
                table.tableId(), 1, table.datasetUri(), 1, manifest, new byte[32], new byte[32], 7,
                "V2", membership, 1, scope);
        var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                scope, "replacements.lance/" + manifest, "exact-parent-version", 7);
        var limits = LanceOutputHandle.newOrdinaryLimits();
        var codec = new LanceOutputHandleCodec();
        for (var operation : List.of(NativeWriteOperation.UPDATE, NativeWriteOperation.MERGE)) {
            var allocation = new NativeWriteAllocation(table.datasetUri(), operation, 1, table.schemaFence(),
                    "write-1", "staging/write-1", "generation-1", List.of("id"));
            var output = new LanceOutputHandle(table, allocation, operation.name(), base, null, revision, limits);
            var decoded = (LanceOutputHandle) codec.deserialize(1, codec.serialize(output));
            assertThat(decoded.writeMode()).isEqualTo(operation.name());
            assertThat(decoded.nativeDatasetFileBaseRevision()).contains(revision);
            assertThat(decoded.nativeDatasetFileLimits()).contains(limits);
            assertThatThrownBy(() -> new LanceOutputHandle(table, allocation, "OVERWRITE", base, null,
                    revision, limits)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new LanceOutputHandle(table, allocation, operation.name(), base, null,
                    null, limits)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new LanceOutputHandle(table, allocation, operation.name(), base, null,
                    revision, null)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void ordinaryExistingOssReplacementPreservesItsExactParentThroughSerialization() {
        var table = new LanceTableHandle("lance_catalog", "tenant-1", new SchemaTableName("db", "records"),
                "table-1", "oss://warehouse/table-1.lance",
                List.of(LanceColumn.from(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER))),
                Map.of(), new byte[32], 1, 2, 3);
        assertThat(table.supportsStableRowUpdate()).isTrue();
        assertThat(table.supportsStableRowTake()).isFalse();
        var allocation = new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.OVERWRITE, 1,
                table.schemaFence(), "write-1", "staging/write-1", "generation-1", List.of("id"));
        String membership = "a".repeat(64);
        String scope = "b".repeat(64);
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lance_catalog", "instance", 1);
        String manifest = "_pangrova/prepared/" + membership + ".manifest";
        var base = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(deployment, table.tenantId(),
                table.tableId(), 1, table.datasetUri(), 1, manifest, new byte[32], new byte[32], 7,
                "V2", membership, 1, scope);
        var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.OSS,
                scope, "table-1.lance/" + manifest, "exact-parent-version", 7);
        var handle = new LanceOutputHandle(table, allocation, "OVERWRITE", base, null,
                revision, LanceOutputHandle.newOrdinaryLimits());
        var codec = new LanceOutputHandleCodec();
        byte[] bytes = codec.serialize(handle);
        var read = (LanceOutputHandle) codec.deserialize(1, bytes);
        assertThat(read.allocation().operation()).isEqualTo(NativeWriteOperation.OVERWRITE);
        assertThat(read.writeBaseSnapshotId()).hasValue(1);
        assertThat(read.ordinaryBaseManifestRevision()).isEqualTo(revision);
        assertThat(codec.serialize(read)).containsExactly(bytes);
        for (var operation : List.of(NativeWriteOperation.UPDATE, NativeWriteOperation.MERGE)) {
            var stable = new NativeWriteAllocation(table.datasetUri(), operation, 1, table.schemaFence(),
                    "write-2", "staging/write-2", "generation-2", List.of("id"));
            var output = new LanceOutputHandle(table, stable, operation.name(), base, null,
                    revision, LanceOutputHandle.newOrdinaryLimits());
            var reopened = (LanceOutputHandle) codec.deserialize(1, codec.serialize(output));
            assertThat(reopened.writeMode()).isEqualTo(operation.name());
            assertThat(reopened.nativeDatasetFileBaseRevision()).contains(revision);
            assertThatThrownBy(() -> new LanceOutputHandle(table, stable, operation.name(), base, null,
                    null, LanceOutputHandle.newOrdinaryLimits())).isInstanceOf(IllegalArgumentException.class);
        }
        var wrongProvider = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                scope, revision.objectKey(), revision.versionId(), revision.sizeBytes());
        assertThatThrownBy(() -> new LanceOutputHandle(table, allocation, "OVERWRITE", base, null,
                wrongProvider, LanceOutputHandle.newOrdinaryLimits()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("accepted manifest");
        var wire = org.pangrova.protocol.v2.LanceWriteBinding.newBuilder().setDatasetUri(table.datasetUri())
                .setExpectedReadVersion(1).setOperation(org.pangrova.protocol.v2.LanceWriteOperation
                        .LANCE_WRITE_OPERATION_OVERWRITE).build();
        assertThat(org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.matchesMode(wire, "OVERWRITE")).isTrue();
        assertThat(org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.matchesMode(wire, "INSERT")).isFalse();
        var vector = wire.toBuilder().setSchemaProfile(org.pangrova.protocol.v2.LanceDatasetSchemaProfile
                .LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR).build();
        assertThat(org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.matchesMode(vector, "OVERWRITE")).isFalse();
    }

    @Test
    void vectorDefinitionAndReopenedOrdinaryAllocationAgreeOnTheStorageProfile() {
        var vector = new VectorType(4, VectorElementType.FLOAT);
        var column = LanceColumn.from(new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR,
                OptionalInt.empty(), vector));
        var expected = org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.ORDINARY_VECTOR;
        var codec = new LanceOutputHandleCodec();
        for (String warehouse : List.of("s3://warehouse", "oss://warehouse")) {
            var table = new LanceTableHandle("lake", "tenant-1", new SchemaTableName("db", "vectors"),
                    "table-1", warehouse + "/table-1.lance", List.of(column), Map.of(), new byte[32], 0, 1, 0);
            var admitted = new LanceOutputHandle(table, output(table).allocation(), "INSERT",
                    null, null, null, LanceOutputHandle.newOrdinaryLimits());
            assertThat(LanceOutputHandle.schemaProfile(warehouse, table.properties(), table.columns()))
                    .isEqualTo(expected);
            var reopened = (LanceOutputHandle) codec.deserialize(1, codec.serialize(admitted));
            assertThat(reopened.nativeDatasetSchemaProfile()).isEqualTo(expected);
        }
    }

    static LanceTableHandle table(String tenant, String name) {
        return new LanceTableHandle("lance_catalog", tenant, new SchemaTableName("db", name),
                java.util.UUID.randomUUID().toString(), "s3://warehouse/" + name + ".lance",
                List.of(LanceColumn.from(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER))),
                Map.of(), new byte[32], 0, 1, 0);
    }

    static LanceOutputHandle output(LanceTableHandle table) {
        return new LanceOutputHandle(table, new NativeWriteAllocation(table.datasetUri(),
                table.version() == 0 ? NativeWriteOperation.CREATE : NativeWriteOperation.APPEND,
                table.version(), table.schemaFence(), java.util.UUID.randomUUID().toString(),
                "staging/write-1", "generation-1", table.columns().stream().map(LanceColumn::name).toList()), "INSERT", null);
    }
}
