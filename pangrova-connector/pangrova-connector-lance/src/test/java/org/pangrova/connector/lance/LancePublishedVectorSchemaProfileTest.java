package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.schema.ColumnAlteration;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.metadata.NativeWritePreparation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Official local SDK schema oracle for the connector profile-selection boundary, not a Native publication. */
class LancePublishedVectorSchemaProfileTest {
    private static final int DIMENSION = 4;
    private static final List<String> BASE_NAMES = List.of("id", "embedding", "value");
    @TempDir Path warehouse;

    @Test
    void scalarRenameKeepsOriginalFixedVectorPhysicalSchema() {
        verify(true, false);
    }

    @Test
    void scalarDropKeepsOriginalLegacyListPhysicalSchema() {
        verify(false, false);
    }

    @Test
    void scalarAdditionKeepsOriginalFixedVectorProfileAndOldFieldIds() {
        verify(true, true);
    }

    @Test
    void scalarAdditionUsesTheOriginalStandardProfileWhenItsFenceMatches() {
        verify(false, true);
    }

    private void verify(boolean fixed, boolean adding) {
        var columns = List.of(LanceColumn.from(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                LanceColumn.from(new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR,
                        OptionalInt.empty(), new VectorType(DIMENSION, VectorElementType.FLOAT))),
                LanceColumn.from(new ConnectorTableMetadata.Column("value", PangrovaType.BIGINT)));
        var stPath = warehouse.resolve("standard.lance").toString();
        var vecPath = warehouse.resolve("fixed-vector.lance").toString();
        var params = new WriteParams.Builder().withDataStorageVersion(WriteParams.LanceFileVersion.V2_0)
                .withEnableStableRowIds(true).build();
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
                var standard = Dataset.create(allocator, stPath, schema(false), params);
                var vector = Dataset.create(allocator, vecPath, schema(true), params)) {
            byte[] standardFence = fence(standard);
            byte[] vectorFence = fence(vector);
            assertThat(standardFence).isNotEqualTo(vectorFence);
            var selected = fixed ? vector : standard;
            var accepted = new LanceTableHandle("lance", "tenant", new SchemaTableName("db", "records"),
                    UUID.randomUUID().toString(), fixed ? vecPath : stPath, columns, Map.of(),
                    fixed ? vectorFence : standardFence, selected.version(), selected.version(), 0);
            var profile = fixed ? NativeDatasetSchemaProfile.ORDINARY_VECTOR : NativeDatasetSchemaProfile.STANDARD;
            var standardSchema = standard.getSchema();
            var vectorSchema = vector.getSchema();
            var oldIds = selected.getLanceSchema().fields().stream().map(field -> field.getId()).toList();
            var newColumn = new ConnectorTableMetadata.Column("quality", PangrovaType.BIGINT);
            LanceSchemaEvolutionPlan.Declaration target;
            if (adding) {
                target = LanceSchemaEvolutionPlan.add(accepted, newColumn, Map.of());
                selected.addColumns(List.of(Field.nullable("quality", new ArrowType.Int(64, true))));
            } else if (fixed) {
                target = LanceSchemaEvolutionPlan.rename(accepted, "value", "amount");
                selected.alterColumns(List.of(new ColumnAlteration.Builder("value").rename("amount").build()));
            } else {
                target = LanceSchemaEvolutionPlan.drop(accepted, "value");
                selected.dropColumns(List.of("value"));
            }
            byte[] targetFence = fence(selected);
            var names = target.columns().stream().map(LanceColumn::name).toList();
            assertThat(selected.getSchema().getFields().stream().map(Field::getName).toList()).containsExactlyElementsOf(names);
            assertThat(targetFence).isNotEqualTo(accepted.schemaFence());
            var calls = new ArrayList<NativeDatasetSchemaProfile>();
            var control = new NativeDatasetControlPlane() {
                @Override public byte[] schemaFingerprint(ConnectorSession session,
                        List<ConnectorTableMetadata.Column> declaration) {
                    return schemaFingerprint(session, declaration, NativeDatasetSchemaProfile.STANDARD);
                }

                @Override public byte[] schemaFingerprint(ConnectorSession session,
                        List<ConnectorTableMetadata.Column> declaration, NativeDatasetSchemaProfile requested) {
                    calls.add(requested);
                    var selectedNames = declaration.stream().map(ConnectorTableMetadata.Column::name).toList();
                    assertThat(declaration.stream().filter(column -> column.type() == PangrovaType.VECTOR)
                            .map(ConnectorTableMetadata.Column::parameterizedType).toList())
                            .containsExactly(new VectorType(DIMENSION, VectorElementType.FLOAT));
                    if (selectedNames.equals(BASE_NAMES)) {
                        return requested == NativeDatasetSchemaProfile.STANDARD ? standardFence : vectorFence;
                    }
                    assertThat(selectedNames).containsExactlyElementsOf(names);
                    assertThat(requested).isEqualTo(profile);
                    return targetFence;
                }

                @Override public NativeDatasetInputSchema inputSchema(ConnectorSession session,
                        List<ConnectorTableMetadata.Column> declaration, NativeDatasetSchemaProfile requested) {
                    var physical = schemaFingerprint(session, declaration, requested);
                    var declared = declaration.stream().map(ConnectorTableMetadata.Column::name).toList();
                    var schema = declared.equals(BASE_NAMES)
                            ? requested == NativeDatasetSchemaProfile.STANDARD ? standardSchema : vectorSchema
                            : selected.getSchema();
                    return new NativeDatasetInputSchema(physical, metadataStream(schema, allocator));
                }

                @Override public NativeDatasetScanPage scanPartitions(ConnectorSession session,
                        AcceptedSourceSnapshot snapshot, OptionalLong after, int limit, SplitPlanningBudget budget) {
                    throw new AssertionError("A schema-only profile selection never scans partitions");
                }

                @Override public void cleanupSourceObjects(ConnectorSession session, SourcePublicationReservation reservation) {
                    throw new AssertionError("A schema-only profile selection never cleans objects");
                }

                @Override public NativeWritePreparation prepareWrite(ConnectorSession session,
                        ConnectorOutputTableHandle output, List<byte[]> fragments, DistributedWriteCommitContext context,
                        SourcePublicationReservation reservation) {
                    throw new AssertionError("A schema-only profile selection never writes data");
                }
            };
            var session = LanceHistoricalReadTestData.session();
            if (adding) {
                var newFields = selected.getLanceSchema().fields();
                assertThat(newFields.subList(0, oldIds.size()).stream().map(field -> field.getId()).toList())
                        .containsExactlyElementsOf(oldIds);
                int newId = newFields.get(oldIds.size()).getId();
                var original = snapshot(accepted);
                var intent = LanceSchemaEvolutionPlan.observeNullableAddition(
                        session, control, "alter-quality", original, newColumn, newId);
                assertThat(intent.change()).isInstanceOfSatisfying(SourceSchemaEvolutionIntent.AddNullableColumn.class,
                        added -> {
                            assertThat(added.fieldId()).isEqualTo(newId);
                            assertThat(added.targetName()).isEqualTo("quality");
                        });
                assertThat(intent.target().schemaSha256()).containsExactly(targetFence);
                assertThat(intent.base().table().schemaSha256()).containsExactly(accepted.schemaFence());
            } else {
                byte[] observed = LanceSchemaEvolutionPlan.targetPhysicalFingerprint(
                        session, control, accepted, target);
                assertThat(observed).containsExactly(targetFence);
            }
            if (fixed) {
                assertThat(calls).containsExactly(NativeDatasetSchemaProfile.STANDARD, profile, profile);
            } else {
                assertThat(calls).containsExactly(profile, profile);
            }
            if (adding && fixed) {
                calls.clear();
                var drifted = new LanceTableHandle(accepted.catalog(), accepted.tenantId(), accepted.table(),
                        accepted.tableId(), accepted.datasetUri(), accepted.columns(), accepted.properties(),
                        new byte[32], accepted.version(), accepted.revision(), accepted.rowCount());
                assertThatThrownBy(() -> LanceSchemaEvolutionPlan.observeNullableAddition(
                        session, control, "alter-quality", snapshot(drifted), newColumn, 8))
                        .hasMessageContaining("original physical fence");
                assertThat(calls).containsExactly(
                        NativeDatasetSchemaProfile.STANDARD, NativeDatasetSchemaProfile.ORDINARY_VECTOR);
            }
        }
    }

    private static LanceCatalogStore.Snapshot snapshot(LanceTableHandle accepted) {
        String membership = "a".repeat(64);
        var ref = new AcceptedSourceSnapshot(new SourceCatalogDeployment(accepted.catalog(), "instance", 1),
                accepted.tenantId(), accepted.tableId(), 1, accepted.datasetUri(), accepted.version(),
                "_pangrova/prepared/" + membership + ".manifest", new byte[32], accepted.schemaFence(), 1,
                "V2", membership, 1);
        return new LanceCatalogStore.Snapshot(accepted, ref);
    }

    private static byte[] metadataStream(Schema schema, RootAllocator allocator) {
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            writer.start();
            writer.end();
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
        return buffer.toByteArray();
    }

    private static Schema schema(boolean fixed) {
        var element = Field.notNullable("item", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
        var type = fixed ? new ArrowType.FixedSizeList(DIMENSION) : new ArrowType.List();
        return new Schema(List.of(Field.nullable("id", new ArrowType.Int(64, true)),
                new Field("embedding", FieldType.nullable(type), List.of(element)),
                Field.nullable("value", new ArrowType.Int(64, true))));
    }

    // This independently reopens actual SDK Arrow metadata. The Native physical SHA codec is
    // separately covered by NativeDatasetControlTest; no production digest equivalence is assumed.
    private static byte[] fence(Dataset dataset) {
        return Sha256Digests.sha256().digest(dataset.getSchema().serializeAsMessage());
    }
}
