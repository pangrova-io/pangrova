package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.schema.ColumnAlteration;
import org.apache.arrow.memory.RootAllocator;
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
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.metadata.NativeWritePreparation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Official local SDK schema oracle for the connector profile-selection boundary, not a Native publication. */
class LancePublishedVectorSchemaProfileTest {
    private static final int DIMENSION = 4;
    private static final List<String> BASE_NAMES = List.of("id", "embedding", "value");
    @TempDir Path warehouse;

    @Test
    void scalarRenameKeepsOriginalFixedVectorPhysicalSchema() {
        verify(true);
    }

    @Test
    void scalarDropKeepsOriginalLegacyListPhysicalSchema() {
        verify(false);
    }

    private void verify(boolean fixed) {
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
            LanceSchemaEvolutionPlan.Declaration target;
            if (fixed) {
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
            byte[] observed = LanceSchemaEvolutionPlan.targetPhysicalFingerprint(
                    LanceHistoricalReadTestData.session(), control, accepted, target);
            assertThat(observed).containsExactly(targetFence);
            if (fixed) {
                assertThat(calls).containsExactly(NativeDatasetSchemaProfile.STANDARD, profile, profile);
            } else {
                assertThat(calls).containsExactly(profile, profile);
            }
        }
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
