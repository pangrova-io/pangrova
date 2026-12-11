package org.pangrova.testing.integration.catalog;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import io.substrait.proto.Plan;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.lance.LanceColumn;
import org.pangrova.connector.lance.OrdinaryPublicationAcceptanceProbe;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintResult;
import org.pangrova.protocol.v2.LanceBm25TokenizerProfile;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceIvfFlatL2Spec;
import org.pangrova.protocol.v2.LanceOfficialIndexRowDomain;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.LanceUtf8Bm25Spec;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;
import org.pangrova.types.primitive.BigIntType;
import org.pangrova.types.primitive.VarcharType;
import org.pangrova.worker.jni.NativeCommandBuilder;
import org.pangrova.worker.jni.NativeRuntime;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Legitimate fixed F32 and UTF8 corpora written by the actual ordinary Native writer. */
final class OfficialIndexTestSource {
    static final int ROWS = 512;
    static final int DIMENSIONS = 4;
    static final int MIDPOINT = ROWS / 2;
    static final float QUERY = 800.25f;
    static final int TOP_K = 4;
    private static final long MIB = 1024 * 1024;

    private OfficialIndexTestSource() {}

    static String field(boolean vector) { return vector ? "embedding" : "body"; }

    static LanceOfficialIndexSpec spec(boolean vector) {
        var builder = LanceOfficialIndexSpec.newBuilder()
                .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID);
        return (vector ? builder.setVector(LanceIvfFlatL2Spec.newBuilder().setDimensions(DIMENSIONS))
                : builder.setText(LanceUtf8Bm25Spec.newBuilder().setTokenizerProfile(
                        LanceBm25TokenizerProfile.LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15))).build();
    }

    static List<LanceColumn> columns(boolean vector) {
        return List.of(new LanceColumn("id", PangrovaType.BIGINT, BigIntType.INSTANCE.getTypeSignature()),
                vector ? new LanceColumn(field(true), PangrovaType.VECTOR,
                        new VectorType(DIMENSIONS, VectorElementType.FLOAT).getTypeSignature())
                        : new LanceColumn(field(false), PangrovaType.VARCHAR,
                                VarcharType.UNBOUNDED.getTypeSignature()));
    }

    private static NativeDatasetSchemaCompiler.CompiledSchema schema(boolean vector) {
        return NativeDatasetSchemaCompiler.compile(columns(vector).stream()
                .map(OrdinaryPublicationAcceptanceProbe::exactColumn).toList());
    }

    static List<Integer> rows(int begin, int end) {
        return java.util.stream.IntStream.range(begin, end).boxed().toList();
    }

    static String body(long id) {
        return switch ((int) id) {
            case 255 -> "garden orchid";
            case 400 -> "orchid orchid garden";
            case 511 -> "orchid maple";
            default -> "garden maple";
        };
    }

    static Plan plan(List<Integer> rows, boolean vector) {
        var type = schema(vector).schema();
        var plan = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build());
        var root = plan.addRelationsBuilder().getRootBuilder().addAllNames(type.getNamesList());
        var values = root.getInputBuilder().getReadBuilder().setBaseSchema(type).getVirtualTableBuilder();
        for (int row : rows) {
            var fields = values.addExpressionsBuilder();
            fields.addFieldsBuilder().getLiteralBuilder().setI64(row);
            var value = fields.addFieldsBuilder().getLiteralBuilder();
            if (vector) {
                var list = value.getListBuilder();
                list.addValuesBuilder().setFp32(2.0f * row);
                for (int i = 1; i < DIMENSIONS; i++) list.addValuesBuilder().setFp32(0.0f);
            } else {
                value.setString(body(row));
            }
        }
        return plan.build();
    }

    static byte[] physicalFence(CatalogDescriptor descriptor, boolean vector) {
        var compiled = schema(vector);
        var observed = DatasetSchemaFingerprintRequest.newBuilder()
                .setCatalog(CatalogExecutionBindingFactory.from(descriptor)).setSchema(compiled.schema())
                .addAllColumnTypes(compiled.columnTypes())
                .setSchemaProfile(vector ? LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR
                        : LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_STANDARD)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"))
                .setDeadlineEpochMs(System.currentTimeMillis() + 60_000).build();
        var request = NativeCommandBuilder.buildCommand(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT,
                observed);
        var response = NativeCommandBuilder.requireSuccess(NativeRuntime.nativeCommand(0, request), "official source schema");
        try {
            return response.getPayload().unpack(DatasetSchemaFingerprintResult.class)
                    .getPhysicalSchemaSha256().getDigest().toByteArray();
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Original official source schema observation differs", failure);
        }
    }

    /** Independent official SDK reads the exact accepted provider versions and supplies the actual stable field ID. */
    static int verifyOriginal(SourceExactClosureAuthority authority, AcceptedSourceSnapshot accepted,
            List<ExactReceipt> originalMembers, ObjectLocation location, ObjectStoreAccessor objects,
            Path directory, List<Integer> expected, boolean vector) throws Exception {
        Path root = OrdinaryAcceptedReadQualification.reopen(authority, accepted, originalMembers, location, objects,
                directory);
        var actual = new ArrayList<Integer>();
        try (var allocator = new RootAllocator(32 * MIB);
                var dataset = Dataset.open(allocator, root.toString(), new ReadOptions.Builder()
                        .setVersion(Math.toIntExact(accepted.version())).build());
                var scan = dataset.newScan(new ScanOptions.Builder().columns(List.of("id", field(vector)))
                        .batchSize(64).build());
                var batches = scan.scanBatches()) {
            var schemaField = dataset.getLanceSchema().fields().stream()
                    .filter(value -> value.getName().equals(field(vector))).findFirst().orElseThrow();
            if (vector) assertThat(schemaField.getType()).isEqualTo(new ArrowType.FixedSizeList(DIMENSIONS));
            else assertThat(schemaField.getType()).isInstanceOf(ArrowType.Utf8.class);
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                var ids = (BigIntVector) batch.getVector("id");
                for (int row = 0; row < batch.getRowCount(); row++) {
                    long id = ids.get(row);
                    actual.add(Math.toIntExact(id));
                    requireValue(id, batch.getVector(field(vector)).getObject(row), vector);
                }
            }
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(dataset.countRows()).isEqualTo(expected.size());
            return schemaField.getId();
        }
    }

    static void requireValue(long id, Object actual, boolean vector) {
        if (vector) {
            assertThat(actual).isInstanceOf(List.class);
            var list = (List<?>) actual;
            assertThat(list).hasSize(DIMENSIONS);
            assertThat(((Number) list.get(0)).floatValue()).isEqualTo(2.0f * id);
            for (int i = 1; i < DIMENSIONS; i++) assertThat(((Number) list.get(i)).floatValue()).isZero();
        } else {
            assertThat(actual.toString()).isEqualTo(body(id));
        }
    }
}
