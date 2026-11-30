package org.pangrova.coordinator.feature;

import com.google.protobuf.UnknownFieldSet;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan.Context;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan.QualifiedFile;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.RequiredSubfields;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Controlled admitted-revision fixtures test the content identity, not live S3/OSS reads. */
class DatasetPhysicalSplitPlanTest {
    @TempDir Path warehouse;

    private static final String SHA = "a".repeat(64);
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("iceberg").setCatalogRevision(1)
            .setCatalogIncarnationId("incarnation").setConfigurationFingerprint(
                    org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[]{1})).build();

    @Test
    void providerScopeAndAllCanonicalSplitBytesDefineStableMembership() {
        for (StorageType provider : List.of(StorageType.S3, StorageType.OSS)) {
            String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
            var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, provider,
                    scheme + "://bucket/table", "https://storage.example.com", "region", Map.of(), Map.of());
            var context = new Context(SHA, SHA, SHA, "lake.raw.source", "17", "selection-id",
                    Sha256Digests.sha256Hex(CATALOG.toByteArray()), route.revisionScopeSha256());
            var a = new QualifiedFile(split(scheme, "a.parquet", false),
                    route.exactRevision("a.parquet", "v1", 100));
            var b = new QualifiedFile(split(scheme, "b.parquet", false),
                    route.exactRevision("b.parquet", "v1", 100));
            var first = DatasetPhysicalSplitPlan.prepare(context, route, List.of(a, b));
            var reordered = new QualifiedFile(split(scheme, "a.parquet", true), a.revision());
            var second = DatasetPhysicalSplitPlan.prepare(context, route, List.of(b, reordered));
            assertThat(first.sha256()).isEqualTo(second.sha256());
            assertThat(first.members()).containsExactlyElementsOf(second.members());
            var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint(first.sha256(), first.members().get(0).id(), 99);
            assertThat(second.requireCheckpoint(checkpoint)).isEqualTo(first.members().get(0));

            assertThat(a.descriptor().hasExactSourceRevision()).isTrue();
            assertThat(a.descriptor().getSplitId()).startsWith(ExactSourceReadContract.ID_PREFIX);
            assertThat(ExactSourceReadContract.require(a.descriptor())).isEqualTo(a.revision());
            assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(a.descriptor()))
                    .hasMessageContaining("qualified version-aware Native reader");
            var replacement = route.exactRevision("a.parquet", "v2", 100);
            assertThatThrownBy(() -> new QualifiedFile(a.descriptor(), replacement))
                    .hasMessageContaining("cannot be replaced");
            var replaced = new QualifiedFile(split(scheme, "a.parquet", false), replacement);
            var changed = DatasetPhysicalSplitPlan.prepare(context, route, List.of(replaced, b));
            assertThatThrownBy(() -> changed.requireCheckpoint(checkpoint))
                    .hasMessageContaining("another Dataset plan");
            var detail = a.descriptor().getFileDetail().toBuilder()
                    .putRequiredSubfields("c", RequiredSubfields.newBuilder().addPaths("new").build());
            var physicalChanged = new QualifiedFile(
                    a.descriptor().toBuilder().setFileDetail(detail).build(), a.revision());
            assertThat(DatasetPhysicalSplitPlan.prepare(context, route, List.of(physicalChanged, b)).sha256())
                    .isNotEqualTo(first.sha256());
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(context, route, List.of(a, replaced)))
                    .hasMessageContaining("repeats");
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(context, route, List.of(new QualifiedFile(
                    a.descriptor().toBuilder().setLength(90).build(), a.revision()))))
                    .hasMessageContaining("whole object identity");
            var other = scheme + "://other-bucket/table/a.parquet";
            var wrongBucket = split(scheme, "a.parquet", false).toBuilder()
                    .setDataObjectId(other).setOpaqueLocation(other)
                    .setSplitId(DataSplitProtoCodec.stableSplitId("iceberg", "lake.raw.source", "17",
                            other, other, 0, 100)).build();
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(
                    context, route, List.of(new QualifiedFile(wrongBucket, a.revision()))))
                    .hasMessageContaining("physical split object");
            var unknown = UnknownFieldSet.newBuilder().addField(666, UnknownFieldSet.Field.newBuilder()
                    .addVarint(1).build()).build();
            var unsupported = a.descriptor().toBuilder().setFileDetail(
                    a.descriptor().getFileDetail().toBuilder().mergeUnknownFields(unknown)).build();
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(context, route, List.of(new QualifiedFile(
                    unsupported, a.revision())))).isInstanceOf(IllegalArgumentException.class);
            // A restored immutable commitment is not allowed to upgrade a legacy
            // path-only descriptor or overwrite a previously attached receipt.
            var legacy = split(scheme, "a.parquet", false);
            assertThatThrownBy(() -> new QualifiedFile(
                    GenerationSplit.of(legacy.getDataObjectId(), legacy.toByteArray()), a.revision()))
                    .hasMessageContaining("lacks its exact immutable object revision");
            assertThatThrownBy(() -> new QualifiedFile(a.encoded(), replacement))
                    .hasMessageContaining("differs from its retained revision");
            var stripped = a.descriptor().toBuilder().clearExactSourceRevision().build();
            assertThatThrownBy(() -> new QualifiedFile(
                    GenerationSplit.of(stripped.getDataObjectId(), stripped.toByteArray()), a.revision()))
                    .hasMessageContaining("lacks its exact immutable object revision");
            var wrongScope = ObjectLocation.forRoot("other-profile", provider, scheme + "://bucket/table",
                    "https://storage.example.com", "region", Map.of(), Map.of());
            var wrongContext = new Context(SHA, SHA, SHA, "lake.raw.source", "17", "selection-id",
                    Sha256Digests.sha256Hex(CATALOG.toByteArray()), wrongScope.revisionScopeSha256());
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(wrongContext, wrongScope, List.of()))
                    .hasMessageContaining("ordinary exact source scope");
        }
    }

    @Test
    void actualIcebergHistoricalSelectorAndRealCompiledPlanMustMatchBeforePagePreparation() throws Exception {
        verifySelection(warehouse);
    }

    static void verifySelection(Path warehouse) throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "source"),
                    new org.apache.iceberg.Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var writer = Parquet.<org.apache.iceberg.data.Record>writeData(table.io().newOutputFile(
                            table.location() + "/data/fixture.parquet"))
                    .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                    .withSpec(PartitionSpec.unpartitioned()).build();
            try (writer) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", 7L);
                writer.write(row);
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
            table.refresh();
            var metadata = new IcebergMetadata(catalog, "lake");
            var session = SessionContextConverter.toConnectorSession(new QuerySession("fixture-read", Map.of(),
                    new UserIdentity("reader", java.util.Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture()),
                    "lake", "raw");
            var handle = metadata.getTableHandle(session, new SchemaTableName("raw", "source"));
            var exact = metadata.bindRead(session, handle);
            metadata.validateReadBinding(session, exact);
            var relation = compile(exact);
            var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, StorageType.S3,
                    "s3://bucket/table", "https://storage.example.com", "region", Map.of(), Map.of());
            long snapshot = exact.snapshotId().orElseThrow();
            var context = new Context(SHA, SHA, Sha256Digests.sha256Hex(relation.planBytes()),
                    "lake.raw.source", Long.toString(snapshot), exact.sourceIdentity(),
                    Sha256Digests.sha256Hex(CATALOG.toByteArray()), route.revisionScopeSha256());
            // Exact object receipt remains a controlled fixture until the provider-native read is qualified.
            var descriptor = split("s3", "a.parquet", false, snapshot);
            var physical = DatasetPhysicalSplitPlan.prepare(context, route, List.of(
                    new QualifiedFile(descriptor, route.exactRevision("a.parquet", "v1", 100))));
            var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint(
                    physical.sha256(), physical.members().get(0).id(), 9);
            var page = physical.preparePage(checkpoint, relation, 3);
            var exactDescriptor = page.member().file().descriptor();
            assertThat(ExactSourceReadContract.require(exactDescriptor))
                    .isEqualTo(page.member().file().revision());
            assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(exactDescriptor))
                    .hasMessageContaining("qualified version-aware Native reader");
            var fetch = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(page.planBytes())
                    .getRelations(0).getRoot().getInput().getFetch();
            assertThat(fetch.getCountExpr().getLiteral().getI64()).isEqualTo(3);
            table.newAppend().commit();
            var changed = metadata.bindRead(session,
                    metadata.getTableHandle(session, new SchemaTableName("raw", "source")));
            assertThatThrownBy(() -> physical.preparePage(checkpoint, compile(changed), 3))
                    .hasMessageContaining("differs");
        }
    }

    private static AuthorizedRelation compile(org.pangrova.connector.api.metadata.table.ConnectorReadSelection exact) {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema());
        schema.add("source", new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).build();
            }
        });
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var plan = planner.plan("SELECT id FROM lake.raw.source WHERE id > 0").toPlannedQuery();
        return new AuthorizedRelation(plan.serializeValidated(compiler),
                List.of(new SplitSourceDescriptor("lake", "raw", "source", Constraint.EMPTY,
                        List.of("id"), Optional.of(exact))), plan.columnNames(), plan.queryOutputColumnTypeNames(),
                plan.effectivePlanDigest(), plan.isSplitIndependent(), Map.of(), Map.of(),
                plan.serializeAuthorizedStageGraph(compiler, 1));
    }

    private static DataSplit split(String scheme, String name, boolean reversed) {
        return split(scheme, name, reversed, 17);
    }

    private static DataSplit split(String scheme, String name, boolean reversed, long snapshot) {
        var uri = scheme + "://bucket/table/" + name;
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                        .setSnapshotId(snapshot).setDataFileSizeBytes(100));
        var paths = RequiredSubfields.newBuilder().addPaths("field").build();
        for (String key : reversed ? List.of("b", "a") : List.of("a", "b")) detail.putRequiredSubfields(key, paths);
        return DataSplit.newBuilder().setSplitId(DataSplitProtoCodec.stableSplitId("iceberg", "lake.raw.source",
                        Long.toString(snapshot), uri, uri, 0, 100))
                .setConnectorId("iceberg").setSourceId("lake.raw.source")
                .setSourceSnapshot(Long.toString(snapshot)).setDataObjectId(uri).setOpaqueLocation(uri).setLength(100)
                .setCatalog(CATALOG).setFileDetail(detail).build();
    }
}
