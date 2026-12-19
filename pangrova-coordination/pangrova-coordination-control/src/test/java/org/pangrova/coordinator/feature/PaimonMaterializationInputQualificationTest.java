package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.coordinator.feature.enums.RetainedDescriptorUse;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.SchemaEvolution;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.types.enums.PangrovaType;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Typed retained Paimon cohort and real Calcite graph only, not claimed as a serving SDK publication. */
class PaimonMaterializationInputQualificationTest {
    private static final String TENANT = "materialization-tenant";
    private static final String TABLE_ROOT = "s3://qualification/warehouse/table";
    private static final String SOURCE = "lake.db.records";
    private static final String QUERY = "SELECT id FROM " + SOURCE;

    @Test
    void originalPaimonReceiptsProduceDeterministicRelationalInputAllocation() {
        var descriptor = catalog();
        var fixture = new RetainedPaimonFixture(descriptor);
        var relation = relation(fixture.selection());
        var hold = fixture.hold(descriptor);
        var members = List.of(new TrainingDatasetLifecycleStore.SourceHoldStatus(hold, TrainingDatasetPinState.PINNED));
        var plan = new RetainedMaterializationInputPlan(members, relation);
        var reverse = new RetainedMaterializationInputPlan(members, relation);
        var files = fixture.files.stream().map(PaimonRetainedFileRead::submissionSplit).toList();
        files.forEach(plan::accept);
        for (int index = files.size() - 1; index >= 0; index--) {
            reverse.accept(files.get(index));
        }
        var result = plan.finish();
        assertThat(result.sourceSplitCounts()).containsExactlyEntriesOf(Map.of(SOURCE, 2));
        assertThat(result.partitionCount()).isPositive();
        assertThat(result.stageGraphSha256()).isEqualTo(relation.stageGraph().sha256());
        var originalObjects = new HashSet<String>();
        var original = files.stream()
                .map(split -> SnapshotGenerationSplitPlanner.canonicalGenerationSplit(split, "1", originalObjects))
                .toList();
        var expected = FeatureExportStageGraph.fixedAllocation(relation.stageGraph(), Map.of(SOURCE, original));
        assertThat(result.allocationSha256()).isEqualTo(expected.sha256());
        assertThat(reverse.finish()).isEqualTo(result);
    }

    @Test
    void authoritativeFilesChargeTheirLargestUsedVariantOnceInTheSharedBudget() {
        var descriptor = catalog();
        var fixture = new RetainedPaimonFixture(descriptor);
        var hold = fixture.hold(descriptor);
        var costs = fixture.files.stream().mapToInt(PaimonMaterializationInputQualificationTest::encodedBytes).sum();
        var ordinary = ordinaryShard(descriptor, costs);
        var budget = ordinary.budget();
        var uses = Set.of(RetainedDescriptorUse.values());
        for (var file : fixture.files) {
            var observed = DatasetRetainedSourceAuthority.RetainedSplitEvidence.observe(
                    hold, file.candidate().descriptor(), file, uses, budget);
            assertThat(observed.descriptor(RetainedDescriptorUse.COVERAGE)).isEqualTo(file.candidate().descriptor());
            assertThat(observed.descriptor(RetainedDescriptorUse.PHYSICAL_LOCATOR)).isEqualTo(file.submissionSplit());
            assertThat(ExactSourceReadContract.require(observed.descriptor(RetainedDescriptorUse.PHYSICAL_LOCATOR)))
                    .isEqualTo(ExactSourceReadContract.require(file.candidate().descriptor()));
        }
        assertThat(ordinary.encoded().remainingBytes()).isZero();
    }

    @Test
    void rejectedAuthoritativeFileNeverBecomesASecondEmittedMember() {
        var descriptor = catalog();
        var fixture = new RetainedPaimonFixture(descriptor);
        var hold = fixture.hold(descriptor);
        var first = fixture.files.get(0);
        var second = fixture.files.get(1);
        int bytes = first.submissionSplit().getSerializedSize() + second.submissionSplit().getSerializedSize() - 1;
        var ordinary = ordinaryShard(descriptor, bytes);
        var budget = ordinary.budget();
        var uses = Set.of(RetainedDescriptorUse.PHYSICAL_LOCATOR);
        var members = new java.util.ArrayList<org.pangrova.protocol.v2.DataSplit>();

        members.add(DatasetRetainedSourceAuthority.RetainedSplitEvidence.observe(
                hold, first.candidate().descriptor(), first, uses, budget)
                .descriptor(RetainedDescriptorUse.PHYSICAL_LOCATOR));
        assertThat(ordinary.encoded().remainingBytes()).isEqualTo(second.submissionSplit().getSerializedSize() - 1);
        assertThatThrownBy(() -> members.add(DatasetRetainedSourceAuthority.RetainedSplitEvidence.observe(
                hold, second.candidate().descriptor(), second, uses, budget)
                .descriptor(RetainedDescriptorUse.PHYSICAL_LOCATOR)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("stage metadata budget");
        assertThat(members).containsExactly(first.submissionSplit());
    }

    private record SharedBudget(DatasetRetainedSourceAuthority.CoverageBudget budget,
            SplitPlanningBudget.EncodedMetadataBudget encoded) {}

    private static SharedBudget ordinaryShard(CatalogDescriptor descriptor, long retainedPaimonBytes) {
        var catalog = CatalogExecutionBindingFactory.from(descriptor).toBuilder()
                .setConnectorProvider("iceberg").build();
        var source = new TrainingDatasetLifecycleStore.Source("lake.db.ordinary", "47", "ICEBERG",
                UUID.randomUUID().toString(), "s3://qualification/warehouse/ordinary", "d".repeat(64));
        var hold = new DatasetSourceHold(source, Sha256Digests.sha256Hex(catalog.toByteArray()),
                Sha256Digests.sha256Hex("ordinary"), SnapshotPinOwner.forTrainingDataset("7".repeat(64)).id());
        var uri = source.location() + "/data.parquet";
        var ordinary = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", source.id(), source.snapshot(), uri, uri, 0, 128, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET).build()))
                .toBuilder().setCatalog(catalog).build();
        int bytes = ordinary.getSerializedSize();
        var encoded = new SplitPlanningBudget.EncodedMetadataBudget(retainedPaimonBytes + bytes);
        // Ordinary connector metadata has already consumed its original stage byte reservation.
        assertThat(encoded.reserve(bytes)).isEqualTo(bytes);
        var stage = new SplitPlanningBudget(SplitPlanningBudget.standard().deadlineNanos(),
                8, FileGranularity.WHOLE_OBJECT, encoded);
        var budget = new DatasetRetainedSourceAuthority.CoverageBudget(stage);
        var observed = DatasetRetainedSourceAuthority.RetainedSplitEvidence.observe(
                hold, ordinary, null, Set.of(RetainedDescriptorUse.values()), budget);
        assertThat(observed.descriptor(RetainedDescriptorUse.COVERAGE)).isSameAs(ordinary);
        assertThat(observed.descriptor(RetainedDescriptorUse.PHYSICAL_LOCATOR)).isSameAs(ordinary);
        assertThat(encoded.remainingBytes()).isEqualTo(retainedPaimonBytes);
        return new SharedBudget(budget, encoded);
    }

    private static int encodedBytes(PaimonRetainedFileRead file) {
        return Math.max(file.candidate().descriptor().getSerializedSize(), file.submissionSplit().getSerializedSize());
    }

    private static CatalogDescriptor catalog() {
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://qualification/warehouse", "metastore", "pangrova"), "", Set.of(TENANT),
                UUID.randomUUID().toString(), 1, CatalogDeploymentUse.PRIVATE_RETAINED_METADATA);
    }

    private static AuthorizedRelation relation(ConnectorReadSelection selected) {
        var model = CalciteSchema.createRootSchema(false);
        var schema = model.plus().add("lake", new AbstractSchema()).add("db", new AbstractSchema());
        schema.add("records", new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).build();
            }
        });
        var planner = new PangrovaPlanner(model, List.of("lake", "db"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var plan = planner.plan(QUERY).toPlannedQuery();
        var scan = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "db", "records")), Constraint.EMPTY, List.of("id"), Optional.of(selected));
        return new AuthorizedRelation(plan.serializeValidated(compiler), List.of(scan),
                plan.columnNames(), plan.queryOutputColumnTypeNames(), plan.effectivePlanDigest(),
                plan.isSplitIndependent(), Map.of(SOURCE, NativeDatasetSchemaCompiler.compile(
                        selected.declaration().metadata().typedColumns()).schema().toByteArray()),
                Map.of(SOURCE, new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty()))),
                plan.serializeAuthorizedStageGraph(compiler, 1));
    }

    private record Handle(TableIdentity identity) implements ConnectorTableHandle {
        @Override public Optional<TableIdentity> tableIdentity() { return Optional.of(identity); }
    }

    /** Typed original-publication fixture; does not claim an official SDK read or a Native task. */
    private static final class RetainedPaimonFixture {
        private final PaimonRetainedPublication publication;
        private final PaimonRetainedPublication.ObservedMetadata observation;
        private final List<PaimonRetainedFileRead> files;

        RetainedPaimonFixture(CatalogDescriptor descriptor) {
            var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                    descriptor.revision());
            var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, StorageType.S3,
                    TABLE_ROOT, "", "us-east-1", Map.of(), Map.of());
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), TABLE_ROOT);
            var root = new PaimonRetainedPublication.Root(deployment, TENANT, UUID.randomUUID(), "main",
                    "db", "records", scope, 1, "a".repeat(64));
            publication = new PaimonRetainedPublication(root, UUID.randomUUID(), 1,
                    "b".repeat(64), "c".repeat(64), "d".repeat(64), 2);
            var identity = new TableIdentity("PAIMON", root.tableUuid().toString(), TABLE_ROOT,
                    root.schemaFingerprint());
            var fields = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT, OptionalInt.of(0)));
            var declaration = new ConnectorTableMetadata(new SchemaTableName("db", "records"),
                    List.of("id"), fields, Map.of(), Optional.of(identity));
            var selected = new ConnectorReadSelection(new Handle(identity),
                    new ConnectorTableReadMetadata(declaration, TableDeclarationEvidence.EXACT),
                    TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(1),
                    publication.reference().readIdentity(), Optional.of(new ConnectorReadSchemaIdentity(
                            identity, "paimon-main", fields, FieldIdStability.SELECTED_SOURCE)),
                    Optional.empty(), Optional.empty());
            observation = new PaimonRetainedPublication.ObservedMetadata(publication, selected);
            files = java.util.stream.IntStream.range(0, 2)
                    .mapToObj(index -> file(descriptor, location, scope, index)).toList();
        }

        private PaimonRetainedFileRead file(CatalogDescriptor descriptor, ObjectLocation location,
                CatalogObjectMembership.Scope scope, int index) {
            var key = "data-" + index + ".parquet";
            var uri = TABLE_ROOT + "/" + key;
            var scan = PhysicalFileScanDetail.newBuilder().setFileSchemaId(1).setPhysicalRows(2).setRowEnd(2)
                    .setSchemaEvolution(SchemaEvolution.getDefaultInstance());
            var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                    .setPhysicalFileScan(scan).setPaimon(PaimonSplitDetail.newBuilder()
                            .setReadMode(PaimonReadMode.PAIMON_READ_MODE_APPEND).setSnapshotId(1)
                            .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                            .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                            .setMergePolicy(PaimonMergePolicy.getDefaultInstance())
                            .addLsmLevels(LsmLevelDetail.newBuilder().setTotalRecordCount(2)
                                    .addFiles(PhysicalFileReference.newBuilder().setOpaqueLocation(uri)
                                            .setFileSize(200).setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                            .setScan(scan)))).build();
            var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                    "paimon", SOURCE, "1", uri, uri, 0, 200, Map.of(), detail)).toBuilder()
                    .setCatalog(CatalogExecutionBindingFactory.from(descriptor)).build();
            var revision = "version-" + index;
            return new PaimonRetainedFileRead(publication, new PaimonRetainedFileRead.Candidate(index,
                    ExactSourceReadContract.attach(raw, location.exactRevision(key, revision, 200))),
                    new CatalogObjectMembership.Receipt(scope.namespaceId(), uri, revision, 200, "e".repeat(64)));
        }

        DatasetSourceHold hold(CatalogDescriptor descriptor) {
            var root = publication.root();
            return new DatasetSourceHold(new TrainingDatasetLifecycleStore.Source(SOURCE, "1", "PAIMON",
                    root.tableUuid().toString(), TABLE_ROOT, root.schemaFingerprint()),
                    Sha256Digests.sha256Hex(CatalogExecutionBindingFactory.from(descriptor).toByteArray()),
                    publication.reference().readIdentity(),
                    SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("fixture")).id());
        }

        ConnectorReadSelection selection() { return observation.selection(); }

    }
}
