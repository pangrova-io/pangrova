package org.pangrova.coordinator.query.execution.dispatch.dag;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IndexEvalHintDetail;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.PartitionValue;
import org.pangrova.protocol.v2.RequiredSubfields;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.SchemaEvolution;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.requiresPartitionReceiptPlanning;

class NativePartitionReadPlannerTest {

    private static FileSplitDetail.Builder ordinaryDetail() {
        return FileSplitDetail.newBuilder()
                .setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                .setScanPartition(ScanPartitionDetail.newBuilder()
                        .setPartitionId(3)
                        .setPhysicalRows(7)
                        .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder()
                                .setMembershipId("a".repeat(64))
                                .setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32]))));
    }

    private static DataSplit.Builder ordinarySplit() {
        return DataSplit.newBuilder()
                .setConnectorId("lance")
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake"))
                .setFileDetail(ordinaryDetail());
    }

    private static DataSplit withDetail(FileSplitDetail.Builder detail) {
        return ordinarySplit().setFileDetail(detail).build();
    }

    @Test
    void hiddenStableFieldDoesNotAuthorizeAnOssReadWithoutItsLiveMutationOwner() {
        var candidate = ordinarySplit().setSourceId("lake.db.docs");
        var partition = candidate.getFileDetailBuilder().getScanPartitionBuilder();
        partition.getAcceptedSnapshotBuilder().setDatasetUri("oss://bucket/warehouse/docs");
        partition.getExactReadReceiptsBuilder().addPhysicalProjection("$pangrova$stable_row_id");
        assertThatIllegalArgumentException().isThrownBy(() ->
                NativePartitionReadPlanner.requireOssMutationOwner("query", false, null, candidate.build()));
        partition.clearExactReadReceipts();
        assertThatIllegalArgumentException().isThrownBy(() ->
                NativePartitionReadPlanner.requireOssMutationOwner("query", true, null, candidate.build()));
    }

    @Test
    void scalarQualificationDetachesResidualDigestFromItsSupplier() {
        var identity = WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("domain").setIncarnationId("original-worker").build();
        var inventory = CapabilityInventory.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).build();
        var residual = new NativeDatasetReadReceiptPort.ScalarReadTarget("worker", identity, inventory,
                NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL);
        var ordinary = new NativeDatasetReadReceiptPort.ScalarReadTarget("worker", identity, inventory);
        var owner = new ConnectorQueryAuthority() {
            @Override public String queryId() { return "original"; }
            @Override public boolean isClosed() { return false; }
            @Override public void requireDrained() {}
            @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        };
        var publication = new SourceRetentionIdentity(1, "a".repeat(64), "b".repeat(64), "c".repeat(64));
        var pin = new SnapshotPinOwner("index-read:original", 0, publication.membershipId());
        byte[] supplied = new byte[32];
        supplied[0] = (byte) 0xDF;
        var anchor = new NativeReadReceiptPorts.ScalarQualification(owner, publication, pin, 0, residual,
                com.google.protobuf.UnsafeByteOperations.unsafeWrap(supplied));
        supplied[0] = 0;
        assertThat(anchor.residualSha256().byteAt(0)).isEqualTo((byte) 0xDF);
        assertThat(anchor.residualSha256().size()).isEqualTo(32);
        assertThat(new NativeReadReceiptPorts.ScalarQualification(owner, publication, pin, 0, ordinary)
                .residualSha256().isEmpty()).isTrue();
        assertThatIllegalArgumentException().isThrownBy(
                () -> new NativeReadReceiptPorts.ScalarQualification(owner, publication, pin, 0, residual));
    }

    @Test
    void actualCalciteJoinBindsEachLanceSourceToItsOwnFinalPhysicalFields() throws Exception {
        var root = org.apache.calcite.jdbc.CalciteSchema.createRootSchema(false);
        root.plus().add("lake", new org.apache.calcite.schema.impl.AbstractSchema())
                .add("raw", new org.apache.calcite.schema.impl.AbstractSchema()).add("a", table("score"));
        root.plus().add("warehouse", new org.apache.calcite.schema.impl.AbstractSchema())
                .add("raw", new org.apache.calcite.schema.impl.AbstractSchema()).add("b", table("weight"));
        var planner = new org.pangrova.planner.analysis.PangrovaPlanner(root, java.util.List.of("lake", "raw"));
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(planner,
                new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
        var plan = planner.plan("SELECT a.id AS left_id, a.score, b.id AS right_id, b.weight "
                + "FROM lake.raw.a a JOIN warehouse.raw.b b ON a.id=b.id").toPlannedQuery();
        var first = ordinarySplit().setSourceId("lake.raw.a").build();
        var second = ordinarySplit().setSourceId("warehouse.raw.b")
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("warehouse")).build();
        var full = org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.physicalProjection(
                org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(plan.serializeValidated(compiler)));
        assertThat(full.requireSplit(first)).containsExactly("id", "score");
        assertThat(full.requireSplit(second)).containsExactly("id", "weight");
        assertThat(requiresPartitionReceiptPlanning(first)).isTrue();
        assertThat(requiresPartitionReceiptPlanning(second)).isTrue();
        var firstPlanned = first.toBuilder().setFileDetail(first.getFileDetail().toBuilder()
                .setScanPartition(first.getFileDetail().getScanPartition().toBuilder()
                        .setExactReadReceipts(LancePartitionReadReceipts.newBuilder()))).build();
        assertThat(requiresPartitionReceiptPlanning(firstPlanned)).isFalse();
        // A completed receipt must still be accepted by the existing final projection contract.
        assertThat(full.requireSplit(firstPlanned)).isEqualTo(full.requireSplit(first));

        var observed = new java.util.HashSet<String>();
        var graph = plan.serializeAuthorizedStageGraph(compiler, 2);
        for (var stage : graph.stages()) {
            if (stage.sources().isEmpty()) continue;
            var projected = org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.physicalProjection(
                    org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(stage.serializedPlan().planBytes()));
            for (var scan : stage.sources()) {
                var selected = scan.qualifiedName().equals("lake.raw.a") ? first : second;
                assertThat(projected.requireSplit(selected)).isEqualTo(full.requireSplit(selected));
                observed.add(scan.qualifiedName());
            }
        }
        assertThat(observed).containsExactlyInAnyOrder("lake.raw.a", "warehouse.raw.b");
    }

    @Test
    void actualOrdinaryCalciteFilterSelectsItsTypedI64PredicateWithoutRewritingThePlan() throws Exception {
        var root = org.apache.calcite.jdbc.CalciteSchema.createRootSchema(false);
        root.plus().add("lake", new org.apache.calcite.schema.impl.AbstractSchema())
                .add("raw", new org.apache.calcite.schema.impl.AbstractSchema()).add("a", table("score"));
        var planner = new org.pangrova.planner.analysis.PangrovaPlanner(root, java.util.List.of("lake", "raw"));
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(planner,
                new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
        var plan = planner.plan("SELECT id, score FROM lake.raw.a WHERE id = CAST(17 AS BIGINT)")
                .toPlannedQuery();
        var bound = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(plan.serializeValidated(compiler));
        var selected = org.pangrova.protocol.catalog.NativeScalarIndexReadCodec
                .inspectOriginalPredicate(bound, "lake.raw.a").orElseThrow();
        assertThat(selected.fieldName()).isEqualTo("id");
        assertThat(selected.projection()).containsExactly("id", "score");
        assertThat(selected.value()).isEqualTo(17);
        var exact = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("qualified", "localhost", 8080, 8081);
        var target = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ScalarReadTarget(
                exact.workerId(), exact.workerExecutionIdentity().toProto(), exact.capabilityInventory());
        assertThat(NativePartitionReadPlanner.matches(target, exact)).isTrue();
        var repeated = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("qualified", "localhost", 8080,
                8081, exact.workerExecutionIdentity());
        assertThat(NativePartitionReadPlanner.matches(target, repeated)).isTrue();
    }

    @Test
    void onlyAnEnrolledEqualityMayPreserveTheWholeRootBeforeFragmentation() {
        var root = org.apache.calcite.jdbc.CalciteSchema.createRootSchema(false);
        root.plus().add("lake", new org.apache.calcite.schema.impl.AbstractSchema())
                .add("raw", new org.apache.calcite.schema.impl.AbstractSchema()).add("a", table("score"));
        var planner = new org.pangrova.planner.analysis.PangrovaPlanner(root, java.util.List.of("lake", "raw"));
        var ports = new NativeReadReceiptPorts();
        var source = new org.pangrova.metadata.api.catalog.CatalogDescriptor("lake",
                org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "lance",
                org.pangrova.metadata.api.enums.CatalogState.ACTIVE,
                java.util.Map.of("warehouse", "s3://bucket/root"), "", java.util.Set.of());
        var reads = new NativePartitionReadPlanner(name -> source, ports);
        var equality = planner.plan("SELECT score FROM lake.raw.a WHERE id = 1").toPlannedQuery();
        var oss = new NativePartitionReadPlanner(name -> new org.pangrova.metadata.api.catalog.CatalogDescriptor(
                "lake", org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "lance",
                org.pangrova.metadata.api.enums.CatalogState.ACTIVE,
                java.util.Map.of("warehouse", "oss://bucket/root"), "", java.util.Set.of()), ports);
        assertThat(reads.prefersScalarRoot(equality)).isFalse();
        assertThat(oss.prefersScalarRoot(equality)).isFalse();
        ports.bindPrivateScalarQualification((session, key, snapshot, predicate) -> {
            throw new AssertionError("Fragmentation must not acquire the original pin");
        });
        assertThat(reads.prefersScalarRoot(equality)).isTrue();
        assertThat(oss.prefersScalarRoot(equality)).isTrue();
        assertThat(oss.prefersScalarRoot(planner.plan(
                "SELECT score FROM lake.raw.a WHERE id > 1").toPlannedQuery())).isFalse();
        assertThat(equality.fragmentForCluster(1).stages()).hasSize(1);
        assertThat(reads.prefersScalarRoot(planner.plan(
                "SELECT score FROM lake.raw.a WHERE id > 1").toPlannedQuery())).isFalse();
        assertThat(reads.prefersScalarRoot(planner.plan(
                "SELECT score FROM lake.raw.a WHERE id = 1 OR id = 3").toPlannedQuery())).isFalse();
    }

    private static org.apache.calcite.schema.impl.AbstractTable table(String dataColumn) {
        return new org.apache.calcite.schema.impl.AbstractTable() {
            @Override
            public org.apache.calcite.rel.type.RelDataType getRowType(
                    org.apache.calcite.rel.type.RelDataTypeFactory factory) {
                return factory.builder().add("id", org.apache.calcite.sql.type.SqlTypeName.BIGINT)
                        .add(dataColumn, org.apache.calcite.sql.type.SqlTypeName.BIGINT).build();
            }
        };
    }

    @Test
    void admitsAnOrdinaryUnplannedLanceSplitWithItsExactRevisionScope() {
        assertThat(requiresPartitionReceiptPlanning(ordinarySplit().build())).isTrue();
    }

    @Test
    void leavesScopeLessOrdinaryLanceSnapshotsOnTheExistingSplitContract() {
        var scopeLess = withDetail(ordinaryDetail().setScanPartition(
                ordinaryDetail().getScanPartition().toBuilder()
                        .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder()
                                .setMembershipId("a".repeat(64)))));
        assertThat(requiresPartitionReceiptPlanning(scopeLess)).isFalse();
    }

    @Test
    void refusesASplitThatAlreadyCarriesExactReceipts() {
        var planned = withDetail(ordinaryDetail().setScanPartition(
                ordinaryDetail().getScanPartition().toBuilder()
                        .setExactReadReceipts(LancePartitionReadReceipts.newBuilder())));
        assertThat(requiresPartitionReceiptPlanning(planned)).isFalse();
    }

    @Test
    void refusesIndexEvaluatedSchemaEvolvedAndSubfieldSplits() {
        assertThat(requiresPartitionReceiptPlanning(
                withDetail(ordinaryDetail().addIndexEvalHints(IndexEvalHintDetail.newBuilder())))).isFalse();
        assertThat(requiresPartitionReceiptPlanning(
                withDetail(ordinaryDetail().setSchemaEvolution(SchemaEvolution.newBuilder())))).isFalse();
        assertThat(requiresPartitionReceiptPlanning(
                withDetail(ordinaryDetail().putRequiredSubfields("column", RequiredSubfields.getDefaultInstance()))))
                .isFalse();
        assertThat(requiresPartitionReceiptPlanning(
                withDetail(ordinaryDetail().setSchemaDescriptorRef(4)))).isFalse();
    }

    @Test
    void refusesPartitionedAnotherConnectorAndUnboundSplits() {
        assertThat(requiresPartitionReceiptPlanning(
                ordinarySplit().addPartitionValues(PartitionValue.newBuilder()).build())).isFalse();
        assertThat(requiresPartitionReceiptPlanning(
                ordinarySplit().setConnectorId("paimon").build())).isFalse();
        assertThat(requiresPartitionReceiptPlanning(
                ordinarySplit().clearCatalog().build())).isFalse();
        assertThat(requiresPartitionReceiptPlanning(withDetail(ordinaryDetail().setScanPartition(
                ScanPartitionDetail.newBuilder().setPartitionId(3))))).isFalse();
    }
}
