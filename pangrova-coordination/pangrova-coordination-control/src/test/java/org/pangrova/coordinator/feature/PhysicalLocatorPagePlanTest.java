package org.pangrova.coordinator.feature;

import org.pangrova.coordinator.feature.enums.DatasetBlobStorage;

import io.substrait.proto.FilterRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.Type;
import io.substrait.proto.SortField;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.generation.PhysicalRowLocatorPlanAugmenter;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PhysicalLocatorPagePlanTest {
    @Test
    void retainedBlobRouteRequiresTheOriginalProvider() {
        assertThat(DatasetBlobStorage.OSS.matches("oss://bucket/table")).isTrue();
        assertThat(DatasetBlobStorage.S3.matches("s3://bucket/table")).isTrue();
        assertThat(DatasetBlobStorage.OSS.matches("s3://bucket/oss://table")).isFalse();
        assertThat(DatasetBlobStorage.S3.matches("oss://bucket/s3://table")).isFalse();
        assertThat(DatasetBlobStorage.S3.matches("s3a://bucket/table")).isFalse();
    }

    @Test
    void boundedKeysetSortKeepsExactProtectedExpressionsAndPhysicalPosition() throws Exception {
        var original = compile("SELECT CASE WHEN id > 3 THEN 'masked' ELSE text END AS body "
                + "FROM rows WHERE id > 1");
        var source = new java.util.ArrayList<String>();
        var cursor = original.getRelations(0).getRoot().getInput();
        while (!cursor.hasRead()) cursor = cursor.hasProject() ? cursor.getProject().getInput()
                : cursor.getFilter().getInput();
        source.addAll(cursor.getRead().getNamedTable().getNamesList());
        var page = Plan.parseFrom(new PhysicalLocatorPagePlan(original.toByteArray(), source).page(17, 3));
        var root = page.getRelations(0).getRoot();
        assertThat(root.getNamesList()).containsExactly(BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN,
                "body");
        var fetch = root.getInput().getFetch();
        assertThat(fetch.getCountExpr().getLiteral().getI64()).isEqualTo(3);
        assertThat(fetch.getOffsetExpr().getLiteral().getI64()).isZero();
        var sort = fetch.getInput().getSort();
        assertThat(sort.getSortsCount()).isOne();
        assertThat(sort.getSorts(0).getDirection()).isEqualTo(SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_LAST);
        var filter = sort.getInput().getFilter();
        var condition = filter.getCondition().getScalarFunction();
        assertThat(condition.getArguments(1).getValue().getLiteral().getI64()).isEqualTo(17);
        var refer = condition.getArguments(0).getValue().getSelection().getDirectReference().getStructField();
        assertThat(refer.getField()).isZero();
        assertThat(page.getExtensionsList()).containsAll(original.getExtensionsList());
        assertThat(page.getExtensionsList()).anyMatch(e -> e.hasExtensionFunction()
                && e.getExtensionFunction().getFunctionAnchor() == condition.getFunctionReference()
                && e.getExtensionFunction().getName().equals("gt:i64_i64"));
        assertThat(filter.getInput()).isEqualTo(Plan.parseFrom(
                PhysicalRowLocatorPlanAugmenter.prepend(original.toByteArray(), source))
                .getRelations(0).getRoot().getInput());
        var layout = SubstraitRelationLayout.describe(root.getInput()).outputSchema();
        assertThat(layout.getStruct().getTypes(0).hasI64()).isTrue();
        assertThat(layout.getNamesCount()).isEqualTo(2);
        assertThatThrownBy(() -> new PhysicalLocatorPagePlan(original.toByteArray(), source).page(-2, 3))
                .hasMessageContaining("bounds");
        assertThatThrownBy(() -> new PhysicalLocatorPagePlan(original.toByteArray(), source).page(-1, 65_536))
                .hasMessageContaining("bounds");
    }

    @Test
    void projectedPageRetainsProtectedMapAndOrdersOnlySelectedOutputs() throws Exception {
        var original = compile("SELECT id, CASE WHEN id > 3 THEN 'masked' ELSE text END AS body, "
                + "id AS other FROM rows WHERE id > 1");
        var scan = original.getRelations(0).getRoot().getInput();
        while (!scan.hasRead()) scan = scan.hasProject() ? scan.getProject().getInput()
                : scan.getFilter().getInput();
        var plan = new PhysicalLocatorPagePlan(original.toByteArray(), scan.getRead().getNamedTable().getNamesList());
        var full = Plan.parseFrom(plan.page(17, 3)).getRelations(0).getRoot();
        var selected = Plan.parseFrom(plan.page(17, 3, java.util.List.of("other", "body")))
                .getRelations(0).getRoot();
        assertThat(selected.getNamesList()).containsExactly(
                BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN, "other", "body");
        assertThat(selected.getInput().getProject().getInput()).isEqualTo(full.getInput());
        assertThat(selected.getInput().getProject().getCommon().getEmit().getOutputMappingList())
                .containsExactly(0, 3, 2);
        var types = SubstraitRelationLayout.rootSchema(selected).getStruct().getTypesList();
        assertThat(types.get(0).hasI64()).isTrue();
        assertThat(types.get(1).hasI64()).isTrue();
        assertThat(types.get(2).hasVarchar() || types.get(2).hasString()).isTrue();
    }

    @Test
    void actualWideSourceProjectionRemapsPredicateAndComputedFieldsBeforeNativeScan() throws Exception {
        var original = compile("SELECT image, text AS body, id, quality, "
                + "CASE WHEN quality > 4 THEN id ELSE quality END AS derived "
                + "FROM rows WHERE quality > 1", true);
        var scan = sourceRead(original.getRelations(0).getRoot().getInput());
        var plan = new PhysicalLocatorPagePlan(original.toByteArray(), scan.getNamedTable().getNamesList());
        var full = Plan.parseFrom(plan.page(17, 3)).getRelations(0).getRoot();
        var selected = Plan.parseFrom(plan.page(17, 3, List.of("body", "id"))).getRelations(0).getRoot();
        assertThat(selected.getNamesList()).containsExactly(
                BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN, "body", "id");
        var expected = SubstraitRelationLayout.projectSchema(SubstraitRelationLayout.rootSchema(full),
                List.of(0, 2, 3));
        assertThat(SubstraitRelationLayout.rootSchema(selected)).isEqualTo(expected);
        var read = sourceRead(selected.getInput());
        assertThat(read.getNamedTable()).isEqualTo(scan.getNamedTable());
        assertThat(SubstraitRelationLayout.topLevelNames(read.getBaseSchema())).containsExactly(
                "id", "text", "quality", BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN);
        // Check both original row filter and retained CASE dependencies in the actual rewritten tree.
        var filter = selected.getInput().getFetch().getInput().getSort().getInput().getFilter();
        assertThat(filter.getCondition().getScalarFunction().getArguments(0).getValue().getSelection()
                .getDirectReference().getStructField().getField()).isZero();
        assertThat(ordinaryFilter(filter.getInput()).getCondition().getScalarFunction().getArguments(0).getValue()
                .getSelection().getDirectReference().getStructField().getField())
                .isEqualTo(2);
        var originalRoot = original.getRelations(0).getRoot();
        assertThat(sourceRead(originalRoot.getInput())).isEqualTo(scan);
        assertThat(SubstraitRelationLayout.topLevelNames(sourceRead(full.getInput()).getBaseSchema()))
                .contains("image");
    }

    @Test
    void unusedComputedOutputStillRetainsItsOrdinaryInputDependency() throws Exception {
        var original = compile("SELECT image, text AS body, id, quality + 1 AS score "
                + "FROM rows WHERE id > 1", true);
        var scan = sourceRead(original.getRelations(0).getRoot().getInput());
        var plan = new PhysicalLocatorPagePlan(original.toByteArray(), scan.getNamedTable().getNamesList());
        var selected = Plan.parseFrom(plan.page(1, 32, List.of("body"))).getRelations(0).getRoot();
        var source = sourceRead(selected.getInput());
        assertThat(SubstraitRelationLayout.topLevelNames(source.getBaseSchema())).containsExactly(
                "id", "text", "quality", BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN);
        assertThat(selected.getNamesList()).containsExactly(
                BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN, "body");
    }

    @Test
    void retainsNestedDfsNamesAndDuplicateInputAliasesInSelectedOutputOrder() throws Exception {
        var original = compile("SELECT id FROM rows");
        var root = original.getRelations(0).getRoot();
        var simple = sourceRead(root.getInput());
        var integer = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var pose = Type.newBuilder().setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)
                .addTypes(integer).addTypes(integer)).build();
        var schema = NamedStruct.newBuilder().addAllNames(List.of("image", "pose", "x", "y", "id"))
                .setStruct(Type.Struct.newBuilder().addTypes(integer).addTypes(pose).addTypes(integer));
        var read = simple.toBuilder().setBaseSchema(schema).setCommon(RelCommon.newBuilder()
                .setEmit(RelCommon.Emit.newBuilder().addAllOutputMapping(List.of(1, 2, 2))));
        var exact = original.toBuilder().setRelations(0, original.getRelations(0).toBuilder()
                .setRoot(root.toBuilder().setInput(Rel.newBuilder().setRead(read)).clearNames()
                        .addAllNames(List.of("pose", "x", "y", "id", "alias")))).build();
        var pages = new PhysicalLocatorPagePlan(exact.toByteArray(), simple.getNamedTable().getNamesList());
        var complete = Plan.parseFrom(pages.page(2, 8)).getRelations(0).getRoot();
        var selected = Plan.parseFrom(pages.page(2, 8, List.of("alias", "pose"))).getRelations(0).getRoot();
        assertThat(SubstraitRelationLayout.rootSchema(selected)).isEqualTo(
                SubstraitRelationLayout.projectSchema(SubstraitRelationLayout.rootSchema(complete), List.of(0, 3, 1)));
        var narrowed = sourceRead(selected.getInput()).getBaseSchema();
        assertThat(narrowed.getNamesList()).containsExactly(
                "pose", "x", "y", "id", BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN);
        assertThat(narrowed.getStruct().getTypes(0)).isEqualTo(pose);
    }

    private static ReadRel sourceRead(Rel relation) {
        return switch (relation.getRelTypeCase()) {
            case READ -> relation.getRead();
            case PROJECT -> sourceRead(relation.getProject().getInput());
            case FILTER -> sourceRead(relation.getFilter().getInput());
            case FETCH -> sourceRead(relation.getFetch().getInput());
            case SORT -> sourceRead(relation.getSort().getInput());
            default -> throw new AssertionError("Expected one linear physical locator source");
        };
    }

    private static FilterRel ordinaryFilter(Rel relation) {
        return switch (relation.getRelTypeCase()) {
            case FILTER -> relation.getFilter();
            case PROJECT -> ordinaryFilter(relation.getProject().getInput());
            default -> throw new AssertionError("Expected retained source predicate");
        };
    }

    @Test
    void projectedLogicalVectorTypesFollowFinalColumnOrderBeforeLocatorOffset() {
        var first = org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder().setColumnIndex(0)
                .setLogicalType(org.pangrova.protocol.type.VectorLogicalType.create(3)).build();
        var last = first.toBuilder().setColumnIndex(2)
                .setLogicalType(org.pangrova.protocol.type.VectorLogicalType.create(5)).build();
        var projection = PhysicalLocatorPagePlan.Projection.resolve(java.util.List.of("a", "id", "b"),
                java.util.List.of("b", "id"));
        assertThat(projection.logicalTypes(java.util.List.of(first, last)))
                .containsExactly(last.toBuilder().setColumnIndex(0).build());
    }

    @Test
    void actualNativeInventoryAdmitsTheAddedKeysetShape() throws Exception {
        var inventory = org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory();
        assertThat(PhysicalLocatorPagePlan.supportsPage(inventory)).isTrue();
        assertThat(PhysicalLocatorPagePlan.supportsPage(org.pangrova.protocol.v2.CapabilityInventory
                .getDefaultInstance())).isFalse();
    }

    @Test
    void releaseQualifiedPhysicalSupplyUsesTheExactCapturedNativeInventoryAndCohort() throws Exception {
        var inventory = org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory();
        var sources = List.of(new TrainingDatasetStatementService.SourceVersion("lake.raw.events", "PAIMON", "4"),
                new TrainingDatasetStatementService.SourceVersion("media.raw.events", "LANCE", "7"));
        assertThat(DatasetPhysicalServingPolicy.unavailable().approves(sources)).isFalse();
        String artifact = org.pangrova.common.crypto.Sha256Digests.sha256Hex("test-artifact-identity");
        String evidence = org.pangrova.common.crypto.Sha256Digests.sha256Hex("test-release-evidence");
        var cohort = Set.of(org.pangrova.connector.api.enums.ConnectorFormat.PAIMON,
                org.pangrova.connector.api.enums.ConnectorFormat.LANCE);
        var policy = DatasetPhysicalServingPolicy.forQualifiedRelease(artifact,
                new DatasetPhysicalServingPolicy.Qualification(artifact, evidence,
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(inventory.toByteArray()),
                        Set.of(cohort)));
        assertThat(policy.approves(sources)).isTrue();
        var paimon = retained(sources.get(0), "s3://lake/warehouse/events");
        var lance = retained(sources.get(1), "s3://lake/warehouse/media");
        assertThat(policy.approvesRetained(List.of(paimon, lance))).isTrue();
        assertThat(policy.approvesRetained(List.of(retained(sources.get(0), "oss://lake/warehouse/events"),
                lance))).isFalse();
        assertThat(policy.supports(inventory)).isTrue();
    }

    @Test
    void retainedBlobResultRequiresItsOriginalHoldAfterTheWorkerJoins() {
        var now = java.time.Instant.parse("2026-01-01T00:00:00Z");
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        DatasetBlobSourceAdmission.requireReadableAt(now.plusSeconds(1), now, checks::incrementAndGet);
        assertThat(checks.get()).isEqualTo(1);
        assertThatThrownBy(() -> DatasetBlobSourceAdmission.requireReadableAt(now, now, checks::incrementAndGet))
                .hasMessageContaining("no longer readable");
        assertThat(checks.get()).isEqualTo(1);
        assertThatThrownBy(() -> DatasetBlobSourceAdmission.requireReadableAt(now.plusSeconds(1), now, () -> {
            throw new IllegalStateException("Original owner is not retained");
        })).hasMessageContaining("Original owner is not retained");
    }

    @Test
    void publicBlobWindowRequiresSeparateSameArtifactAndNativeInventoryAcceptance() throws Exception {
        var inventory = org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory();
        String artifact = "a".repeat(64);
        String inventorySha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(inventory.toByteArray());
        var lance = Set.of(Set.of(org.pangrova.connector.api.enums.ConnectorFormat.LANCE));
        var singleton = new DatasetPhysicalServingPolicy.Qualification(artifact, "b".repeat(64), inventorySha,
                lance);
        var blob = new DatasetPhysicalServingPolicy.Qualification(artifact, "c".repeat(64), inventorySha, lance);
        assertThatThrownBy(() -> DatasetPhysicalServingPolicy.unavailable()
                .withQualifiedPublicS3BlobRead(artifact, blob)).isInstanceOf(IllegalArgumentException.class);
        var pages = DatasetPhysicalServingPolicy.unavailable().withQualifiedSingleton(artifact, singleton);
        assertThat(pages.publicS3BlobReadEnabled()).isFalse();
        assertThat(pages.supportsPublicS3BlobRead(inventory)).isFalse();
        assertThatThrownBy(() -> pages.withQualifiedPublicS3BlobRead(artifact, singleton))
                .isInstanceOf(IllegalArgumentException.class);
        var otherInventory = new DatasetPhysicalServingPolicy.Qualification(artifact, "d".repeat(64),
                "e".repeat(64), lance);
        assertThatThrownBy(() -> pages.withQualifiedPublicS3BlobRead(artifact, otherInventory))
                .isInstanceOf(IllegalArgumentException.class);
        var reads = pages.withQualifiedPublicS3BlobRead(artifact, blob);
        assertThat(reads.publicS3BlobReadEnabled()).isTrue();
        assertThat(reads.supportsPublicS3BlobRead(inventory)).isTrue();
        assertThat(reads.supportsPublicS3BlobRead(inventory.toBuilder()
                .setImmutableArtifactCacheCapacityBytes(inventory.getImmutableArtifactCacheCapacityBytes() + 1)
                .build())).isFalse();
    }

    @Test
    void independentSingletonEvidenceDoesNotReuseVectorProofOrAuthorizeOss() throws Exception {
        var inventory = org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory();
        String artifact = "a".repeat(64);
        var proof = new DatasetPhysicalServingPolicy.Qualification(artifact, "b".repeat(64),
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(inventory.toByteArray()),
                Set.of(Set.of(org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG)));
        var source = new TrainingDatasetStatementService.SourceVersion("lake.raw.events", "ICEBERG", "4");
        var vectorOnly = DatasetPhysicalServingPolicy.forQualifiedRelease(artifact, proof);
        assertThat(vectorOnly.approvesSingleton(List.of(source))).isFalse();
        assertThat(vectorOnly.supportsSingleton(inventory)).isFalse();
        var singletonOnly = DatasetPhysicalServingPolicy.unavailable().withQualifiedSingleton(artifact, proof);
        assertThat(singletonOnly.publicPhysicalEnabled()).isTrue();
        assertThat(singletonOnly.approves(List.of(source, source))).isFalse();
        assertThat(singletonOnly.approvesSingleton(List.of(source))).isTrue();
        assertThat(singletonOnly.approvesRetainedSingleton(List.of(retained(source, "s3://lake/events")))).isTrue();
        assertThat(singletonOnly.approvesRetainedSingleton(List.of(retained(source, "oss://lake/events")))).isFalse();
        assertThat(singletonOnly.supportsSingleton(inventory)).isTrue();
        assertThat(singletonOnly.supportsSingleton(inventory.toBuilder()
                .setImmutableArtifactCacheCapacityBytes(inventory.getImmutableArtifactCacheCapacityBytes() + 1)
                .build())).isFalse();
        assertThat(singletonOnly.supports(inventory)).isFalse();
        assertThatThrownBy(() -> DatasetPhysicalServingPolicy.unavailable().withQualifiedSingleton("c".repeat(64),
                proof)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void singletonMetadataAdvertisesWithoutSealingAndDoesNotReuseAnotherScope() throws Exception {
        var original = compile("SELECT id FROM rows");
        byte[] wire = original.toByteArray();
        var source = sourceRead(original.getRelations(0).getRoot().getInput()).getNamedTable().getNamesList();
        String logical = "a".repeat(64);
        String scope = "b".repeat(64);
        String sealed = "c".repeat(64);
        var first = TrainingDatasetStatementService.inspectSingletonPhysicalDescription(
                wire, source, logical, scope, java.util.Optional::empty).orElseThrow();
        assertThat(first.planSha256()).isNull();
        var prior = new org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header(sealed, logical, scope, 1);
        assertThat(TrainingDatasetStatementService.inspectSingletonPhysicalDescription(wire, source, logical, scope,
                () -> java.util.Optional.of(prior)).orElseThrow().planSha256()).isEqualTo(sealed);
        assertThat(TrainingDatasetStatementService.inspectSingletonPhysicalDescription(
                wire, source, logical, "d".repeat(64), () -> java.util.Optional.of(prior))).isEmpty();
        assertThat(TrainingDatasetStatementService.inspectSingletonPhysicalDescription(wire,
                List.of("lake", "raw", "other"), logical, scope,
                () -> { throw new AssertionError("Invalid source must not consult the stored manifest"); })).isEmpty();
    }

    private static org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source retained(
            TrainingDatasetStatementService.SourceVersion source, String location) {
        return new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                source.sourceId(), source.snapshot(), source.format(), "fixture", location, "fixture");
    }

    @Test
    void singletonTerminalExportNeverInheritsOrGrantsOtherRoles() {
        var source = new TrainingDatasetStatementService.SourceVersion("lake.db.docs", "ICEBERG", "7");
        var one = List.of(source);
        var vector = List.of(source,
                new TrainingDatasetStatementService.SourceVersion("lake.db.other", "ICEBERG", "4"));
        String artifact = "1".repeat(64);
        var proof = new DatasetPhysicalServingPolicy.Qualification(artifact, "2".repeat(64),
                "3".repeat(64), Set.of(Set.of(org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG)));
        var absent = DatasetPhysicalServingPolicy.unavailable();
        var existing = absent.withQualifiedSingleton(artifact, proof).withQualifiedTerminalExport(artifact, proof);
        assertThat(existing.terminalExportInventory(one)).isEmpty();
        assertThat(existing.terminalExportInventory(vector)).contains(proof.nativeInventorySha256());
        var terminal = absent.withQualifiedSingletonTerminalExport(artifact, proof);
        assertThat(terminal.terminalExportInventory(one)).contains(proof.nativeInventorySha256());
        assertThat(terminal.terminalExportInventory(vector)).isEmpty();
        assertThat(terminal.terminalExportInventory(List.of(
                new TrainingDatasetStatementService.SourceVersion("lake.db.other", "LANCE", "7")))).isEmpty();
        assertThat(terminal.computeExportInventory(one)).isEmpty();
        assertThat(terminal.publicMaterializedInventory(one)).isEmpty();
        assertThat(terminal.approvesSingleton(one)).isFalse();
        assertThatThrownBy(() -> absent.withQualifiedSingletonTerminalExport("4".repeat(64), proof))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void typedMaterializedQualificationNeverBorrowsOrdinaryEvidenceOrAnotherInventory() {
        String artifact = "1".repeat(64);
        var formats = Set.of(Set.of(org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG));
        var typed = new DatasetPhysicalServingPolicy.Qualification(artifact, "2".repeat(64), "3".repeat(64), formats);
        var old = new DatasetPhysicalServingPolicy.Qualification(artifact, "4".repeat(64), "5".repeat(64), formats);
        var one = List.of(new TrainingDatasetStatementService.SourceVersion("lake.db.docs", "ICEBERG", "7"));
        var absent = DatasetPhysicalServingPolicy.unavailable().withQualifiedSingletonTerminalExport(artifact, old);
        assertThat(absent.typedMaterializedEnabled()).isFalse();
        assertThat(absent.typedMaterializedInventory(one)).isEmpty();
        var policy = absent.withQualifiedTypedMaterialized(artifact, typed);
        assertThat(policy.typedMaterializedInventory(one)).contains(typed.nativeInventorySha256());
        assertThat(policy.terminalExportInventory(one)).contains(old.nativeInventorySha256());
        assertThat(policy.publicMaterializedInventory(one)).isEmpty();
        assertThat(policy.typedMaterializedInventory(List.of(one.get(0), one.get(0)))).isEmpty();
        assertThat(policy.typedMaterializedInventory(List.of(
                new TrainingDatasetStatementService.SourceVersion("lake.db.docs", "LANCE", "7")))).isEmpty();
        assertThatThrownBy(() -> absent.withQualifiedTypedMaterialized(artifact, old))
                .hasMessageContaining("independent release");
        assertThatThrownBy(() -> absent.withQualifiedTypedMaterialized("6".repeat(64), typed))
                .hasMessageContaining("same-release");
    }

    @Test
    void typedIndependentTargetCannotBorrowLegacyCohortOrGrantLegacyOutput() {
        String artifact = "1".repeat(64);
        var format = org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG;
        var one = List.of(new TrainingDatasetStatementService.SourceVersion("lake.db.docs", "ICEBERG", "7"));
        var base = DatasetPhysicalServingPolicy.unavailable();
        var legacy = new DatasetPhysicalServingPolicy.Qualification(artifact, "2".repeat(64),
                "3".repeat(64), Set.of(Set.of(format)));
        var paired = new DatasetPhysicalServingPolicy.Qualification(artifact, "4".repeat(64),
                "5".repeat(64), Set.of(), Set.of(format));
        assertThat(base.withQualifiedTypedMaterialized(artifact, legacy).typedIndependentS3Inventory(one)).isEmpty();
        var policy = base.withQualifiedTypedMaterialized(artifact, paired);
        assertThat(policy.typedIndependentS3Inventory(one)).contains("5".repeat(64));
        assertThat(policy.typedMaterializedInventory(one)).isEmpty();
        assertThat(policy.typedIndependentS3Inventory(List.of(one.get(0), one.get(0)))).isEmpty();
        assertThat(policy.typedIndependentS3Inventory(List.of(new TrainingDatasetStatementService.SourceVersion(
                "lake.db.docs", "LANCE", "7")))).isEmpty();
        assertThatThrownBy(() -> base.withQualifiedSingletonTerminalExport(artifact, paired))
                .hasMessageContaining("another role");
    }

    @Test
    void independentOssTargetOnlyAdmitsItsExactSignedWorkerCohort() {
        String artifact = "1".repeat(64);
        var format = org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG;
        var one = List.of(new TrainingDatasetStatementService.SourceVersion("lake.db.docs", "ICEBERG", "7"));
        var proof = new DatasetPhysicalServingPolicy.Qualification(artifact, "2".repeat(64), "3".repeat(64),
                Set.of(), Set.of(), java.util.Map.of(format, Set.of("worker-a", "worker-b")));
        var policy = DatasetPhysicalServingPolicy.unavailable().withQualifiedTypedMaterialized(artifact, proof);
        assertThat(policy.typedIndependentOssInventory(one)).contains("3".repeat(64));
        assertThat(policy.typedIndependentOssWorkers(one)).containsExactlyInAnyOrder("worker-a", "worker-b");
        assertThat(policy.typedIndependentS3Inventory(one)).isEmpty();
        assertThat(policy.typedMaterializedInventory(one)).isEmpty();
        assertThat(policy.typedIndependentOssWorkers(List.of(new TrainingDatasetStatementService.SourceVersion(
                "lake.db.docs", "LANCE", "7")))).isEmpty();
        assertThat(policy.typedIndependentOssWorkers(List.of(one.get(0), one.get(0)))).isEmpty();
    }

    @Test
    void signedPhysicalIcebergOssSourceDoesNotQualifyAnyOtherProviderPair() {
        var format = org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG;
        String artifact = "1".repeat(64);
        var proof = new DatasetPhysicalServingPolicy.Qualification(artifact, "2".repeat(64), "3".repeat(64),
                Set.of(), Set.of(), java.util.Map.of(), Set.of("source-worker"));
        var policy = DatasetPhysicalServingPolicy.unavailable().withQualifiedTypedMaterialized(artifact, proof);
        var one = List.of(new TrainingDatasetStatementService.SourceVersion("lake.db.docs", format.formatName(), "7"));
        assertThat(policy.typedIcebergOssInventory(one)).contains("3".repeat(64));
        assertThat(policy.typedIcebergOssWorkers(one)).containsExactly("source-worker");
        assertThat(policy.typedIndependentOssInventory(one)).isEmpty();
        assertThat(policy.typedIndependentS3Inventory(one)).isEmpty();
        assertThat(policy.typedMaterializedInventory(one)).isEmpty();
        assertThat(policy.typedIcebergOssInventory(List.of(new TrainingDatasetStatementService.SourceVersion(
                "lake.db.docs", "PAIMON", "7")))).isEmpty();
    }

    @Test
    void observedTypedCandidateIsNotSignedPublicMaterialization() {
        String artifact = "1".repeat(64);
        String inventory = "3".repeat(64);
        var format = org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG;
        var base = DatasetPhysicalServingPolicy.unavailable();
        var observed = base.withObservedTypedCandidate(artifact, inventory, Set.of(format));
        var source = List.of(new TrainingDatasetStatementService.SourceVersion("lake.db.docs", "ICEBERG", "7"));
        assertThat(observed.observedTypedInventory()).contains(inventory);
        assertThat(observed.matchesObservedTypedCandidate(inventory, "ICEBERG")).isTrue();
        assertThat(observed.matchesObservedTypedCandidate("4".repeat(64), "ICEBERG")).isFalse();
        assertThat(observed.matchesObservedTypedCandidate(inventory, "LANCE")).isFalse();
        assertThat(observed.typedMaterializedEnabled()).isFalse();
        assertThat(observed.typedMaterializedInventory(source)).isEmpty();
        var signed = new DatasetPhysicalServingPolicy.Qualification(artifact, "2".repeat(64), inventory,
                Set.of(Set.of(format)));
        assertThatThrownBy(() -> observed.withQualifiedTypedMaterialized(artifact, signed))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base.withQualifiedTypedMaterialized(artifact, signed)
                .withObservedTypedCandidate(artifact, inventory, Set.of(format)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void publicMaterializedReleaseUsesIndependentComputeTerminalAndReadEvidence() {
        var sources = List.of(new TrainingDatasetStatementService.SourceVersion("lake.raw.events", "PAIMON", "4"),
                new TrainingDatasetStatementService.SourceVersion("media.raw.events", "LANCE", "7"));
        var cohort = Set.of(org.pangrova.connector.api.enums.ConnectorFormat.PAIMON,
                org.pangrova.connector.api.enums.ConnectorFormat.LANCE);
        String artifact = "a".repeat(64);
        var compute = new DatasetPhysicalServingPolicy.Qualification(artifact, "b".repeat(64),
                "c".repeat(64), Set.of(cohort));
        var terminal = new DatasetPhysicalServingPolicy.Qualification(artifact, "d".repeat(64),
                "e".repeat(64), Set.of(cohort));
        var read = new DatasetPhysicalServingPolicy.Qualification(artifact, "f".repeat(64),
                "1".repeat(64), Set.of(cohort));
        var policy = DatasetPhysicalServingPolicy.unavailable()
                .withQualifiedComputeExport(artifact, compute)
                .withQualifiedTerminalExport(artifact, terminal)
                .withQualifiedPublicMaterialized(artifact, read);
        assertThat(policy.publicMaterializedEnabled()).isTrue();
        assertThat(policy.computeExportInventory(sources)).contains(compute.nativeInventorySha256());
        assertThat(policy.terminalExportInventory(sources)).contains(terminal.nativeInventorySha256());
        assertThat(policy.publicMaterializedInventory(sources)).contains(read.nativeInventorySha256());
        assertThat(policy.enabled()).isFalse(); // Physical SNAPSHOT serving is independent.
    }

    @Test
    void retainedBlobProjectionPermitsDirectRowsButNeverFilteredAliasedOrLimitedMembership() throws Exception {
        for (String sql : List.of("SELECT text FROM rows", "SELECT id, text FROM rows",
                "SELECT text FROM rows WHERE id > 1", "SELECT text FROM rows LIMIT 1",
                "SELECT text AS renamed FROM rows", "SELECT id AS text FROM rows",
                "SELECT UPPER(text) AS text FROM rows")) {
            var plan = compile(sql);
            var root = plan.getRelations(0).getRoot();
            var names = root.getNamesList();
            var source = sourceRead(root.getInput()).getNamedTable().getNamesList();
            if (sql.equals("SELECT text FROM rows") || sql.equals("SELECT id, text FROM rows")) {
                DatasetBlobSourceAdmission.requireDirectOutput(plan, source, names, "text");
            } else {
                assertThatThrownBy(() -> DatasetBlobSourceAdmission.requireDirectOutput(plan, source, names, "text"))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    private static Plan compile(String sql) throws Exception {
        return compile(sql, false);
    }

    private static Plan compile(String sql, boolean wide) throws Exception {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add("rows", new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                var builder = factory.builder().add("id", SqlTypeName.BIGINT)
                        .add("text", SqlTypeName.VARCHAR, 100);
                if (wide) builder.add("image", SqlTypeName.VARBINARY, 16_777_216).add("quality", SqlTypeName.BIGINT);
                return builder.build();
            }
        });
        var relation = new PangrovaPlanner(schema).plan(sql).plan();
        return Plan.parseFrom(new SubstraitPlanSerializer().serialize(new SubstraitConverter().convert(relation)));
    }
}
