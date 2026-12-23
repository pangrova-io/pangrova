package org.pangrova.coordinator.feature;

import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PartitionClaim;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.HexFormat;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Receives the original real PG publication and selected connector declaration; no Worker byte-read claim. */
public final class GeneratedExportTemplateFixture {
    private GeneratedExportTemplateFixture() {}

    public static void verify(DataSource db, GeneratedValueGenerationBindingResolver resolver,
            ConnectorReadSelection selected,
            List<DataSplit> splits, String tenant, String source, String column,
            GeneratedValueGenerationBindingResolver.ResolvedRead original,
            org.pangrova.metadata.catalog.registry.CatalogRegistry registry,
            org.pangrova.connector.api.session.ConnectorSession session,
            Runnable alignFeatureSchema, Runnable restoreEvolvedSchema) throws Exception {
        var table = QualifiedTableName.resolve(List.of(source.split("\\.")));
        var declaration = selected.declaration().requireExactDeclaration();
        var schema = NativeDatasetSchemaCompiler.compile(declaration.typedColumns()).schema();
        int target = declaration.columns().indexOf(column);
        assertThat(target).isGreaterThanOrEqualTo(0);
        assertThat(schema.getStruct().getTypes(target).hasList()).isTrue();
        var read = ReadRel.newBuilder().setBaseSchema(schema).setNamedTable(
                ReadRel.NamedTable.newBuilder().addAllNames(List.of(table.catalog(), table.schema(), table.table())))
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(target)));
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(Rel.newBuilder().setRead(read)).addNames(column))).build();
        var descriptor = new SplitSourceDescriptor(PlanningRelationAuthority.physical(table),
                Constraint.EMPTY, List.of(column), Optional.of(selected));
        var stage = new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of()), List.of(descriptor),
                List.of(column), List.of(), List.of(), 0, 0);
        var sink = OperatorBinding.newBuilder().setPlanNodeId(TabularExportPlanBuilder.PLAN_NODE_ID)
                .setCapability(BuiltInCapabilityCatalog.tabularExportPlanRef()).build();
        var prepared = FeatureExportStageGraph.prepareUnsignedGeneratedStage(
                stage, sink, tenant, Map.of(source, splits), resolver);
        assertThat(prepared.operatorBindings()).hasSize(2);
        assertThat(prepared.operatorBindings().get(0).getArtifactsList()).containsExactly(original.artifact());
        assertThat(prepared.operatorBindings().get(0).getCapability())
                .isEqualTo(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef());
        alignFeatureSchema.run();
        try {
            verifyPublicPlanner(registry, session, resolver, source, column, tenant, splits.get(0).getSourceSnapshot(),
                    schema, descriptor, stage, plan);
        } finally {
            restoreEvolvedSchema.run();
        }
        assertThat(prepared.operatorBindings().get(1)).isEqualTo(sink);
        var frozen = GenerationStageTemplateCodec.freeze(prepared, List.of());
        assertThat(frozen.publicationReads()).singleElement().satisfies(pointer ->
                assertThat(pointer.manifestSha256()).isEqualTo(original.artifact().getReadEpoch()));
        assertThat(original.artifact().getSplitObjectsCount()).isZero();
        var actual = Plan.parseFrom(prepared.planBytes()).getRelations(0).getRoot().getInput().getExtensionSingle();
        assertThat(actual.getDetail().unpack(RelationDetailEnvelope.class).getArtifactBuild().getInputFieldsList())
                .containsExactly(column);
        assertThat(SubstraitRelationLayout.describe(actual.getInput()).outputSchema()).isEqualTo(
                SubstraitRelationLayout.rootSchema(plan.getRelations(0).getRoot()));
        assertThatThrownBy(() -> FeatureExportStageGraph.prepareUnsignedGeneratedStage(
                stage, sink, tenant, Map.of(source, splits.subList(0, 1)), resolver))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exactly cover");
        verifyClaim(db, table, tenant, column, splits, prepared);
        var physical = plan.toBuilder().setRelations(0, plan.getRelations(0).toBuilder().setRoot(
                plan.getRelations(0).getRoot().toBuilder().clearNames().addNames("title").setInput(
                        Rel.newBuilder().setRead(read.setCommon(RelCommon.newBuilder().setEmit(
                                RelCommon.Emit.newBuilder().addOutputMapping(declaration.columns().indexOf("title"))))))))
                .build();
        var ordinary = new BoundExecutionPlan(TabularExportPlanBuilder.build(physical.toByteArray()).planBytes(),
                List.of(sink));
        verifyOrdinaryClaim(db, table, tenant, splits, ordinary);
    }

    private static void verifyPublicPlanner(org.pangrova.metadata.catalog.registry.CatalogRegistry registry,
            org.pangrova.connector.api.session.ConnectorSession session,
            GeneratedValueGenerationBindingResolver resolver, String source, String column, String tenant,
            String snapshot, io.substrait.proto.NamedStruct schema, SplitSourceDescriptor descriptor,
            AuthorizedStageGraph.SerializedStage stage, Plan plan) {
        var graph = new AuthorizedStageGraph(org.pangrova.planner.enums.StageTerminalPurpose.RELATIONAL_EXPORT,
                List.of(stage), List.of());
        var policy = new DeferredAuthorizationScope.PolicySnapshot(Optional.empty(),
                Map.of(column, Optional.empty()));
        var compiled = new org.pangrova.planner.analysis.AuthorizedRelation(plan.toByteArray(),
                List.of(descriptor), List.of(column), List.of("VECTOR"), "c".repeat(64), false,
                Map.of(source, schema.toByteArray()), Map.of(source, policy), graph);
        var feature = new DurableTabularExportPlanner.ExportDefinition(tenant,
                org.pangrova.ai.control.enums.CatalogExportKind.FEATURE_VIEW, "lake", "sales",
                "export_fixture", 1, source, "d".repeat(64), "fixture-feature");
        var splitPlanner = new org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner(registry);
        var ordinary = new DurableTabularExportPlanner(splitPlanner, "file:///warehouse/system", registry);
        assertThatThrownBy(() -> ordinary.prepare(feature, snapshot, session, session.getUser(), read -> compiled))
                .hasMessageContaining("retained generated-value publication");
        var old = new DurableTabularExportPlanner(splitPlanner, "file:///warehouse/system", registry,
                name -> Optional.empty(), 0, Optional.of(new DurableTabularExportPlanner.GeneratedExportAdmission(
                        resolver, worker(false))));
        assertThatThrownBy(() -> old.prepare(feature, snapshot, session, session.getUser(), read -> compiled))
                .hasMessageContaining("required capability");
        var qualified = new DurableTabularExportPlanner(splitPlanner, "file:///warehouse/system", registry,
                name -> Optional.empty(), 0, Optional.of(new DurableTabularExportPlanner.GeneratedExportAdmission(
                        resolver, worker(true))));
        var result = qualified.prepare(feature, snapshot, session, session.getUser(), read -> compiled);
        var again = qualified.prepare(feature, snapshot, session, session.getUser(), read -> compiled);
        assertThat(result.job().jobId()).isEqualTo(again.job().jobId());
        var bindings = result.dispatch().stageGraph().requireStage(0).template().publicationReads();
        assertThat(bindings).hasSize(1);
        assertThat(result.pages()).isNotEmpty();
    }

    // Synthetic exact-current capability metadata, deliberately not an actual Native runtime capture.
    private static org.pangrova.coordinator.scheduler.placement.WorkerSelector worker(boolean background) {
        var actual = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.canonicalInventory();
        var inventory = actual.toBuilder().clearCapabilities();
        var current = BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef();
        var read = BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef();
        for (var descriptor : actual.getCapabilitiesList()) {
            if (descriptor.getRef().getCapabilityId().equals(current.getCapabilityId())
                    || descriptor.getRef().getCapabilityId().equals(read.getCapabilityId())) continue;
            inventory.addCapabilities(descriptor);
        }
        inventory.setImmutableArtifactCacheCapacityBytes(64L * 1024 * 1024);
        var overlay = org.pangrova.protocol.v2.CapabilityDescriptor.newBuilder()
                .setRef(read.toBuilder().setImplementationBuildId(
                        org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers.NATIVE_BUILD_ID))
                .setKind(org.pangrova.protocol.v2.CapabilityKind.CAPABILITY_KIND_MATERIALIZER)
                .setPlacement(org.pangrova.protocol.v2.ExecutionPlacement.EXECUTION_PLACEMENT_NATIVE)
                .addExecutionModes(org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_BATCH)
                .setRequiredPrivilege("SELECT")
                .setLimits(org.pangrova.protocol.v2.CapabilityLimits.newBuilder()
                        .setMaxInputBytes(2L * 1024 * 1024 * 1024)
                        .setMaxOutputBytes(2L * 1024 * 1024 * 1024))
                .addSupportedArtifactFormats(BuiltInCapabilityCatalog.generatedValuesArtifactFormat());
        inventory.addCapabilities(overlay);
        if (background) {
            inventory.addCapabilities(overlay.clone().setRef(current.toBuilder().setImplementationBuildId(
                    org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers.NATIVE_BUILD_ID)));
        }
        var metadata = new org.pangrova.coordinator.worker.WorkerInfo("worker-1", "127.0.0.1", 8080, 8081, 8082,
                org.pangrova.scheduler.api.enums.HealthState.ACTIVE, org.pangrova.common.enums.MemoryPressure.NONE,
                0, 0, Long.MAX_VALUE, Instant.now(), 1, "default", 2, "rack-a", List.of(), null,
                inventory.build(), 0, org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-1"));
        return new org.pangrova.coordinator.scheduler.placement.WorkerSelector() {
            @Override
            public org.pangrova.coordinator.worker.WorkerInfo select(String ignored) { return metadata; }
            @Override
            public org.pangrova.protocol.v2.StageResourceGrant computeResourceLimit(
                    int parallelism, int concurrentStages, org.pangrova.coordinator.worker.WorkerInfo selected) {
                return org.pangrova.protocol.v2.StageResourceGrant.newBuilder().setGrantId("test").build();
            }
        };
    }

    private static void verifyOrdinaryClaim(DataSource db, QualifiedTableName table, String tenant,
            List<DataSplit> splits, BoundExecutionPlan prepared) throws Exception {
        try (var owners = new CoordinatorGenerationExecutionFixtures(db)) {
            var key = createConsumer(db, table, tenant, "title", "title", splits, prepared, "export-ordinary-column");
            var anchor = owners.takeOwnership(tenant, key.jobId(), "ordinary-export-coordinator", 7);
            var claim = new PartitionClaim(key, anchor, 0, 0, 0, 7, Duration.ofMinutes(1), Instant.now());
            assertThat(ModelAuthorityFixtures.artifacts().stages(db).preparePartition(claim,
                    evidence -> evidence).orElseThrow().publications()).isEmpty();
            assertThat(references(db, anchor.executionId())).isZero();
            assertThat(ModelAuthorityFixtures.artifacts().builds(db).cancelJob(
                    tenant, key.jobId(), "fixture no Worker dispatched", Instant.now())).isTrue();
            owners.ownership("ordinary-export-coordinator").release(key);
        }
    }

    private static void verifyClaim(DataSource db, QualifiedTableName table, String tenant, String column,
            List<DataSplit> splits, BoundExecutionPlan prepared) throws Exception {
        var jobs = ModelAuthorityFixtures.artifacts().builds(db);
        var stages = ModelAuthorityFixtures.artifacts().stages(db);
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var owners = new CoordinatorGenerationExecutionFixtures(db)) {
            var key = createConsumer(db, table, tenant, column, column, splits, prepared, "export-generated-sidecar");
            var anchor = owners.takeOwnership(tenant, key.jobId(), "generated-export-coordinator", 7);
            var claim = new PartitionClaim(key, anchor, 0, 0, 0, 7, Duration.ofMinutes(1), Instant.now());
            assertThatThrownBy(() -> stages.preparePartition(claim, evidence -> {
                throw new IllegalStateException("deliberate local preparation rollback");
            })).hasMessageContaining("deliberate local preparation rollback");
            assertThat(references(db, anchor.executionId())).isZero();
            var issued = stages.preparePartition(claim, evidence -> evidence).orElseThrow();
            assertThat(issued.publications()).hasSize(1);
            var publication = issued.publications().values().iterator().next();
            assertThat(publication.sourceObjectIds()).containsExactlyInAnyOrderElementsOf(
                    splits.stream().map(DataSplit::getDataObjectId).toList());
            assertThat(publication.outputs()).hasSize(2 * splits.size());
            assertThat(references(db, anchor.executionId())).isOne();
            assertThat(stages.prepareLeasedPartition(issued.lease(), Instant.now(), evidence -> evidence)
                    .publications()).isEqualTo(issued.publications());
            assertThat(references(db, anchor.executionId())).isOne();
            assertThat(jobs.cancelJob(tenant, key.jobId(), "fixture no Worker dispatched", Instant.now())).isTrue();
            owners.ownership("generated-export-coordinator").release(key);
            assertThat(anchors.current(anchor.executionId())).isEmpty();
            assertThat(references(db, anchor.executionId())).isZero();

            rejectClaim(db, owners, table, tenant, "title", column, splits, prepared,
                    "export-ungranted-column", "authorized target column");
            var wrongSplits = splits.stream().map(split -> split.toBuilder().addPartitionValues(
                    org.pangrova.protocol.v2.PartitionValue.newBuilder().setColumnName("tampered")).build()).toList();
            rejectClaim(db, owners, table, tenant, column, column, wrongSplits, prepared,
                    "export-mismatched-canonical-split", "source allocation differs");
            var wrongCatalog = splits.stream().map(split -> split.toBuilder().setCatalog(split.getCatalog().toBuilder()
                    .setCatalogRevision(split.getCatalog().getCatalogRevision() + 1)).build()).toList();
            rejectClaim(db, owners, table, tenant, column, column, wrongCatalog, prepared,
                    "export-wrong-catalog-deployment", "original fixed source hold");
        }
    }

    private static void rejectClaim(DataSource db, CoordinatorGenerationExecutionFixtures owners,
            QualifiedTableName table, String tenant, String authorizedColumn, String outputColumn,
            List<DataSplit> splits, BoundExecutionPlan prepared, String jobId, String expected) throws Exception {
        var key = createConsumer(db, table, tenant, authorizedColumn, outputColumn, splits, prepared, jobId);
        var anchor = owners.takeOwnership(tenant, key.jobId(), "generated-export-coordinator", 7);
        var claim = new PartitionClaim(key, anchor, 0, 0, 0, 7, Duration.ofMinutes(1), Instant.now());
        assertThatThrownBy(() -> ModelAuthorityFixtures.artifacts().stages(db).preparePartition(claim,
                evidence -> evidence)).isInstanceOf(IllegalStateException.class).hasMessageContaining(expected);
        assertThat(references(db, anchor.executionId())).isZero();
        assertThat(ModelAuthorityFixtures.artifacts().builds(db).findJob(tenant, jobId).orElseThrow().state())
                .isEqualTo(GenerationJobState.QUEUED);
        assertThat(ModelAuthorityFixtures.artifacts().builds(db).cancelJob(
                tenant, key.jobId(), "fixture no Worker dispatched", Instant.now())).isTrue();
        owners.ownership("generated-export-coordinator").release(key);
    }

    private static GenerationJobKey createConsumer(DataSource db, QualifiedTableName table, String tenant,
            String authorizedColumn, String outputColumn, List<DataSplit> splits, BoundExecutionPlan prepared,
            String jobId) {
        var format = BuiltInCapabilityCatalog.tabularExportFormat();
        var now = Instant.now();
        var source = table.toString();
        String snapshot = splits.get(0).getSourceSnapshot();
        var job = new GenerationJob(tenant, jobId, "fixture/" + jobId, GenerationOutputTypeIds.TABULAR_EXPORT,
                "1", source, snapshot, GenerationExecutionKind.EXPORT,
                GenerationDependencySet.sourceSnapshot(source, snapshot), GenerationEmptyPartitionPolicy.FORBID,
                "s3://warehouse/system/" + jobId, format.getFormatId(), format.getMajorVersion(),
                format.getMinorVersion(), HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()),
                format.getWriterBuildId(), "", jobId, 1, 0, GenerationJobState.QUEUED, 0, now, now, now);
        var template = GenerationStageTemplateCodec.freeze(prepared, List.of());
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                prepared.planBytes(), template, List.of(source), List.of(outputColumn), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.RELATIONAL_EXPORT, List.of(stage), List.of(), List.of());
        var read = new DeferredAuthorizationScope.TablePermission(
                table, Set.of(authorizedColumn), Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                new DeferredAuthorizationScope.PolicySnapshot(Optional.empty(), Map.of(authorizedColumn, Optional.empty())));
        var alter = new DeferredAuthorizationScope.TablePermission(
                table, Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE,
                DeferredAuthorizationScope.PolicySnapshot.empty());
        var scope = new DeferredAuthorizationScope(List.of(read, alter), Optional.empty());
        var dispatch = new GenerationDispatchSpec(jobId, graph, tenant, "alice", scope,
                1024 * 1024, 1, 1024 * 1024, 60000);
        var stored = splits.stream().map(split -> GenerationSplit.of(
                split.getDataObjectId(), split.toByteArray())).toList();
        var page = new GenerationPage(jobId, jobId + ":0", 0, 0, 0,
                GenerationPageKind.RELATIONAL_PARTITION, stored, List.of(), 2);
        ModelAuthorityFixtures.artifacts().builds(db).createJob(job, dispatch, List.of(page));
        return new GenerationJobKey(tenant, jobId);
    }

    private static long references(DataSource db, String executionId) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT COUNT(*) FROM artifact_snapshot_pin_references WHERE execution_id=?")) {
            statement.setString(1, executionId);
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

}
