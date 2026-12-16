package org.pangrova.coordinator.indexing.read;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.AdvancedExtension;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.Type;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.CompiledStagePlan;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.analysis.StagePlanAccess;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.api.fragment.StageCoordinates;
import org.pangrova.planner.api.result.ResultColumnModel;
import org.pangrova.planner.enums.StagePlanMode;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.LanceOfficialIndexReadIntent;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Adds ranked semantics to a protected exact read, never to caller-supplied execution bytes. */
@Internal
public final class OfficialRankedReadPlan {
    private OfficialRankedReadPlan() {}

    /** Binds only a complete, single-source protected projection. Read-pin and Worker admission remain separate. */
    public static Plan bind(AuthorizedRelation relation, AcceptedSourceSnapshot accepted,
            LanceOfficialIndexReadIntent intent) {
        if (!relation.splitIndependent() || relation.sources().size() != 1
                || relation.stageGraph().stages().size() != 1 || !relation.stageGraph().transfers().isEmpty()
                || !relation.outputNames().equals(intent.getPhysicalProjectionList())) {
            throw invalid();
        }
        var source = relation.sources().get(0);
        var selected = source.readBinding().orElseThrow(OfficialRankedReadPlan::invalid);
        if (!source.qualifiedName().equals(intent.getSourceId())
                || source.relationAuthority().relation().metadataKind().isPresent()
                || selected.snapshotId().orElse(-1) != accepted.version()
                || !source.catalogName().equals(accepted.deployment().catalog())
                || !accepted.datasetUri().startsWith("s3://") || accepted.exactRevisionScopeSha256().isEmpty()) {
            throw invalid();
        }
        var identity = selected.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(selected.handle()::tableIdentity).orElseThrow(OfficialRankedReadPlan::invalid);
        if (!accepted.tableId().equals(identity.formatTableUuid())
                || !accepted.datasetUri().equals(identity.location())
                || !HexFormat.of().formatHex(accepted.schemaSha256()).equals(identity.schemaFingerprint())) {
            throw invalid();
        }
        if (selected.schemaIdentity().filter(declaration -> declaration.fields().stream().noneMatch(field ->
                field.name().equals(intent.getFieldName())
                        && field.fieldId().orElse(-1) == intent.getFieldId())).isPresent()) {
            throw invalid();
        }
        var permissions = relation.requireReadPermissions();
        var scope = permissions.get(0);
        if (!scope.columns().containsAll(intent.getPhysicalProjectionList())
                || scope.observedPolicy().rowFilter().isPresent()
                || scope.observedPolicy().columnMasks().values().stream().anyMatch(java.util.Optional::isPresent)) {
            throw new AuthorizationDeniedException("Official ranked read requires untransformed authorized columns");
        }
        final Plan original;
        try {
            original = SubstraitPlanCodec.parse(relation.planBytes());
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed protected official ranked source", invalid);
        }
        return bindDirect(original, intent);
    }

    /** Carries one protected plan under the current live read owner, never as a durable replay stage. */
    public static LiveStage stage(QuerySession session, AuthorizedRelation relation, AcceptedSourceSnapshot accepted,
            LanceOfficialIndexReadIntent intent, PlanFragment protectedFragment) {
        var owner = session.queryAuthority().orElseThrow();
        if (!session.queryId().equals(owner.queryId()) || owner.isClosed()
                || !session.tenantId().equals(accepted.tenant())) {
            throw invalid();
        }
        return new LiveStage(owner, session.tenantId(), bind(relation, accepted, intent), relation.sources(),
                protectedFragment);
    }

    /** Live serialization is already bound to exact protected source and query, with no alternate SQL plan. */
    @Internal
    public static final class LiveStage implements StagePlanAccess {
        private final ConnectorQueryAuthority queryOwner;
        private final String executionId;
        private final String tenant;
        private final Plan plan;
        private final List<SplitSourceDescriptor> sources;
        private final List<String> output;
        private final List<ResultColumnLogicalType> types;
        private final PlanFragment protectedFragment;

        private LiveStage(ConnectorQueryAuthority queryOwner, String tenant, Plan plan,
                List<SplitSourceDescriptor> sources, PlanFragment protectedFragment) {
            this.queryOwner = queryOwner;
            executionId = queryOwner.queryId();
            this.tenant = tenant;
            this.plan = plan;
            this.sources = List.copyOf(sources);
            this.protectedFragment = java.util.Objects.requireNonNull(protectedFragment);
            output = List.copyOf(plan.getRelations(0).getRoot().getNamesList());
            types = List.copyOf(NativeOfficialIndexReadCodec.resultColumnTypes(plan, List.of()));
        }

        @Override public StagePlanMode mode() { return StagePlanMode.LIVE_QUERY; }
        @Override public Optional<StageCoordinates> frozenCoordinates() {
            return Optional.of(new StageCoordinates(0, 1, "OUTPUT"));
        }
        @Override public List<SplitSourceDescriptor> splitSources() { return sources; }
        @Override public List<String> queryOutputColumns() { return output; }
        @Override public List<String> fieldNames() { return output; }
        @Override public List<ResultColumnModel> resultColumnModels() { return List.of(); }
        @Override public List<ResultColumnLogicalType> resultColumnTypes() { return types; }

        @Override
        public SerializedPlanFragment toSerializedPlan(SqlCompiler compiler, List<String> columnNames) {
            requireOutput(columnNames);
            return new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of());
        }

        @Override
        public PlanFragment requireLiveFragment() {
            return protectedFragment;
        }

        /** Reuses the original connector selection from the protected fragment, never recompiles SQL. */
        public org.pangrova.planner.analysis.PlanSplitSourceExtractor.PreparedSources prepareSources(
                QuerySession session) {
            requireOwner(session);
            var prepared = protectedFragment.prepareSplitSources();
            if (!sources.equals(prepared.descriptors())) throw invalid();
            prepared.requireCurrent();
            return prepared;
        }

        public CompiledStagePlan compile(QuerySession session, List<String> columnNames) {
            requireOwner(session);
            requireOutput(columnNames);
            return new CompiledStagePlan(plan, List.of(), List.of());
        }

        /** Binds only the payload previously compiled for the same live owner. */
        public BoundExecutionPlan bound(QuerySession session, CompiledStagePlan compiled) {
            requireOwner(session);
            if (!plan.equals(compiled.plan()) || !compiled.retrievalTopKHints().isEmpty()
                    || !compiled.aiInvocationHints().isEmpty() || compiled.requiresFullTextResolution()) {
                throw invalid();
            }
            return new BoundExecutionPlan(plan.toByteArray(), List.of(), types);
        }

        private void requireOwner(QuerySession session) {
            var owner = session.queryAuthority().orElseThrow();
            if (owner != queryOwner || owner.isClosed() || !owner.queryId().equals(executionId)
                    || !session.queryId().equals(executionId) || !tenant.equals(session.tenantId())) {
                throw invalid();
            }
        }

        private void requireOutput(List<String> columnNames) {
            if (!output.equals(columnNames)) throw invalid();
        }
    }

    static Plan bindDirect(Plan original, LanceOfficialIndexReadIntent intent) {
        if (original.getRelationsCount() != 1 || !original.getRelations(0).hasRoot()
                || !original.getUnknownFields().asMap().isEmpty() || original.hasAdvancedExtensions()) {
            throw invalid();
        }
        var root = original.getRelations(0).getRoot();
        if (!root.getNamesList().equals(intent.getPhysicalProjectionList())) throw invalid();
        var raw = project(root.getInput());
        var read = raw.read();
        if (!read.hasNamedTable() || !read.hasBaseSchema() || read.hasAdvancedExtension()
                || !read.getUnknownFields().asMap().isEmpty() || read.hasFilter()
                || read.hasBestEffortFilter() || read.hasProjection() || read.getCommon().hasEmit()) {
            throw invalid();
        }
        NamedStruct projected = raw.ordinals().isEmpty() ? read.getBaseSchema()
                : SubstraitRelationLayout.projectSchema(read.getBaseSchema(), raw.ordinals());
        if (!SubstraitRelationLayout.topLevelNames(projected).equals(intent.getPhysicalProjectionList())) {
            throw invalid();
        }
        var score = NativeOfficialIndexReadCodec.scoreColumn(intent.getSpec());
        var output = projected.toBuilder().addNames(score).setStruct(projected.getStruct().toBuilder()
                .addTypes(Type.newBuilder().setFp32(Type.FP32.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED))));
        var ranked = Rel.newBuilder().setRead(read.toBuilder().setBaseSchema(output)
                .setAdvancedExtension(AdvancedExtension.newBuilder().setEnhancement(Any.pack(intent))));
        var bound = original.toBuilder().setRelations(0, original.getRelations(0).toBuilder().setRoot(
                root.toBuilder().setInput(ranked).addNames(score))).build();
        NativeOfficialIndexReadCodec.inspect(bound);
        return bound;
    }

    private static Projection project(Rel original) {
        if (original.hasRead()) return new Projection(original.getRead(), List.of());
        var projection = original.getProject();
        if (!original.hasProject() || !projection.getInput().hasRead() || projection.getExpressionsCount() != 0
                || projection.hasAdvancedExtension() || !projection.getUnknownFields().asMap().isEmpty()
                || !projection.getCommon().hasEmit()) {
            throw invalid();
        }
        var read = projection.getInput().getRead();
        var ordinals = projection.getCommon().getEmit().getOutputMappingList();
        int count = read.getBaseSchema().getStruct().getTypesCount();
        Set<Integer> distinct = new HashSet<>(ordinals);
        if (ordinals.isEmpty() || distinct.size() != ordinals.size()
                || ordinals.stream().anyMatch(ordinal -> ordinal < 0 || ordinal >= count)) {
            throw invalid();
        }
        return new Projection(read, ordinals);
    }

    private record Projection(ReadRel read, List<Integer> ordinals) {}

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Official ranked read differs from its original protected projection");
    }
}
