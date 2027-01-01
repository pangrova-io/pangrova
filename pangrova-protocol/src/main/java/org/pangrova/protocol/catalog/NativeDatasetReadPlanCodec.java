package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.NativeDatasetReadMode;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ObjectRequirement;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import io.substrait.proto.Plan;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Same retained partition identity for authenticated metadata planning and selected hydration. */
public final class NativeDatasetReadPlanCodec {
    public static final long MAX_METADATA_BYTES = 64L * 1024 * 1024;
    private static final int MAX_PROJECTION = 256;
    private static final int MAX_COLUMN_BYTES = 8192;


    private NativeDatasetReadPlanCodec() {}

    /** The Worker receives one accepted manifest only; physical requirements come from the SDK. */
    public static AcceptedSourceSnapshot requireRequest(DatasetPlanPartitionReadRequest request) {
        return requireRequest(request, NativeDatasetReadMode.ORDINARY);
    }

    /** Only the private original OSS Blob manifest planning owner uses this branch. */
    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssBlobRequest(DatasetPlanPartitionReadRequest request) {
        return requireRequest(request, NativeDatasetReadMode.OSS_BLOB);
    }

    /** Validation for independently admitted OSS partition metadata, never a Blob field projection. */
    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssSelectedRequest(DatasetPlanPartitionReadRequest request) {
        return requireRequest(request, NativeDatasetReadMode.OSS_SELECTED);
    }

    private static AcceptedSourceSnapshot requireRequest(
            DatasetPlanPartitionReadRequest request, NativeDatasetReadMode mode) {
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasManifestPartition()
                || !request.getManifestPartition().getProtectedLanceSqlPin().isEmpty() || !request.getManifestPartition().getOrdinaryLanceScalarPin().isEmpty()
                || request.getManifestPartition().hasProtectedLanceScalarRead() || request.getManifestPartition().hasOrdinaryLanceScalarRead() || request.getManifestPartition().hasLanceQualityRead() || !request.getManifestPartition().getLanceQualityPin().isEmpty()
                || request.getDeadlineEpochMs() <= 0 || request.getMetadataBudgetBytes() <= 0
                || request.getMetadataBudgetBytes() > MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Invalid bounded retained partition planning request");
        }
        if ((mode == NativeDatasetReadMode.OSS_SELECTED) != request.hasOriginalOssSelectedOwner()
                || (mode == NativeDatasetReadMode.OSS_BLOB) != request.hasOriginalOssBlobOwner()
                || (mode == NativeDatasetReadMode.OSS_BLOB && !request.hasBlobFieldId())
                || (mode == NativeDatasetReadMode.OSS_SELECTED && (request.hasBlobFieldId()
                        || request.getSecurity().getPrincipal().isBlank()))) {
            throw new IllegalArgumentException("Original OSS metadata requires its exact independent read owner");
        }
        if (mode == NativeDatasetReadMode.OSS_SELECTED) {
            LanceOssSelectedReadQualification.requireOriginalOwner(request.getOriginalOssSelectedOwner());
        }
        if (mode == NativeDatasetReadMode.OSS_BLOB) {
            var owner = request.getOriginalOssBlobOwner();
            if (!owner.getUnknownFields().asMap().isEmpty() || owner.getExecutionId().isBlank()
                    || owner.getControlEpoch() <= 0 || !owner.hasExecutionOwner()
                    || owner.getExecutionOwner().getOwnerId().isBlank()
                    || owner.getExecutionOwner().getOwnerIncarnation().isBlank()
                    || owner.getExecutionOwner().getFencingToken() <= 0 || !owner.hasTarget()) {
                throw new IllegalArgumentException("Original OSS Blob execution owner is incomplete");
            }
            NativeLanceBlobCodec.requireOssTarget(owner.getTarget());
        }
        if (request.hasBlobFieldId()) {
            if (request.getBlobFieldId() < 0 || request.getPhysicalProjectionCount() != 0
                    || request.getMetadataBudgetBytes() > NativeLanceBlobCodec.MAX_METADATA_BYTES
                    || request.getSecurity().getPrincipal().isBlank()) {
                throw new IllegalArgumentException("A retained media field plan requires one bounded field selector");
            }
        } else {
            requireProjection(request.getPhysicalProjectionList());
        }
        var partition = request.getManifestPartition();
        boolean extent = partition.getAcceptedSnapshot().getClosureProfileValue() == 2;
        AcceptedSourceSnapshot source;
        boolean empty;
        if (extent) {
            if (request.hasBlobFieldId() || mode == NativeDatasetReadMode.OSS_BLOB
                    || request.getSecurity().getPrincipal().isBlank()
                    || !partition.getAcceptedSnapshot().getCatalog().equals(request.getCatalog())) {
                throw new IllegalArgumentException(
                        "Original extent scalar planning requires its exact ordinary projection");
            }
            source = NativeLanceExtentPartitionCodec.requireManifest(partition);
            empty = true;
        } else {
            source = SourceSnapshotCodec.decode(partition.getAcceptedSnapshot(), request.getCatalog());
            empty = NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition).objects().isEmpty();
        }
        if (!request.getSecurity().getTenantId().equals(source.tenant())
                || !source.datasetUri().startsWith(mode == NativeDatasetReadMode.ORDINARY ? "s3://" : "oss://")
                || !empty
                || partition.getExactReadReceipts().getPhysicalProjectionCount() != 0
                || source.manifestSize() > request.getMetadataBudgetBytes()) {
            throw new IllegalArgumentException("Read plan requires its exact original manifest-only selection");
        }
        return source;
    }

    /**
     * The Coordinator plans only previously unhydrated ordinary retained partitions.
     * This is a structural selection, not publication, permission, or execution admission.
     */
    public static boolean requiresPartitionReceiptPlanning(DataSplit split) {
        if (!ordinaryPartitionReadShape(split)) {
            return false;
        }
        var partition = split.getFileDetail().getScanPartition();
        // Ordinary local or historical snapshots carry no exact revision scope.
        return !partition.getAcceptedSnapshot().getExactRevisionScopeSha256().isEmpty()
                && !partition.hasExactReadReceipts();
    }

    /** Shared ordinary shape for receipt planning and the final physical projection. */
    private static boolean ordinaryPartitionReadShape(DataSplit split) {
        if (!"lance".equals(split.getConnectorId()) || !split.hasCatalog() || !split.hasFileDetail()
                || split.getPartitionValuesCount() != 0) {
            return false;
        }
        var detail = split.getFileDetail();
        return detail.getFileFormat() == FileFormat.FILE_FORMAT_LANCE && detail.hasScanPartition()
                && detail.getScanPartition().hasAcceptedSnapshot()
                && !detail.hasSchemaEvolution() && !detail.hasSchemaDescriptorRef()
                && detail.getIndexEvalHintsCount() == 0 && detail.getRequiredSubfieldsCount() == 0;
    }

    private static final int MAX_STAGE_RELATIONS = 4096;
    private static final int MAX_STAGE_SOURCES = 256;

    /** One frozen stage-local map of ordinary scan identities and their physical base fields. */
    public static final class PhysicalProjection {
        private final Map<String, ScanProjection> sources;

        private PhysicalProjection(Map<String, ScanProjection> sources) {
            this.sources = Map.copyOf(sources);
        }

        /** Exact file readers and selected partitions share the same original named source allocation. */
        public void requireBoundSource(DataSplit split) {
            var source = sources.get(split.getSourceId());
            if (source == null || !split.hasCatalog()
                    || !source.catalog().equals(split.getCatalog().getCatalogName())) {
                throw new IllegalArgumentException("Retained source differs from its original bound physical scan");
            }
        }

        /** Private retained event stage under the same exact final named ReadRel. */
        public List<String> requireHistorySplit(DataSplit split) {
            requireBoundSource(split);
            if (!split.hasFileDetail() || !split.getFileDetail().hasLanceRealtimeHistory()) {
                throw new IllegalArgumentException("Expected original retained event history read unit");
            }
            return requireHistorySource(split.getSourceId(), split.getCatalog());
        }

        /** Physical columns for the original named source before its immutable stage is sealed. */
        public List<String> requireHistorySource(String sourceId, CatalogExecutionBinding catalog) {
            var source = sources.get(sourceId);
            if (source == null || !source.catalog().equals(catalog.getCatalogName())) {
                throw new IllegalArgumentException("Retained source differs from its original bound physical scan");
            }
            return source.requireColumns();
        }

        /** Verifies the split against its own original final ReadRel, not another scan's output. */
        public List<String> requireSplit(DataSplit split) {
            var source = sources.get(split.getSourceId());
            if (source == null || !ordinaryPartitionReadShape(split)
                    || !source.catalog().equals(split.getCatalog().getCatalogName())) {
                throw new IllegalArgumentException("Exact retained read requires its original ordinary scan");
            }
            return source.requireColumns();
        }
    }

    private record ScanProjection(String catalog, List<String> columns, String unsupported) {
        private static ScanProjection from(String catalog, List<String> fields) {
            try {
                return new ScanProjection(catalog, physicalFields(fields), null);
            } catch (IllegalArgumentException unavailable) {
                // A different connector read may have a different physical column budget.
                // Defer that source-specific decision until a Lance split requires it.
                return new ScanProjection(catalog, List.of(), unavailable.getMessage());
            }
        }

        private List<String> requireColumns() {
            if (unsupported != null) throw new IllegalArgumentException(unsupported);
            return columns;
        }
    }

    /**
     * Derive each Native TableScan's inputs from its own ReadRel, including eligible direct emits.
     * The Worker reconstructs the same bounded map. Repeated occurrences of one table still need
     * an explicit occurrence ID.
     */
    public static PhysicalProjection physicalProjection(Plan plan) {
        return physicalProjection(plan, Map.of());
    }

    private static PhysicalProjection physicalProjection(Plan plan, Map<String, OperatorBinding> generated) {
        SubstraitProtocolVersion.validate(plan);
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
            throw new IllegalArgumentException("Exact retained read requires a single final plan root");
        }
        Map<String, ScanProjection> sources = new HashMap<>();
        var pending = new ArrayDeque<Rel>();
        pending.push(plan.getRelations(0).getRoot().getInput());
        int visited = 0;
        while (!pending.isEmpty()) {
            if (++visited > MAX_STAGE_RELATIONS) {
                throw new IllegalArgumentException("Retained read stage exceeds its relation bound");
            }
            var relation = pending.pop();
            if (relation.hasRead()) {
                addRead(sources, relation.getRead());
                continue;
            }
            var inputs = relation.hasExtensionSingle() && !generated.isEmpty()
                    ? generatedInput(relation, generated) : ordinaryInputs(relation);
            if (inputs.size() > MAX_STAGE_RELATIONS - visited - pending.size()) {
                throw new IllegalArgumentException("Retained read stage exceeds its pending input bound");
            }
            inputs.forEach(pending::push);
        }
        if (!generated.isEmpty() || sources.isEmpty()) {
            throw new IllegalArgumentException("Retained read requires its complete bound physical scan");
        }
        return new PhysicalProjection(sources);
    }

    /**
     * Describes the exact source projection of the current ordered export sink, not its output columns.
     * This is a preparation contract only: the independent Native export-reader qualification is unchanged.
     */
    public static PhysicalProjection physicalExportProjection(Plan plan, List<OperatorBinding> bindings) {
        SubstraitProtocolVersion.validate(plan);
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
            throw new IllegalArgumentException("Exact retained export requires one bound terminal sink");
        }
        var root = plan.getRelations(0).getRoot();
        if (!root.getInput().hasExtensionSingle()) {
            throw new IllegalArgumentException("Exact retained export requires the original tabular sink");
        }
        var sink = root.getInput().getExtensionSingle();
        var outputs = bindings.stream().filter(OperatorBinding::hasOutputArtifact).toList();
        if (outputs.size() != 1) {
            throw new IllegalArgumentException("Exact retained export requires one bound terminal sink");
        }
        var binding = outputs.get(0);
        var generated = new HashMap<String, OperatorBinding>();
        boolean typed = binding.getCapability().equals(BuiltInCapabilityCatalog.tabularExportTypedVectorPlanRef());
        for (var candidate : bindings) {
            if (candidate.equals(binding)) continue;
            if (!typed || !candidate.getCapability().equals(
                    BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef())
                    || candidate.getPlanNodeId().isBlank() || candidate.getPlanNodeId().equals(binding.getPlanNodeId())
                    || candidate.hasModel() || candidate.hasOutputArtifact() || candidate.getArtifactsCount() != 1
                    || candidate.getResources().getObjectStoreWriteBytes() != 0
                    || !"GENERATED_COLUMN_VALUES".equals(candidate.getArtifacts(0).getArtifactType())
                    || !candidate.getArtifacts(0).getFormat().equals(
                            BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                    || !candidate.getArtifacts(0).getRowLocator().equals(
                            BuiltInCapabilityCatalog.physicalRowLocatorContract())
                    || generated.putIfAbsent(candidate.getPlanNodeId(), candidate) != null) {
                throw new IllegalArgumentException("Exact retained typed export has an unrelated generated input");
            }
        }
        try {
            var detail = sink.getDetail().unpack(RelationDetailEnvelope.class);
            requireExportSink(detail, binding);
            // The actual stage bytes and sink remain immutable. Only the projection walk
            // traverses its input, with the original relation kinds and source bounds.
            var input = plan.getRelations(0).toBuilder().setRoot(root.toBuilder().setInput(sink.getInput()));
            return physicalProjection(plan.toBuilder().setRelations(0, input).build(), generated);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed retained export sink", malformed);
        }
    }

    // Generation leases start at attempt zero. Control epochs and fencing tokens start at one.
    /** Exact terminal retained export, separate from the ordinary READ and intermediate compute cohorts. */
    public static PhysicalProjection terminalExportProjection(TaskRequest request) {
        var attempt = request.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (request.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_EXPORT || !request.hasAttempt()
                || !attempt.hasExecutionOwner() || owner.getOwnerId().isBlank()
                || owner.getOwnerIncarnation().isBlank() || owner.getFencingToken() <= 0
                || attempt.getControlEpoch() <= 0 || attempt.getAttemptId() < 0 || attempt.getFencingToken() <= 0
                || request.getDeadlineEpochMs() <= 0 || request.getResourceGrant().getObjectStoreReadBytes() <= 0
                || request.getResourceGrant().getNativeMemoryBytes() <= 0
                || request.getExecutionOptions().getDirectResultOutput()) {
            throw new IllegalArgumentException("Retained export requires the original bounded durable output task");
        }
        try {
            return physicalExportProjection(org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(
                    request.getSubstraitPlan()), request.getOperatorBindingsList());
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Retained terminal export plan is malformed", malformed);
        }
    }

    /** Existing durable Shuffle producer; no ordinary READ task gains an additional grant. */
    public static PhysicalProjection computeExportProjection(TaskRequest request) {
        var attempt = request.getAttempt();
        var owner = attempt.getExecutionOwner();
        var shuffle = request.getExecutionOptions().getShuffle();
        if (request.getTaskKind() != TaskKind.TASK_KIND_SHUFFLE_WRITE || !request.hasAttempt()
                || !attempt.hasExecutionOwner() || owner.getOwnerId().isBlank()
                || owner.getOwnerIncarnation().isBlank() || owner.getFencingToken() <= 0
                || attempt.getControlEpoch() <= 0 || attempt.getAttemptId() < 0 || attempt.getFencingToken() <= 0
                || request.getDeadlineEpochMs() <= 0 || request.getResourceGrant().getObjectStoreReadBytes() <= 0
                || request.getResourceGrant().getNativeMemoryBytes() <= 0
                || request.getResourceGrant().getObjectStoreWriteBytes() != 0
                || request.getOperatorBindingsCount() != 0 || request.getExecutionOptions().getDirectResultOutput()
                || request.getExecutionOptions().hasWrite() || !shuffle.hasExecutionBinding()
                || shuffle.getPartitionCount() <= 0) {
            throw new IllegalArgumentException("Retained compute requires the original bounded durable Shuffle task");
        }
        try {
            return physicalProjection(org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(
                    request.getSubstraitPlan()));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Retained compute plan is malformed", malformed);
        }
    }

    /** Separate retained task shapes; ordinary READ continues through its original reader. */
    public static PhysicalProjection retainedExportProjection(TaskRequest request) {
        return switch (request.getTaskKind()) {
            case TASK_KIND_BACKGROUND_EXPORT -> terminalExportProjection(request);
            case TASK_KIND_SHUFFLE_WRITE -> computeExportProjection(request);
            default -> throw new IllegalArgumentException("Unsupported retained durable task kind");
        };
    }

    /** Counts the originally admitted exact receipt closure without increasing its existing I/O grant. */
    public static void requireRetainedReadBudget(TaskRequest request, PhysicalProjection projection) {
        long bytes = 0;
        for (var split : request.getSplitsList()) {
            if (ExactSourceReadContract.requiresExactFileReader(split)) {
                projection.requireBoundSource(split);
                bytes = Math.addExact(bytes, ExactSourceReadContract.require(split).sizeBytes());
                continue;
            }
            if (!split.hasFileDetail() || !split.getFileDetail().hasScanPartition()) {
                throw new IllegalArgumentException(
                        "Retained source lacks its exact original physical receipt");
            }
            var partition = split.getFileDetail().getScanPartition();
            if (!partition.hasExactReadReceipts()) {
                throw new IllegalArgumentException("Retained export lacks its complete original receipt cohort");
            }
            var selection = NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
            if (!projection.requireSplit(split).equals(partition.getExactReadReceipts().getPhysicalProjectionList())) {
                throw new IllegalArgumentException("Retained export receipt differs from its exact source projection");
            }
            bytes = Math.addExact(bytes, selection.manifest().revision().sizeBytes());
            for (var object : selection.objects()) {
                bytes = Math.addExact(bytes, object.revision().sizeBytes());
            }
        }
        long available = request.getResourceGrant().getObjectStoreReadBytes();
        if (request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                && request.getOperatorBindingsList().stream().anyMatch(binding ->
                        binding.getOutputArtifact().getTabularOutputLogicalTypesCount() != 0)) {
            for (var binding : request.getOperatorBindingsList()) {
                available = Math.subtractExact(available, binding.getResources().getObjectStoreReadBytes());
            }
        }
        if (bytes <= 0 || bytes > available) {
            throw new IllegalArgumentException("Retained export exceeds its original bounded exact-read grant");
        }
    }

    private static void requireExportSink(RelationDetailEnvelope detail, OperatorBinding binding) {
        var build = detail.getArtifactBuild();
        var capability = binding.getCapability();
        org.pangrova.protocol.type.TabularVectorSchemaContract.requireSinkRole(binding);
        if (!capability.equals(BuiltInCapabilityCatalog.tabularExportPlanRef())
                && !capability.equals(BuiltInCapabilityCatalog.tabularExportTypedVectorPlanRef())) {
            throw new IllegalArgumentException("Exact retained export has an unsupported terminal role");
        }
        var output = binding.getOutputArtifact();
        if (detail.getSchemaVersion() != 1 || !detail.hasArtifactBuild()
                || !build.getPlanNodeId().equals(binding.getPlanNodeId())
                || !build.getInvocation().getCapability().equals(capability)
                || !binding.hasOutputArtifact()
                || !output.hasTabularOutputSchema()
                || !output.getFormat().equals(BuiltInCapabilityCatalog.tabularExportFormat())
                || output.getExecutionKind() != ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT
                || output.getWorkKind() != ArtifactWorkKind.ARTIFACT_WORK_KIND_RELATIONAL_PARTITION) {
            throw new IllegalArgumentException("Exact retained export differs from its original bound tabular sink");
        }
    }

    private static void addRead(Map<String, ScanProjection> sources, ReadRel read) {
        if (read.hasVirtualTable() && read.hasBaseSchema()) return; // Values have no provider split.
        var names = read.getNamedTable().getNamesList();
        if (!read.hasNamedTable() || names.size() != 3 || !read.hasBaseSchema()
                || names.stream().anyMatch(name -> name.isBlank() || name.contains("."))) {
            throw new IllegalArgumentException("Final ReadRel requires an unambiguous physical source");
        }
        var fields = physicalReadFields(read);
        if (sources.size() >= MAX_STAGE_SOURCES || sources.putIfAbsent(String.join(".", names),
                ScanProjection.from(names.get(0), fields)) != null) {
            throw new IllegalArgumentException("Exact retained read requires distinct bounded scan identities");
        }
    }

    static List<String> physicalReadFields(ReadRel read) {
        var names = read.getNamedTable().getNamesList();
        var fields = SubstraitRelationLayout.topLevelNames(read.getBaseSchema());
        // Only a distinct emit on the ReadRel itself can prune the actual scan. A parent
        // Project or a filter still needs the original inputs. Match the Velox read lowering.
        // Retain system columns and the physical position carrier of an identity-bound read.
        if (read.getBaseSchema().getNamesList().stream().noneMatch(name -> name.startsWith("$pangrova$"))
                && !names.get(2).contains("$") && read.getCommon().hasEmit() && !read.hasFilter()
                && !read.hasBestEffortFilter() && !read.hasProjection() && !read.hasAdvancedExtension()) {
            var ordinals = SubstraitRelationLayout.outputMapping(read.getCommon(), fields.size());
            if (!ordinals.isEmpty() && ordinals.size() < fields.size()
                    && new HashSet<>(ordinals).size() == ordinals.size()) {
                fields = ordinals.stream().map(fields::get).toList();
            }
        }
        return fields;
    }

    private static List<String> physicalFields(List<String> fields) {
        if (new HashSet<>(fields).size() != fields.size()) {
            throw new IllegalArgumentException("Final ReadRel repeats a physical source field");
        }
        var physical = new ArrayList<String>();
        boolean rowPosition = fields.contains("$pangrova$row_position");
        for (String name : fields) {
            switch (name) {
                case "$pangrova$row_position", "$pangrova$source_id",
                        "$pangrova$source_snapshot", "$pangrova$source_object_id" -> { }
                case "$pangrova$retrieval_score" ->
                        throw new IllegalArgumentException("Retrieval overlays require their own read qualification");
                default -> physical.add(name);
            }
        }
        // Source identities are constants; if no value column is requested,
        // the SDK's actual visible physical row position is the bounded carrier.
        if (rowPosition || physical.isEmpty()) physical.add("$pangrova$row_position");
        requireProjection(physical);
        return List.copyOf(physical);
    }

    private static List<Rel> generatedInput(Rel relation, Map<String, OperatorBinding> generated) {
        try {
            var extension = relation.getExtensionSingle();
            var detail = extension.getDetail().unpack(RelationDetailEnvelope.class);
            var function = detail.getTableFunction();
            var binding = generated.remove(function.getPlanNodeId());
            if (detail.getSchemaVersion() != 1 || !detail.hasTableFunction() || binding == null
                    || !function.getInvocation().getCapability().equals(binding.getCapability())
                    || extension.getCommon().hasEmit()
                    || !function.getInvocation().getArgumentsList().stream()
                            .map(argument -> argument.getName()).toList()
                            .equals(List.of("source_object_id", "row_position"))) {
                throw new IllegalArgumentException("Exact retained typed export has an unbound generated input");
            }
            var fields = SubstraitRelationLayout.topLevelNames(function.getOutputSchema());
            for (int i = 0; i < 2; i++) {
                var name = i == 0 ? "$pangrova$source_object_id" : "$pangrova$row_position";
                int ordinal = fields.indexOf(name);
                if (ordinal < 0 || fields.lastIndexOf(name) != ordinal
                        || !function.getInvocation().getArguments(i).getExpression()
                                .equals(SubstraitRelationLayout.rootFieldReference(ordinal))) {
                    throw new IllegalArgumentException("Generated input differs from its original physical locators");
                }
            }
            return List.of(extension.getInput());
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed retained generated input", malformed);
        }
    }

    private static List<Rel> ordinaryInputs(Rel relation) {
        return switch (relation.getRelTypeCase()) {
            case FILTER -> List.of(relation.getFilter().getInput());
            case PROJECT -> List.of(relation.getProject().getInput());
            case FETCH -> List.of(relation.getFetch().getInput());
            case SORT -> List.of(relation.getSort().getInput());
            case EXCHANGE -> List.of(relation.getExchange().getInput());
            case AGGREGATE -> List.of(relation.getAggregate().getInput());
            case WINDOW -> List.of(relation.getWindow().getInput());
            case EXPAND -> List.of(relation.getExpand().getInput());
            case TOP_N -> List.of(relation.getTopN().getInput());
            case JOIN -> List.of(relation.getJoin().getLeft(), relation.getJoin().getRight());
            case HASH_JOIN -> List.of(relation.getHashJoin().getLeft(), relation.getHashJoin().getRight());
            case MERGE_JOIN -> List.of(relation.getMergeJoin().getLeft(), relation.getMergeJoin().getRight());
            case NESTED_LOOP_JOIN -> List.of(relation.getNestedLoopJoin().getLeft(),
                    relation.getNestedLoopJoin().getRight());
            case CROSS -> List.of(relation.getCross().getLeft(), relation.getCross().getRight());
            case SET -> relation.getSet().getInputsList();
            case EXTENSION_LEAF -> exchangeInput(relation);
            default -> throw new IllegalArgumentException("Retained read requires an ordinary read stage");
        };
    }

    private static List<Rel> exchangeInput(Rel relation) {
        var detail = relation.getExtensionLeaf().getDetail();
        try {
            if (detail.is(org.pangrova.protocol.v2.RelationDetailEnvelope.class)
                    && detail.unpack(org.pangrova.protocol.v2.RelationDetailEnvelope.class).hasExchangeInput()) {
                return List.of(); // Upstream already materialized its own independently admitted reads.
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed retained read exchange input", failure);
        }
        throw new IllegalArgumentException("Other extension operators require their own read qualification");
    }

    /** Existing common physical projection bounds, used by metadata and dispatch. */
    public static void requireProjection(List<String> columns) {
        if (columns.isEmpty() || columns.size() > MAX_PROJECTION) {
            throw new IllegalArgumentException("Read plan requires a bounded physical projection");
        }
        var unique = new HashSet<String>();
        int bytes = 0;
        for (var column : columns) {
            int length = column.getBytes(StandardCharsets.UTF_8).length;
            if (length == 0 || length > MAX_COLUMN_BYTES || !unique.add(column)) {
                throw new IllegalArgumentException("Invalid read plan physical column");
            }
            bytes = Math.addExact(bytes, length);
            if (bytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES) {
                throw new IllegalArgumentException("Read plan projection exceeds its byte bound");
            }
        }
    }

    /** Decode actual SDK-selected requirements without constructing original provider receipts. */
    public static Requirements decode(DatasetPlanPartitionReadRequest request, RuntimeCommandResponse response) {
        if (request.hasBlobFieldId()) throw new IllegalArgumentException("Expected an ordinary partition projection");
        var source = requireRequest(request);
        var result = joinedResult(request, response);
        if (result.hasBlobField()) throw new IllegalArgumentException("Unexpected media requirements in ordinary scan");
        return requirements(source, result);
    }

    /** Confirm the returned official requirements preserve the exact owned OSS partition and projection. */
    @org.pangrova.common.api.annotation.Internal
    public static Requirements decodeQualifiedOssSelected(DatasetPlanPartitionReadRequest request,
            RuntimeCommandResponse response) {
        var source = requireQualifiedOssSelectedRequest(request);
        var result = joinedResult(request, response);
        if (result.hasBlobField()) throw new IllegalArgumentException("Unexpected Blob field in selected partition");
        return requirements(source, result);
    }

    /** The joined semantic identity and carrier set belong to this one frozen manifest and field. */
    public static final class BlobFieldAdmission {
        private final ScanPartitionDetail manifest;
        private final Requirements requirements;
        private final int fieldId;
        private final Checksum schema;

        private BlobFieldAdmission(
                ScanPartitionDetail manifest, Requirements requirements, int fieldId, Checksum schema) {
            this.manifest = manifest;
            this.requirements = requirements;
            this.fieldId = fieldId;
            this.schema = schema;
        }

        ScanPartitionDetail manifest() { return manifest; }

        Requirements requirements() { return requirements; }

        int fieldId() { return fieldId; }

        Checksum schema() { return schema; }
    }

    /** Only an authenticated SDK observation of the original exact manifest can issue this host-side admission. */
    public static BlobFieldAdmission decodeBlobField(DatasetPlanPartitionReadRequest request,
            RuntimeCommandResponse response) {
        return decodeBlobField(request, response, false);
    }

    /** Only the actual independent OSS SDK observation supplies this original field admission. */
    @org.pangrova.common.api.annotation.Internal
    public static BlobFieldAdmission decodeQualifiedOssBlobField(DatasetPlanPartitionReadRequest request,
            RuntimeCommandResponse response) {
        return decodeBlobField(request, response, true);
    }

    private static BlobFieldAdmission decodeBlobField(DatasetPlanPartitionReadRequest request,
            RuntimeCommandResponse response, boolean qualifiedOss) {
        if (!request.hasBlobFieldId()) throw new IllegalArgumentException("Expected a retained media field selector");
        var mode = qualifiedOss ? NativeDatasetReadMode.OSS_BLOB : NativeDatasetReadMode.ORDINARY;
        var source = requireRequest(request, mode);
        var result = joinedResult(request, response);
        var field = result.getBlobField();
        if (!result.hasBlobField() || !field.getUnknownFields().asMap().isEmpty() || !field.hasFieldId()
                || field.getFieldId() != request.getBlobFieldId()
                || result.getObjectsCount() < 1 || result.getObjectsCount() > 3) {
            throw new IllegalArgumentException("Native media dependencies differ from the selected historical field");
        }
        NativeDatasetReadReceiptCodec.digest(field.getSemanticSchemaV3Sha256());
        return new BlobFieldAdmission(request.getManifestPartition(), requirements(source, result),
                field.getFieldId(), field.getSemanticSchemaV3Sha256());
    }

    private static DatasetPlanPartitionReadResult joinedResult(DatasetPlanPartitionReadRequest request,
            RuntimeCommandResponse response) {
        try {
            if (!response.getSuccess()) {
                throw new IllegalArgumentException("Native read planning did not succeed");
            }
            var result = response.getPayload().unpack(DatasetPlanPartitionReadResult.class);
            if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined()
                    || !result.getManifestPartition().equals(request.getManifestPartition())
                    || !result.getPhysicalProjectionList().equals(request.getPhysicalProjectionList())
                    || result.getObjectsCount() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
                throw new IllegalArgumentException("Native requirements differ from the original read plan");
            }
            return result;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed Native partition requirements", malformed);
        }
    }

    /** Freeze the actual SDK-echoed projection only after original receipt hydration. */
    public static ScanPartitionDetail freezeProjection(ScanPartitionDetail selected, List<String> columns) {
        NativeDatasetReadReceiptCodec.decodeOriginalSelection(selected);
        requireProjection(columns);
        if (selected.getExactReadReceipts().getPhysicalProjectionCount() != 0) {
            throw new IllegalArgumentException("A selected receipt already has a frozen projection");
        }
        return selected.toBuilder().setExactReadReceipts(selected.getExactReadReceipts().toBuilder()
                .addAllPhysicalProjection(columns)).build();
    }

    /** The second original-authority read must preserve the exact manifest and complete original seal. */
    public static void requireSameCompleteSeal(ScanPartitionDetail manifestOnly, ScanPartitionDetail selected) {
        var before = manifestOnly.getExactReadReceipts();
        var after = selected.getExactReadReceipts();
        if (!manifestOnly.getAcceptedSnapshot().equals(selected.getAcceptedSnapshot())
                || !before.getManifest().equals(after.getManifest())
                || before.getCompleteDataObjects() != after.getCompleteDataObjects()
                || !before.getCompleteMembershipSha256().equals(after.getCompleteMembershipSha256())) {
            throw new IllegalArgumentException("Original source seal changed during read planning");
        }
    }

    private static Requirements requirements(AcceptedSourceSnapshot source, DatasetPlanPartitionReadResult result) {
        var objects = new ArrayList<ObjectRequirement>(result.getObjectsCount());
        String previous = null;
        for (var member : result.getObjectsList()) {
            String path = member.getRelativePath();
            if (!member.getUnknownFields().asMap().isEmpty() || (previous != null && previous.compareTo(path) >= 0)
                    || (member.hasExpectedSizeBytes() && member.getExpectedSizeBytes() < 0)
                    || path.equals(source.manifestRelativePath())) {
                throw new IllegalArgumentException("Native selected requirements repeat or differ from their plan");
            }
            long expectedSize = member.hasExpectedSizeBytes() ? member.getExpectedSizeBytes() : -1;
            objects.add(new ObjectRequirement(path, expectedSize));
            previous = path;
        }
        var partition = result.getManifestPartition();
        return new Requirements(SourceRetentionIdentity.from(source), partition.getPartitionId(),
                partition.getPhysicalRows(), objects);
    }
}
