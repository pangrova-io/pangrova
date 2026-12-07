package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ObjectRequirement;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import io.substrait.proto.Plan;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Same retained partition identity for authenticated metadata planning and selected hydration. */
public final class NativeDatasetReadPlanCodec {
    public static final long MAX_METADATA_BYTES = 64L * 1024 * 1024;
    private static final int MAX_PROJECTION = 256;
    private static final int MAX_COLUMN_BYTES = 8192;

    private NativeDatasetReadPlanCodec() {}

    /** The Worker receives one accepted manifest only; physical requirements come from the SDK. */
    public static AcceptedSourceSnapshot requireRequest(DatasetPlanPartitionReadRequest request) {
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasManifestPartition()
                || request.getDeadlineEpochMs() <= 0 || request.getMetadataBudgetBytes() <= 0
                || request.getMetadataBudgetBytes() > MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Invalid bounded retained partition planning request");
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
        var source = SourceSnapshotCodec.decode(partition.getAcceptedSnapshot(), request.getCatalog());
        var original = NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
        if (!request.getSecurity().getTenantId().equals(source.tenant())
                || !source.datasetUri().startsWith("s3://") || !original.objects().isEmpty()
                || partition.getExactReadReceipts().getPhysicalProjectionCount() != 0
                || source.manifestSize() > request.getMetadataBudgetBytes()) {
            throw new IllegalArgumentException("Read plan requires its exact original manifest-only selection");
        }
        return source;
    }

    /** One frozen ordinary scan identity and exact physical projection. The
     * stage and Worker parse their final plan once, then recheck every split
     * against that same immutable projection rather than walking it per split. */
    public static final class PhysicalProjection {
        private final String catalog;
        private final String sourceId;
        private final List<String> columns;

        private PhysicalProjection(String catalog, String sourceId, List<String> columns) {
            this.catalog = catalog;
            this.sourceId = sourceId;
            this.columns = List.copyOf(columns);
        }

        /** Verifies that this immutable split belongs to the original final ReadRel. */
        public List<String> requireSplit(DataSplit split) {
            var detail = split.getFileDetail();
            if (!"lance".equals(split.getConnectorId()) || !split.hasCatalog()
                    || !split.hasFileDetail() || detail.getFileFormat() != FileFormat.FILE_FORMAT_LANCE
                    || !detail.hasScanPartition() || !detail.getScanPartition().hasAcceptedSnapshot()
                    || detail.hasSchemaEvolution() || detail.hasSchemaDescriptorRef()
                    || detail.getIndexEvalHintsCount() != 0 || detail.getRequiredSubfieldsCount() != 0
                    || split.getPartitionValuesCount() != 0
                    || !catalog.equals(split.getCatalog().getCatalogName())
                    || !sourceId.equals(split.getSourceId())) {
                throw new IllegalArgumentException("Exact retained read requires its original ordinary scan");
            }
            return columns;
        }
    }

    /** The Native TableScan reads the complete ReadRel base schema before
     * Filter/Project, not root SQL outputs or flattened DFS field labels. */
    public static PhysicalProjection physicalProjection(Plan plan) {
        SubstraitProtocolVersion.validate(plan);
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
            throw new IllegalArgumentException("Exact retained read requires a single final plan root");
        }
        ReadRel read = ordinaryRead(plan.getRelations(0).getRoot().getInput());
        var names = read.getNamedTable().getNamesList();
        if (!read.hasNamedTable() || names.size() != 3 || !read.hasBaseSchema()
                || names.stream().anyMatch(name -> name.isBlank() || name.contains("."))) {
            throw new IllegalArgumentException("Final ReadRel requires an unambiguous physical source");
        }
        var fields = SubstraitRelationLayout.topLevelNames(read.getBaseSchema());
        if (new HashSet<>(fields).size() != fields.size()) {
            throw new IllegalArgumentException("Final ReadRel repeats a physical source field");
        }
        var physical = new ArrayList<String>();
        boolean rowPosition = false;
        for (String name : fields) {
            switch (name) {
                case "$pangrova$row_position" -> rowPosition = true;
                case "$pangrova$source_id", "$pangrova$source_snapshot", "$pangrova$source_object_id" -> { }
                case "$pangrova$retrieval_score" ->
                        throw new IllegalArgumentException("Retrieval overlays require their own read qualification");
                default -> physical.add(name);
            }
        }
        // Source identities are constants; if no value column is requested,
        // the SDK's actual visible physical row position is the bounded carrier.
        if (rowPosition || physical.isEmpty()) physical.add("$pangrova$row_position");
        requireProjection(physical);
        return new PhysicalProjection(names.get(0), String.join(".", names), physical);
    }

    private static ReadRel ordinaryRead(Rel root) {
        Rel relation = root;
        for (int depth = 0; depth < 1024; depth++) {
            if (relation.hasRead()) return relation.getRead();
            relation = switch (relation.getRelTypeCase()) {
                case FILTER -> relation.getFilter().getInput();
                case PROJECT -> relation.getProject().getInput();
                case FETCH -> relation.getFetch().getInput();
                case SORT -> relation.getSort().getInput();
                case EXCHANGE -> relation.getExchange().getInput();
                default -> throw new IllegalArgumentException("Retained read requires one ordinary relation chain");
            };
        }
        throw new IllegalArgumentException("Retained read relation chain exceeds its bound");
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
        if (!request.hasBlobFieldId()) throw new IllegalArgumentException("Expected a retained media field selector");
        var source = requireRequest(request);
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
