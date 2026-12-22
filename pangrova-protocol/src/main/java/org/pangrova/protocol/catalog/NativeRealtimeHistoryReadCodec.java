package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveRequest;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveResult;
import org.pangrova.protocol.v2.LanceRealtimeHistoryPhysicalMember;
import org.pangrova.protocol.v2.LanceRealtimeHistoryReadSelection;
import org.pangrova.protocol.v2.LanceRealtimeHistoryStageSelection;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import java.net.URI;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Original immutable event stage and official physical history closure.
 * These codecs neither discover a provider, acquire a pin, nor grant read admission. */
@Internal
public final class NativeRealtimeHistoryReadCodec {
    public static final int MAX_MEMBERS = 254;
    public static final int MAX_STEPS = 4;
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    public static final long MAX_DECODED_BYTES = 64L * 1024 * 1024;
    public static final long MAX_READ_BYTES = 256L * 1024 * 1024;
    private static final HexFormat HEX = HexFormat.of();

    private NativeRealtimeHistoryReadCodec() {}

    /** Exact shape from the original committed history page; no current stream lookup. */
    public static LanceRealtimeHistoryStageSelection stage(RealtimeEventHistoryAuthority.Selection selection,
            RealtimeEventHistoryAuthority.Stage stage, CatalogExecutionBinding catalog) {
        var source = selection.base();
        String root = source.datasetUri();
        String rootKey = URI.create(root).getRawPath().substring(1) + "/";
        String key = stage.original().objectKey();
        if (!key.startsWith(rootKey)) throw new IllegalArgumentException("Original event stage escapes its source");
        var original = new CatalogObjectMembership.ExactReceipt(root + "/" + key.substring(rootKey.length()),
                stage.original(), stage.fragmentSha256());
        var wire = LanceRealtimeHistoryStageSelection.newBuilder()
                .setAcceptedBase(SourceSnapshotCodec.encode(source, catalog))
                .setCommitFingerprint(ByteString.copyFrom(HEX.parseHex(selection.commitFingerprint())))
                .setStageSha256(ByteString.copyFrom(HEX.parseHex(stage.stageSha256())))
                .setEventStoreIncarnation(stage.eventStoreIncarnation())
                .setShardId(ByteString.copyFrom(HEX.parseHex(stage.shardId())))
                .setShardVersion(stage.shardVersion()).setWriterEpoch(stage.writerEpoch())
                .setSourceProvider(selection.source().provider()).setSourceIncarnation(selection.source().incarnation())
                .setTopic(stage.topic()).setPartition(stage.partition())
                .setFirstOffset(stage.firstOffset()).setLastOffsetExclusive(stage.lastOffsetExclusive())
                .setRows(stage.rows()).setStagedFragment(NativeDatasetReadReceiptCodec.encodeObject(root, original))
                .build();
        requireStage(wire, catalog);
        return wire;
    }

    /** Validates the exact original partition and staged image of a retained event. */
    public static AcceptedSourceSnapshot requireStage(LanceRealtimeHistoryStageSelection stage,
            CatalogExecutionBinding catalog) {
        requireStageExtent(stage);
        var source = SourceSnapshotCodec.decode(stage.getAcceptedBase(), catalog);
        if ((source.version() != 2 && source.version() != 3) || !source.datasetUri().startsWith("s3://")
                || !Sha256Digests.isSha256Hex(source.exactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Original event history requires its exact qualified S3 base");
        }
        var identity = new CdcSourceIncarnation(stage.getSourceProvider(), stage.getSourceIncarnation());
        var shard = CdcEventIdentity.shardId(identity, stage.getTopic(), stage.getPartition());
        if (!MessageDigest.isEqual(stage.getShardId().toByteArray(),
                HEX.parseHex(shard.toString().replace("-", "")))) {
            throw new IllegalArgumentException("Original history source partition differs from the committed shard");
        }
        var fragment = decode(source, stage.getStagedFragment());
        String relative = stage.getStagedFragment().getRelativePath();
        if (!relative.startsWith("_pangrova/realtime-staging/")
                || !relative.endsWith("/fragment-" + fragment.sha256() + ".arrow")
                || fragment.revision().sizeBytes() <= 0
                || fragment.revision().sizeBytes() > RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES) {
            throw new IllegalArgumentException("Original history fragment differs from its immutable staged image");
        }
        return source;
    }

    private static void requireStageExtent(LanceRealtimeHistoryStageSelection stage) {
        if (!stage.getUnknownFields().asMap().isEmpty() || !stage.hasAcceptedBase()
                || !stage.hasStagedFragment() || stage.getCommitFingerprint().size() != 32
                || stage.getStageSha256().size() != 32 || stage.getShardId().size() != 16
                || stage.getShardVersion() <= 0 || stage.getWriterEpoch() <= 0
                || stage.getEventStoreIncarnation().isBlank()
                || stage.getEventStoreIncarnation().length() > RealtimeEventHistoryAuthority.MAX_STORE_ID_LENGTH
                || stage.getFirstOffset() < 0 || stage.getLastOffsetExclusive() <= stage.getFirstOffset()
                || stage.getRows() <= 0 || stage.getRows() > RealtimeEventHistoryAuthority.MAX_STAGE_ROWS) {
            throw new IllegalArgumentException("Original event history stage is incomplete");
        }
    }

    private static CatalogObjectMembership.Scope scope(AcceptedSourceSnapshot source) {
        return new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
    }

    private static CatalogObjectMembership.ExactReceipt decode(AcceptedSourceSnapshot source,
            LanceReadObjectReceipt receipt) {
        var exact = NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), receipt);
        exact.toMembershipReceipt(scope(source));
        return exact;
    }

    public static LanceReadObjectReceipt manifest(AcceptedSourceSnapshot source,
            CatalogObjectMembership.ExactReceipt original) {
        var wire = NativeDatasetReadReceiptCodec.encodeObject(source.datasetUri(), original);
        requireManifest(source, wire);
        return wire;
    }

    /** Checks the supplied receipt against the catalog-owned accepted base bytes. */
    public static CatalogObjectMembership.ExactReceipt requireManifest(AcceptedSourceSnapshot source,
            LanceReadObjectReceipt receipt) {
        var original = decode(source, receipt);
        if (!receipt.getRelativePath().equals(source.manifestRelativePath())
                || original.revision().sizeBytes() != source.manifestSize()
                || !Sha256Digests.equalSha256(original.sha256(), HEX.formatHex(source.manifestSha256()))) {
            throw new IllegalArgumentException("Retained history manifest differs from its accepted source");
        }
        return original;
    }

    /** Only the actual existing read owner can lend this positive provider observation. */
    public static LanceRealtimeHistoryPhysicalMember member(AcceptedSourceSnapshot source,
            CatalogObjectMembership.ExactReceipt receipt, boolean metadata) {
        var wire = NativeDatasetReadReceiptCodec.encodeObject(source.datasetUri(), receipt);
        decode(source, wire);
        return LanceRealtimeHistoryPhysicalMember.newBuilder()
                .setReceipt(wire).setFormatMetadata(metadata).build();
    }

    private static List<CatalogObjectMembership.ExactReceipt> members(AcceptedSourceSnapshot source,
            LanceRealtimeHistoryStageSelection stage, List<LanceRealtimeHistoryPhysicalMember> wire) {
        if (wire.size() > MAX_MEMBERS) throw new IllegalArgumentException("Retained history roster exceeds its bound");
        var exact = new ArrayList<CatalogObjectMembership.ExactReceipt>(wire.size());
        String previous = "";
        int pathBytes = 0;
        for (var member : wire) {
            if (!member.getUnknownFields().asMap().isEmpty() || !member.hasReceipt()) {
                throw new IllegalArgumentException("Original retained history member lacks its receipt");
            }
            var receipt = member.getReceipt();
            String path = receipt.getRelativePath();
            pathBytes = Math.addExact(pathBytes, path.length());
            if (path.compareTo(previous) <= 0 || path.equals(source.manifestRelativePath())
                    || path.equals(stage.getStagedFragment().getRelativePath())
                    || pathBytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES) {
                throw new IllegalArgumentException("Original retained history roster is not unique and bounded");
            }
            var observed = decode(source, receipt);
            if (observed.revision().sizeBytes() <= 0) {
                throw new IllegalArgumentException("Retained history physical member has no immutable bytes");
            }
            exact.add(observed);
            previous = path;
        }
        return List.copyOf(exact);
    }

    private static String cohort(AcceptedSourceSnapshot source,
            List<CatalogObjectMembership.ExactReceipt> original) {
        var scope = scope(source);
        return CatalogObjectMembership.retained(scope,
                original.stream().map(value -> value.toMembershipReceipt(scope)).iterator()).digest(scope);
    }

    public record ReadSelection(AcceptedSourceSnapshot source, CatalogObjectMembership.ExactReceipt manifest,
            CatalogObjectMembership.ExactReceipt originalStage, List<CatalogObjectMembership.ExactReceipt> members) {
        public ReadSelection {
            members = List.copyOf(members);
        }
    }

    /** Validates the complete frozen history roster and its independent receipt digest. */
    public static ReadSelection requireSelection(LanceRealtimeHistoryReadSelection wire,
            CatalogExecutionBinding catalog) {
        if (!wire.getUnknownFields().asMap().isEmpty() || !wire.hasStage()
                || !wire.hasManifest() || wire.getMembersCount() == 0 || !wire.hasPhysicalCohortSha256()) {
            throw new IllegalArgumentException("Retained history read requires its complete fixed physical cohort");
        }
        var source = requireStage(wire.getStage(), catalog);
        var manifest = requireManifest(source, wire.getManifest());
        var stage = decode(source, wire.getStage().getStagedFragment());
        var original = members(source, wire.getStage(), wire.getMembersList());
        if (source.version() == 3) {
            requireBaseMembers(source.version(), wire.getMembersList(), MAX_METADATA_BYTES - source.manifestSize());
        }
        if (!Sha256Digests.equalSha256(cohort(source, original),
                NativeDatasetReadReceiptCodec.digest(wire.getPhysicalCohortSha256()))) {
            throw new IllegalArgumentException("Retained history read differs from its exact physical membership");
        }
        NativeDatasetReadPlanCodec.requireProjection(wire.getPhysicalProjectionList());
        return new ReadSelection(source, manifest, stage, original);
    }

    /** Validates the current bounded request without creating a storage owner. */
    public static AcceptedSourceSnapshot requireObservation(LanceRealtimeHistoryObserveRequest request,
            boolean workerLocal) {
        requireObservationOwner(request);
        requireObservationBudget(request, workerLocal);
        var stage = request.getStage();
        var source = requireStage(stage, stage.getAcceptedBase().getCatalog());
        var manifest = requireManifest(source, request.getManifest());
        if (!request.getSecurity().getTenantId().equals(source.tenant())
                || request.getMetadataBytes() < manifest.revision().sizeBytes()
                || request.getNativeMemoryBytes() < stage.getStagedFragment().getRevision().getSizeBytes()) {
            throw new IllegalArgumentException("Retained event observation differs from its original grant");
        }
        members(source, stage, request.getObservedMembersList());
        requireBaseMembers(source.version(), request.getObservedMembersList(),
                request.getMetadataBytes() - manifest.revision().sizeBytes());
        return source;
    }

    /** Bind the original transaction and any catalog-sealed base file before resolving shard dependencies. */
    public static List<LanceRealtimeHistoryPhysicalMember> baseMembers(AcceptedSourceSnapshot source,
            RealtimeEventHistoryAuthority.Page page, long metadataBytes) {
        if (!page.base().equals(SourceRetentionIdentity.from(source))) {
            throw new IllegalArgumentException("Retained page belongs to a different source generation");
        }
        var roster = new ArrayList<LanceRealtimeHistoryPhysicalMember>(1 + page.data().size());
        roster.add(member(source, page.transaction(), true));
        for (var file : page.data()) roster.add(member(source, file, false));
        requireBaseMembers(source.version(), roster, metadataBytes - source.manifestSize());
        return List.copyOf(roster);
    }

    static void requireBaseMembers(long version, List<LanceRealtimeHistoryPhysicalMember> roster,
            long remainingMetadata) {
        var transactions = roster.stream()
                .filter(member -> member.getReceipt().getRelativePath().startsWith("_transactions/")).toList();
        if (transactions.size() != 1 || !transactions.get(0).getFormatMetadata()
                || !transactions.get(0).getReceipt().getRelativePath().matches(
                        "_transactions/" + (version - 1)
                            + "-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\.txn")
                || transactions.get(0).getReceipt().getRevision().getSizeBytes()
                        > remainingMetadata) {
            throw new IllegalArgumentException("Original realtime transaction requires its exact catalog receipt");
        }
        var data = roster.stream().filter(item -> item.getReceipt().getRelativePath().startsWith("data/")).toList();
        if (data.size() != (version == 2 ? 0 : 1) || data.stream().anyMatch(member -> member.getFormatMetadata()
                || !member.getReceipt().getRelativePath().matches("data/[^/]+\\.lance"))) {
            throw new IllegalArgumentException("Realtime history lacks its exact accepted base data");
        }
    }

    private static void requireObservationOwner(LanceRealtimeHistoryObserveRequest request) {
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasStage() || !request.hasManifest()
                || !request.hasSecurity() || !request.hasExecutionOwner() || !request.hasTargetWorker()
                || request.getExecutionId().isBlank() || request.getTargetWorkerId().isBlank()
                || request.getSecurity().getPrincipal().isBlank() || request.getControlEpoch() <= 0
                || request.getExecutionOwner().getOwnerId().isBlank()
                || request.getExecutionOwner().getOwnerIncarnation().isBlank()
                || request.getExecutionOwner().getFencingToken() <= 0
                || request.getTargetWorker().getAdmissionDomainId().isBlank()
                || request.getTargetWorker().getIncarnationId().isBlank()) {
            throw new IllegalArgumentException("Retained event observation requires its original query owner");
        }
    }

    private static void requireObservationBudget(LanceRealtimeHistoryObserveRequest request, boolean workerLocal) {
        if (request.getDeadlineEpochMs() <= 0
                || request.getRetentionUntilEpochMs() < request.getDeadlineEpochMs()
                || request.getMetadataBytes() <= 0
                || request.getMetadataBytes() > MAX_METADATA_BYTES || request.getNativeMemoryBytes() <= 0
                || request.getNativeMemoryBytes() > MAX_DECODED_BYTES
                || request.getPhysicalReadBytes() <= 0 || request.getPhysicalReadBytes() > MAX_READ_BYTES
                || (!workerLocal && request.getObservedMembersCount()
                    != request.getStage().getAcceptedBase().getVersion() - 1)) {
            throw new IllegalArgumentException("Retained event observation requires its original bounded query owner");
        }
    }

    /** Verifies each actual joined Native step before its original read owner advances. */
    public static void requireNativeResult(LanceRealtimeHistoryObserveRequest request,
            LanceRealtimeHistoryObserveResult result) {
        var source = requireObservation(request, true);
        if (!result.getUnknownFields().asMap().isEmpty()
                || result.getImmutableRetentionUntilEpochMs() != 0
                || !result.getRequestSha256().equals(ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                || result.getRequestedPhysicalReadBytes() <= 0
                || result.getRequestedPhysicalReadBytes() > request.getPhysicalReadBytes()) {
            throw new IllegalArgumentException(
                    "Retained event observation did not join its original Native read grant");
        }
        if (result.getComplete()) {
            if (!result.getMembersList().equals(request.getObservedMembersList())
                    || result.getMembersCount() == 0 || result.getRequirementsCount() != 0
                    || !result.hasPhysicalCohortSha256()) {
                throw new IllegalArgumentException("Retained event completion differs from its fixed physical roster");
            }
            var original = members(source, request.getStage(), result.getMembersList());
            if (!Sha256Digests.equalSha256(cohort(source, original),
                    NativeDatasetReadReceiptCodec.digest(result.getPhysicalCohortSha256()))) {
                throw new IllegalArgumentException("Retained event completed digest differs from actual receipts");
            }
        } else {
            requireRequirements(request, result);
        }
    }

    private static void requireRequirements(LanceRealtimeHistoryObserveRequest request,
            LanceRealtimeHistoryObserveResult result) {
        if (result.getRequirementsCount() == 0 || result.getMembersCount() != 0
                || result.hasPhysicalCohortSha256()
                || result.getRequirementsCount() + request.getObservedMembersCount() > MAX_MEMBERS) {
            throw new IllegalArgumentException("Invalid bounded official history dependencies");
        }
        String previous = "";
        int bytes = 0;
        for (var required : result.getRequirementsList()) {
            String path = required.getRelativePath();
            AcceptedSourceSnapshot.requireRelativePath(path);
            bytes = Math.addExact(bytes, path.length());
            if (required.hasAlternateRelativePath()) {
                String alternate = required.getAlternateRelativePath();
                AcceptedSourceSnapshot.requireRelativePath(alternate);
                bytes = Math.addExact(bytes, alternate.length());
                if (!required.getFormatMetadata() || alternate.equals(path)) {
                    throw new IllegalArgumentException("Only exact official v1 metadata may have two naming schemes");
                }
            }
            if (!required.getUnknownFields().asMap().isEmpty() || path.compareTo(previous) <= 0
                    || bytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES
                    || (required.hasExpectedBytes() && required.getExpectedBytes() <= 0)) {
                throw new IllegalArgumentException("Original history requirement is not canonical and bounded");
            }
            previous = path;
        }
    }

    /** The complete Native roster is the sole set of exact versions for the independent provider proof. */
    public static List<CatalogObjectMembership.ExactReceipt> completedOriginalObjects(
            LanceRealtimeHistoryObserveRequest step, LanceRealtimeHistoryObserveResult complete) {
        requireNativeResult(step, complete);
        if (!complete.getComplete()) {
            throw new IllegalArgumentException("Retained history has not completed its original physical roster");
        }
        var source = requireObservation(step, true);
        var selected = new ArrayList<CatalogObjectMembership.ExactReceipt>();
        selected.add(requireManifest(source, step.getManifest()));
        selected.add(decode(source, step.getStage().getStagedFragment()));
        selected.addAll(members(source, step.getStage(), complete.getMembersList()));
        return List.copyOf(selected);
    }

    /** Existing manifest proof is not a grant; require the original Dataset or task horizon independently. */
    public static void requireImmutableRetention(LanceRealtimeHistoryReadSelection selection, long horizonEpochMs) {
        if (horizonEpochMs <= 0 || selection.getImmutableRetentionUntilEpochMs() < horizonEpochMs) {
            throw new IllegalArgumentException("Retained event history lacks fixed exact-version retention evidence");
        }
    }

    /** Only the completed independent observation may be frozen by the existing Dataset manifest owner. */
    public static LanceRealtimeHistoryReadSelection freeze(LanceRealtimeHistoryObserveRequest original,
            LanceRealtimeHistoryObserveResult complete, List<String> physicalProjection) {
        requireObservation(original, false);
        if (!complete.getComplete() || !complete.getUnknownFields().asMap().isEmpty()
                || complete.getRequirementsCount() != 0
                || !complete.getMembersList().containsAll(original.getObservedMembersList())
                || complete.getImmutableRetentionUntilEpochMs() < original.getRetentionUntilEpochMs()
                || !complete.getRequestSha256().equals(ProtocolChecksums.sha256(original.toByteArray()).getDigest())
                || complete.getRequestedPhysicalReadBytes() <= 0
                || complete.getRequestedPhysicalReadBytes() > original.getPhysicalReadBytes()) {
            throw new IllegalArgumentException(
                    "Original event history observation has no independently closed receipt");
        }
        var selected = LanceRealtimeHistoryReadSelection.newBuilder().setStage(original.getStage())
                .setManifest(original.getManifest()).addAllMembers(complete.getMembersList())
                .setPhysicalCohortSha256(complete.getPhysicalCohortSha256())
                .addAllPhysicalProjection(physicalProjection)
                .setImmutableRetentionUntilEpochMs(complete.getImmutableRetentionUntilEpochMs()).build();
        requireSelection(selected, original.getStage().getAcceptedBase().getCatalog());
        requireImmutableRetention(selected, original.getRetentionUntilEpochMs());
        return selected;
    }

    /** Builds the immutable physical split from its exact retained stage selection. */
    public static DataSplit split(String sourceId, LanceRealtimeHistoryReadSelection selection,
            CatalogExecutionBinding catalog) {
        var original = requireSelection(selection, catalog);
        String id = original.source().tableId() + ":" + original.source().version() + ":realtime-history:"
                + HEX.formatHex(Sha256Digests.sha256().digest(selection.toByteArray()));
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                .setLanceRealtimeHistory(selection).build();
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("lance", sourceId,
                Long.toString(original.source().version()), id, original.source().datasetUri(), 0, 0,
                Map.of(), detail)).toBuilder().setCatalog(catalog).build();
    }

    /** Exact retained MemWAL generation. No current-shard lookup or new provider access. */
    public record IndexProgress(long baseVersion, String shardScopeSha256, long shardVersion,
            long writerEpoch, int indexedSstables, String physicalCohortSha256) {}

    /** Summarize only the authorized split verified by the retained manifest owner. */
    public static IndexProgress indexProgress(DataSplit split) {
        var selection = split.getFileDetail().getLanceRealtimeHistory();
        var original = requireSelection(selection, split.getCatalog());
        var stage = selection.getStage();
        var base = stage.getAcceptedBase();
        var scope = Sha256Digests.sha256();
        for (var field : List.of("retained-event-shard-v1", base.getTenantId(), base.getTableId(),
                Long.toString(base.getTableGeneration()), original.source().exactRevisionScopeSha256(),
                stage.getEventStoreIncarnation(), HEX.formatHex(stage.getShardId().toByteArray()))) {
            Sha256Digests.updateUtf8Frame(scope, field);
        }
        return new IndexProgress(base.getVersion(), HEX.formatHex(scope.digest()), stage.getShardVersion(),
                stage.getWriterEpoch(), indexedSstables(selection.getMembersList()),
                NativeDatasetReadReceiptCodec.digest(selection.getPhysicalCohortSha256()));
    }

    // Native open_history resolves these exact Lance 15 dependencies from the shard manifest.
    // Count a generation only when its own manifest and all three index objects are co-retained.
    private static int indexedSstables(List<LanceRealtimeHistoryPhysicalMember> members) {
        var manifests = new java.util.HashSet<String>();
        var objects = new java.util.HashSet<String>();
        for (var member : members) {
            String path = member.getReceipt().getRelativePath();
            int versions = path.lastIndexOf("/_versions/");
            if (member.getFormatMetadata() && versions > 0 && path.endsWith(".manifest")) {
                if (!manifests.add(path.substring(0, versions))) {
                    throw new IllegalArgumentException("Repeated retained SSTable manifest");
                }
            } else if (!member.getFormatMetadata()) {
                objects.add(path);
            }
        }
        if (manifests.isEmpty() || manifests.stream().anyMatch(root ->
                !objects.contains(root + "/_pk_index/page_lookup.lance")
                        || !objects.contains(root + "/_pk_index/page_data.lance")
                        || !objects.contains(root + "/bloom_filter.bin"))) {
            throw new IllegalArgumentException("Incomplete retained SSTable index membership");
        }
        return manifests.size();
    }

    public static String selectionSha256(LanceRealtimeHistoryReadSelection selection) {
        return HEX.formatHex(Sha256Digests.sha256().digest(Objects.requireNonNull(selection).toByteArray()));
    }
}
