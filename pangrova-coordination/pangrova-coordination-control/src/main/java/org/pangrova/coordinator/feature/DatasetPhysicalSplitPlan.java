package org.pangrova.coordinator.feature;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Function;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.generation.PhysicalLocatorPagePlan;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.query.api.session.QuerySession;

/**
 * Content-addressed preparation of a narrow stable physical plan. A content commitment is not a
 * provider lease: dispatch must independently enforce every exact object revision in the actual reader.
 * No public stable-split capability is registered.
 */
@Internal
public final class DatasetPhysicalSplitPlan {
    static final String ORDER = "physical-locator-asc-v1";
    private static final int MAX_SPLITS = SplitPlanningBudget.DEFAULT_MAX_SPLITS;
    private static final int MAX_DESCRIPTOR_DEPTH = 48;
    private static final int MAX_DESCRIPTOR_BYTES = 256 * 1024;
    private static final long MAX_PLAN_BYTES = 64L * 1024 * 1024;

    /** Reuse the provider-neutral exact revision from the trusted storage authority, not a HEAD of a mutable key. */
    public record QualifiedFile(GenerationSplit encoded, ExactObjectRevision revision) {
        public QualifiedFile(DataSplit descriptor, ExactObjectRevision revision) {
            this(GenerationSplit.of(descriptor.getDataObjectId(), canonical(descriptor)), revision);
        }

        public QualifiedFile {
            Objects.requireNonNull(encoded);
            Objects.requireNonNull(revision);
            if (encoded.canonicalSplitBase64().length() > MAX_DESCRIPTOR_BYTES * Character.BYTES) {
                throw new IllegalArgumentException("Oversized encoded physical split");
            }
            DataSplit descriptor = parse(encoded);
            if (!encoded.dataObjectId().equals(descriptor.getDataObjectId())
                    || !Arrays.equals(encoded.canonicalSplitBytes(), canonical(descriptor))) {
                throw new IllegalArgumentException("Physical split bytes are not canonical");
            }
        }

        /** Decode independent immutable execution bytes; the plan owns no live plugin or builder. */
        public DataSplit descriptor() { return parse(encoded); }

        private static DataSplit parse(GenerationSplit encoded) {
            try {
                return DataSplit.parseFrom(encoded.canonicalSplitBytes());
            } catch (InvalidProtocolBufferException failure) {
                throw new IllegalArgumentException("Invalid physical split descriptor", failure);
            }
        }
    }

    /** Testable exact logical context issued only from an already-authorized, retained Dataset version. */
    record Context(String manifestSha256, String schemaSha256, String planSha256,
            String qualifiedSource, String snapshot, String sourceIdentity, String catalogSha256,
            String storageScopeSha256) {
        Context {
            for (String digest : List.of(manifestSha256, schemaSha256, planSha256, catalogSha256,
                    storageScopeSha256)) {
                if (!Sha256Digests.isSha256Hex(digest)) throw new IllegalArgumentException("Missing exact digest");
            }
            if (qualifiedSource == null || qualifiedSource.isBlank() || snapshot == null || snapshot.isBlank()
                    || sourceIdentity == null || sourceIdentity.isBlank()) {
                throw new IllegalArgumentException("Missing physical source selection");
            }
        }
    }

    /** Only the returned opaque SHA token identifies a member; descriptors never come back from a client. */
    public record Member(String id, QualifiedFile file) {}

    /** A checkpoint binds the entire immutable plan. Physical gaps are allowed; there is no global row offset. */
    public record Checkpoint(String planSha256, String memberId, long confirmedPosition) {
        public Checkpoint {
            if (!Sha256Digests.isSha256Hex(planSha256) || !Sha256Digests.isSha256Hex(memberId)
                    || confirmedPosition < -1) {
                throw new IllegalArgumentException("Invalid physical Dataset checkpoint");
            }
        }
    }

    private final Context context;
    private final String sha256;
    private final List<Member> members;

    private DatasetPhysicalSplitPlan(Context context, String sha256, List<Member> members) {
        this.context = context;
        this.sha256 = sha256;
        this.members = List.copyOf(members);
    }

    public String sha256() { return sha256; }

    public List<Member> members() { return members; }

    /**
     * Reuse the ordinary guarded split enumeration; the exact revision resolver must return independently
     * admitted immutable membership receipts, never infer versions from a current object HEAD.
     * This prepares descriptors only; the normal Dataset read lifetime still owns any future dispatch.
     */
    public static DatasetPhysicalSplitPlan prepare(TrainingDatasetLifecycleStore.Version version,
            QuerySession guarded, AuthorizedRelation relation, CatalogRegistry registry, ObjectLocation route,
            Function<DataSplit, ExactObjectRevision> acceptedRevision, Instant now) {
        var fence = guarded.snapshotReadFence().orElseThrow(
                () -> new IllegalStateException("Dataset split plan requires its admitted query fence"));
        var context = context(version, fence, route, now);
        RetainedScanEvidence.requireComplete(fence, relation.sources());
        requireCompilation(context, relation);
        var files = SplitFetcher.fetchRawConnectorSplits(relation.sources(), registry,
                guarded.sourceSnapshots(), relation.outputNames(), guarded, FileGranularity.WHOLE_OBJECT);
        var qualified = new ArrayList<QualifiedFile>(files.size());
        for (var file : files) {
            var descriptor = CanonicalConnectorSplit.from(file);
            qualified.add(new QualifiedFile(descriptor, acceptedRevision.apply(descriptor)));
        }
        return prepare(context, route, qualified);
    }

    private static Context context(TrainingDatasetLifecycleStore.Version version,
            QuerySession.SnapshotReadFence fence, ObjectLocation route, Instant now) {
        var definition = version.definition();
        if (version.state() != TrainingDatasetLifecycleStore.State.PUBLISHED
                || version.pinState() != TrainingDatasetLifecycleStore.PinState.PINNED
                || definition.strategy() != TrainingDatasetLifecycleStore.ReadStrategy.SNAPSHOT
                || !definition.retentionUntil().isAfter(now) || !"ICEBERG".equals(definition.source().format())) {
            throw new IllegalStateException("Dataset source is not qualified for physical locator pages");
        }
        if (fence.sourceCount() != 1 || !definition.source().id().equals(fence.source())
                || !definition.source().snapshot().equals(Long.toString(fence.snapshot()))
                || !definition.sourceCatalogSha256().equals(fence.catalogSha256())
                || !version.snapshot().orElseThrow().sourceReadIdentity().equals(fence.sourceIdentity())) {
            throw new IllegalStateException("Dataset split plan differs from its immutable source selection");
        }
        return new Context(version.snapshot().orElseThrow().manifestSha256(), definition.outputSchemaSha256(),
                fence.planSha256(), fence.source(), definition.source().snapshot(), fence.sourceIdentity(),
                fence.catalogSha256(), route.revisionScopeSha256());
    }

    /** Exact prepared page, still awaiting a version-specific Native reader and normal admitted execution. */
    public record PreparedPage(Member member, Checkpoint from, byte[] planBytes) {
        public PreparedPage {
            Objects.requireNonNull(member);
            Objects.requireNonNull(from);
            planBytes = planBytes.clone();
        }
        @Override public byte[] planBytes() { return planBytes.clone(); }
    }

    /** Recheck the exact protected plan before forming the next bounded physical page. */
    public PreparedPage preparePage(Checkpoint from, AuthorizedRelation current, int maxRows) {
        var member = requireCheckpoint(from);
        requireCompilation(context, current);
        return new PreparedPage(member, from,
                PhysicalLocatorPagePlan.create(current, from.confirmedPosition(), maxRows));
    }

    private static void requireCompilation(Context context, AuthorizedRelation relation) {
        if (relation.sources().size() != 1 || !relation.splitIndependent()
                || relation.stageGraph().stages().size() != 1 || !relation.stageGraph().transfers().isEmpty()
                || !context.planSha256().equals(Sha256Digests.sha256Hex(relation.planBytes()))) {
            throw new IllegalStateException("Dataset protected locator plan differs from immutable definition");
        }
        var source = relation.sources().get(0);
        var selection = source.readBinding().orElseThrow();
        if (!context.qualifiedSource().equals(source.qualifiedName())
                || !context.sourceIdentity().equals(selection.sourceIdentity()) || selection.snapshotId().isEmpty()
                || !context.snapshot().equals(Long.toString(selection.snapshotId().orElseThrow()))) {
            throw new IllegalStateException("Dataset locator source differs from its admitted selection");
        }
    }

    static DatasetPhysicalSplitPlan prepare(Context context, ObjectLocation route, List<QualifiedFile> files) {
        if (!context.storageScopeSha256().equals(route.revisionScopeSha256())) {
            throw new IllegalArgumentException("Physical split route differs from its bound scope");
        }
        if (files.size() > MAX_SPLITS) throw new IllegalArgumentException("Physical split plan exceeds its bound");
        var ordered = new TreeMap<String, QualifiedFile>();
        var keys = new HashSet<String>();
        long bytes = 0;
        for (var file : files) {
            requireQualified(context, route, file);
            byte[] descriptor = file.encoded().canonicalSplitBytes();
            bytes += (long) file.encoded().canonicalSplitBase64().length() * Character.BYTES
                    + utf8(file.revision().objectKey()).length
                    + utf8(file.revision().versionId()).length;
            if (bytes > MAX_PLAN_BYTES || !keys.add(file.revision().objectKey())) {
                throw new IllegalArgumentException("Physical split plan is oversized or repeats an object");
            }
            var hash = Sha256Digests.sha256();
            field(hash, "dataset-physical-member-v1");
            field(hash, context.manifestSha256());
            field(hash, file.revision().provider().name());
            field(hash, file.revision().scopeSha256());
            field(hash, file.revision().objectKey());
            field(hash, file.revision().versionId());
            field(hash, Long.toString(file.revision().sizeBytes()));
            field(hash, descriptor);
            if (ordered.put(hex(hash), file) != null) throw new IllegalArgumentException("Duplicate physical split");
        }
        var hash = Sha256Digests.sha256();
        for (String value : List.of("dataset-physical-plan-v1", ORDER, context.manifestSha256(),
                context.schemaSha256(), context.planSha256(), context.qualifiedSource(), context.snapshot(),
                context.sourceIdentity(), context.catalogSha256(), context.storageScopeSha256(),
                Integer.toString(ordered.size()))) {
            field(hash, value);
        }
        var members = new ArrayList<Member>(ordered.size());
        ordered.forEach((id, file) -> {
            field(hash, id);
            members.add(new Member(id, file));
        });
        return new DatasetPhysicalSplitPlan(context, hex(hash), members);
    }

    /** Resolve an opaque member only inside the exact complete plan carried by the checkpoint. */
    public Member requireCheckpoint(Checkpoint checkpoint) {
        if (!sha256.equals(checkpoint.planSha256())) {
            throw new IllegalStateException("Checkpoint belongs to another Dataset plan");
        }
        int low = 0;
        int high = members.size() - 1;
        while (low <= high) {
            int mid = low + (high - low) / 2;
            var member = members.get(mid);
            int order = member.id().compareTo(checkpoint.memberId());
            if (order == 0) return member;
            if (order < 0) {
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        throw new IllegalStateException("Checkpoint does not address an admitted member");
    }

    private static void requireQualified(Context context, ObjectLocation route, QualifiedFile file) {
        var split = file.descriptor();
        var revision = file.revision();
        if (!"iceberg".equals(split.getConnectorId()) || !context.qualifiedSource().equals(split.getSourceId())
                || !context.snapshot().equals(split.getSourceSnapshot()) || !split.hasCatalog()
                || !"iceberg".equals(split.getCatalog().getConnectorProvider())
                || !context.catalogSha256().equals(Sha256Digests.sha256Hex(split.getCatalog().toByteArray()))
                || !context.storageScopeSha256().equals(revision.scopeSha256())) {
            throw new IllegalArgumentException("Stable cursor split differs from its retained source authority");
        }
        requireWholeParquet(context, split, revision);
        String provider = revision.provider().name().toLowerCase(java.util.Locale.ROOT);
        var uri = CatalogObjectScope.canonical(provider, split.getOpaqueLocation());
        route.requireRevisionPath(revision.provider(), revision);
        if (!route.profile().bucket().equals(uri.getHost())
                || !uri.getPath().substring(1).equals(revision.objectKey())) {
            throw new IllegalArgumentException("Exact revision does not address the physical split object");
        }
    }

    private static void requireWholeParquet(Context context, DataSplit split, ExactObjectRevision revision) {
        var detail = split.getFileDetail();
        var iceberg = detail.getIceberg();
        var mode = iceberg.getReadMode();
        if (!detail.hasIceberg() || detail.hasScanPartition() || detail.hasPhysicalFileScan()
                || detail.hasSchemaDescriptorRef() || detail.getIndexEvalHintsCount() != 0
                || detail.getFileFormat() != FileFormat.FILE_FORMAT_PARQUET || iceberg.getDeleteFilesCount() != 0
                || (mode != IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT
                        && mode != IcebergReadMode.ICEBERG_READ_MODE_TIME_TRAVEL)
                || !context.snapshot().equals(Long.toString(iceberg.getSnapshotId())) || iceberg.getContent() != 0) {
            throw new IllegalArgumentException("Stable cursor requires a qualified whole Parquet snapshot read");
        }
        requireWholeObject(split, revision);
    }

    private static void requireWholeObject(DataSplit split, ExactObjectRevision revision) {
        if (split.getSplitId().isBlank() || !split.getDataObjectId().equals(split.getOpaqueLocation())
                || split.getStartOffset() != 0 || split.getLength() <= 0
                || split.getLength() != split.getFileDetail().getIceberg().getDataFileSizeBytes()
                || split.getLength() != revision.sizeBytes()) {
            throw new IllegalArgumentException("Stable cursor requires one whole Parquet file and exact revision");
        }
    }

    private static byte[] canonical(DataSplit split) {
        if (split.getSerializedSize() > MAX_DESCRIPTOR_BYTES || !known(split, 0)) {
            throw new IllegalArgumentException("Unsupported physical split descriptor bytes");
        }
        byte[] bytes = new byte[split.getSerializedSize()];
        var out = CodedOutputStream.newInstance(bytes);
        out.useDeterministicSerialization();
        try {
            split.writeTo(out);
            out.checkNoSpaceLeft();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        return bytes;
    }

    private static boolean known(Message value, int depth) {
        if (depth > MAX_DESCRIPTOR_DEPTH || !value.getUnknownFields().asMap().isEmpty()) return false;
        for (Object field : value.getAllFields().values()) {
            if (field instanceof Message nested && !known(nested, depth + 1)) return false;
            if (field instanceof List<?> entries) {
                for (Object entry : entries) {
                    if (entry instanceof Message nested && !known(nested, depth + 1)) return false;
                }
            }
        }
        return true;
    }

    private static void field(MessageDigest hash, String value) {
        field(hash, utf8(value));
    }
    private static byte[] utf8(String value) { return value.getBytes(StandardCharsets.UTF_8); }

    private static void field(MessageDigest hash, byte[] bytes) {
        hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        hash.update(bytes);
    }
    private static String hex(MessageDigest hash) { return HexFormat.of().formatHex(hash.digest()); }
}
