package org.pangrova.coordinator.feature;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.generation.PhysicalRowLocatorPlanAugmenter;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.QuerySession;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Internal metadata commitment to the original whole-file Iceberg split set. The members have stable
 * order by exact split identity, not a global row order. This object is not a read lease, authorization,
 * server cursor, or permission to dispatch; no transport endpoint consumes it.
 */
@Internal
public final class DatasetStableScanPlan {
    private static final int MAX_SPLITS = SplitPlanningBudget.DEFAULT_MAX_SPLITS;
    private static final int MAX_DESCRIPTOR_BYTES = 256 * 1024;
    private static final long MAX_PLAN_BYTES = 16L * 1024 * 1024;

    /** Immutable source and protected Dataset identity; supplied only by the retained planner. */
    public record Context(String manifestSha256, String schemaSha256, String planSha256, DatasetSourceHold hold) {
        public Context {
            Objects.requireNonNull(hold);
            for (String digest : List.of(manifestSha256, schemaSha256, planSha256)) {
                if (!Sha256Digests.isSha256Hex(digest)) throw new IllegalArgumentException("Missing Dataset digest");
            }
            if (!"ICEBERG".equals(hold.source().format()) || !hold.source().location().startsWith("s3://")) {
                throw new IllegalArgumentException("Stable scan requires an accepted S3 Iceberg source");
            }
        }
    }

    /** Owns the canonical Native descriptor bytes, including its admitted revision and publication root. */
    public static final class Member {
        private final String id;
        private final String descriptorSha256;
        private final byte[] descriptorBytes;

        private Member(String id, byte[] descriptorBytes) {
            this.id = id;
            this.descriptorBytes = descriptorBytes.clone();
            descriptorSha256 = Sha256Digests.sha256Hex(this.descriptorBytes);
        }

        public String id() { return id; }

        public String descriptorSha256() { return descriptorSha256; }

        /** Never expose the retained byte buffer or a shared generated protobuf object. */
        public DataSplit descriptor() {
            try {
                return DataSplit.parseFrom(descriptorBytes.clone());
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Invalid canonical stable split descriptor", malformed);
            }
        }

        @Override public boolean equals(Object other) {
            return other instanceof Member member && id.equals(member.id)
                    && descriptorSha256.equals(member.descriptorSha256)
                    && Arrays.equals(descriptorBytes, member.descriptorBytes);
        }

        @Override public int hashCode() { return Objects.hash(id, descriptorSha256); }
    }

    private final Context context;
    private final String sha256;
    private final List<Member> members;

    private DatasetStableScanPlan(Context context, String sha256, List<Member> members) {
        this.context = context;
        this.sha256 = sha256;
        this.members = List.copyOf(members);
    }

    public String sha256() { return sha256; }

    public List<Member> members() { return members; }

    /** Builds bounded pages from this exact plan, never from a reconstructed path or a current snapshot. */
    DatasetScanPages pages(AuthorizedRelation relation) {
        if (!Sha256Digests.matchesSha256(relation.planBytes(), context.planSha256())) {
            throw new IllegalStateException("Stable page compilation differs from the retained Dataset plan");
        }
        var template = PhysicalLocatorPagePlan.forRelation(relation);
        var source = relation.sources().get(0);
        var selection = source.readBinding().orElseThrow();
        var hold = context.hold();
        if (!source.qualifiedName().equals(hold.source().id())
                || !selection.sourceIdentity().equals(hold.readIdentity()) || selection.snapshotId().isEmpty()
                || !Long.toString(selection.snapshotId().orElseThrow()).equals(hold.source().snapshot())) {
            throw new IllegalStateException("Stable page selection differs from the original source");
        }
        return new DatasetScanPages(this, template);
    }

    /** Internal planning entry; never activates the returned descriptors or a read lease. */
    static DatasetStableScanPlan prepare(TrainingDatasetStatementService statements, Key key,
            QuerySession caller, String manifestSha256, CatalogRegistry catalogs, Clock clock) {
        var read = statements.snapshotRead(key, caller, manifestSha256);
        var hold = DatasetRetainedSourceAuthority.requireSinglePinned(read.version(), read.members());
        var plan = prepare(read.version(), hold, read.session(), read.relation(), catalogs, clock.instant());
        read.validateOwner().accept(hold);
        if (!statements.lifecycle().find(key).filter(read.version()::equals).isPresent()
                || !read.version().definition().retentionUntil().isAfter(clock.instant())) {
            throw new IllegalStateException("Dataset publication changed while preparing stable split metadata");
        }
        return plan;
    }

    /**
     * Metadata only. The authorization and live physical owner have already been checked by the Dataset
     * statement service. Reuse the exact guarded Connector selection; never resolve a new current version.
     */
    private static DatasetStableScanPlan prepare(Version version, DatasetSourceHold hold, QuerySession guarded,
            AuthorizedRelation relation, CatalogRegistry catalogs, Instant now) {
        var definition = version.definition();
        var fence = guarded.snapshotReadFence().orElseThrow(
                () -> new IllegalStateException("Stable scan requires its protected snapshot selection"));
        requireSinglePublished(version, hold, now);
        if (fence.sourceCount() != 1 || !definition.source().id().equals(fence.source())
                || !definition.source().snapshot().equals(Long.toString(fence.snapshot()))
                || !definition.sourceCatalogSha256().equals(fence.catalogSha256())
                || !hold.catalogSha256().equals(fence.catalogSha256())
                || !hold.readIdentity().equals(fence.sourceIdentity())
                || !version.snapshot().orElseThrow().sourceReadIdentity().equals(fence.sourceIdentity())) {
            throw new IllegalStateException("Stable scan differs from its retained Dataset source");
        }
        RetainedScanEvidence.requireComplete(fence, relation.sources());
        requireLinearPlan(fence, relation);
        var context = new Context(version.readManifestSha256().orElseThrow(), definition.outputSchemaSha256(),
                fence.planSha256(), hold);
        var collector = new Collector(context);
        SplitFetcher.visitRawConnectorSplits(relation.sources(), catalogs, guarded.sourceSnapshots(),
                relation.outputNames(), guarded, FileGranularity.WHOLE_OBJECT,
                split -> collector.add(CanonicalConnectorSplit.from(split)));
        return collector.finish();
    }

    private static void requireSinglePublished(Version version, DatasetSourceHold hold, Instant now) {
        var definition = version.definition();
        if (version.state() != TrainingDatasetState.PUBLISHED || version.pinState() != TrainingDatasetPinState.PINNED
                || definition.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || definition.publicSnapshotVector() || definition.privateSingletonQualification()
                || !definition.retentionUntil().isAfter(now) || !definition.source().equals(hold.source())
                || !definition.pinOwner().equals(hold.owner())) {
            throw new IllegalStateException("Stable scan requires a single retained published Dataset");
        }
    }

    private static void requireLinearPlan(QuerySession.SnapshotReadFence fence, AuthorizedRelation relation) {
        if (relation.sources().size() != 1 || !relation.splitIndependent()
                || relation.stageGraph().stages().size() != 1 || !relation.stageGraph().transfers().isEmpty()
                || !Sha256Digests.matchesSha256(relation.planBytes(), fence.planSha256())) {
            throw new IllegalStateException("Stable scan requires its immutable split-independent compilation");
        }
        // Only linear Read/Filter/Project is prepared; the locator is not executed or exposed by this plan.
        var table = relation.sources().get(0).relationAuthority().display();
        PhysicalRowLocatorPlanAugmenter.prepend(relation.planBytes(),
                List.of(table.catalog(), table.schema(), table.table()));
    }

    /** Collect an already accepted connector result, not a client-provided split or provider HEAD response. */
    public static DatasetStableScanPlan fromAcceptedSplits(Context context, List<DataSplit> accepted) {
        var collector = new Collector(context);
        accepted.forEach(collector::add);
        return collector.finish();
    }

    private static final class Collector {
        private final Context context;
        private final TreeMap<String, Member> members = new TreeMap<>();
        private final HashSet<String> keys = new HashSet<>();
        private String scope;
        private long bytes;

        Collector(Context context) { this.context = Objects.requireNonNull(context); }

        void add(DataSplit split) {
            int size = split.getSerializedSize();
            if (members.size() >= MAX_SPLITS || size > MAX_DESCRIPTOR_BYTES || size > MAX_PLAN_BYTES - bytes) {
                throw new IllegalArgumentException("Stable scan plan exceeds its metadata bound");
            }
            DatasetSelectedSourceEvidence.requireSplit(context.hold(), split);
            var revision = ExactSourceReadContract.require(split);
            if (!split.hasCatalog() || revision.provider() != StorageType.S3
                    || !ExactSourceReadContract.publicationRoot(split)
                            .filter(context.hold().source().location()::equals).isPresent()) {
                throw new IllegalArgumentException("Stable split requires its original accepted S3 table root");
            }
            if (scope == null) scope = revision.scopeSha256();
            if (!scope.equals(revision.scopeSha256()) || !keys.add(revision.objectKey())) {
                throw new IllegalArgumentException("Stable split scope differs or repeats an object");
            }
            bytes += size;
            var member = new Member(split.getSplitId(), canonicalDescriptorBytes(split));
            if (members.putIfAbsent(member.id(), member) != null) {
                throw new IllegalArgumentException("Stable scan repeats a split identity");
            }
        }

        DatasetStableScanPlan finish() {
            var hold = context.hold();
            var source = hold.source();
            var digest = Sha256Digests.sha256();
            for (String value : List.of("dataset-stable-scan-v1", context.manifestSha256(), context.schemaSha256(),
                    context.planSha256(), source.id(), source.snapshot(), source.uuid(), source.location(),
                    source.schemaFingerprint(), hold.catalogSha256(), hold.readIdentity(), hold.owner(),
                    Integer.toString(members.size()))) {
                frame(digest, value);
            }
            var ordered = new ArrayList<Member>(members.size());
            members.forEach((id, member) -> {
                frame(digest, id);
                frame(digest, member.descriptorSha256());
                ordered.add(member);
            });
            return new DatasetStableScanPlan(context, HexFormat.of().formatHex(digest.digest()), ordered);
        }
    }

    private static byte[] canonicalDescriptorBytes(DataSplit split) {
        byte[] encoded = new byte[split.getSerializedSize()];
        var output = CodedOutputStream.newInstance(encoded);
        output.useDeterministicSerialization();
        try {
            split.writeTo(output);
            output.checkNoSpaceLeft();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        return encoded;
    }

    private static void frame(MessageDigest digest, String value) {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(encoded.length).array());
        digest.update(encoded);
    }
}
