package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import com.google.protobuf.InvalidProtocolBufferException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.TreeMap;
import java.util.function.Consumer;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metadata.api.enums.CatalogState;
import java.util.Map;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.feature.enums.RetainedDescriptorUse;

/**
 * Content-addressed preparation of a narrow stable physical plan. A content commitment is not a
 * provider lease: dispatch must independently enforce every exact object revision in the actual reader.
 * The internal plan consumes qualified retained whole-file publications on S3. It does not
 * advertise a stable-split read capability or admit a Native execution.
 */
@Internal
public final class DatasetPhysicalSplitPlan {
    static final String ORDER = DatasetPhysicalManifest.ORDER;
    static final int MAX_SPLITS = DatasetPhysicalManifest.MAX_MEMBERS;
    private static final int MAX_METADATA_PAGE = DatasetPhysicalManifest.MAX_PAGE_MEMBERS;
    static final long MAX_PLAN_BYTES = DatasetPhysicalManifest.MAX_PLAN_BYTES;
    /** A durable root enrollment is not a query stage or an in-memory physical plan. */
    private static final long ROOT_ENROLLMENT_TIMEOUT_MS = 240_000;

    /** The admitted provider revision travels inside the canonical Native descriptor, not as a sidecar-only hint. */
    public record QualifiedFile(GenerationSplit encoded, ExactObjectRevision revision) {
        public QualifiedFile(DataSplit descriptor) {
            this(GenerationSplit.of(descriptor.getDataObjectId(), DatasetPhysicalManifest.canonical(descriptor)),
                    ExactSourceReadContract.require(descriptor));
        }

        public QualifiedFile {
            Objects.requireNonNull(encoded);
            Objects.requireNonNull(revision);
            if (encoded.canonicalSplitBase64().length() > DatasetPhysicalManifest.MAX_ENCODED_DESCRIPTOR_CHARS) {
                throw new IllegalArgumentException("Oversized encoded physical split");
            }
            byte[] canonicalBytes = encoded.canonicalSplitBytes();
            DataSplit descriptor = parse(canonicalBytes);
            // Restored execution bytes must already contain the exact receipt;
            // never silently upgrade a path-only descriptor after its commitment.
            if (!revision.equals(ExactSourceReadContract.require(descriptor))) {
                throw new IllegalArgumentException("Physical split receipt differs from its retained revision");
            }
            if (!encoded.dataObjectId().equals(descriptor.getDataObjectId())
                    || !Arrays.equals(canonicalBytes, DatasetPhysicalManifest.canonical(descriptor))) {
                throw new IllegalArgumentException("Physical split bytes are not canonical");
            }
        }

        /** Decode independent immutable execution bytes; the plan owns no live plugin or builder. */
        public DataSplit descriptor() { return parse(encoded.canonicalSplitBytes()); }

        private static DataSplit parse(byte[] bytes) {
            try {
                return DataSplit.parseFrom(bytes);
            } catch (InvalidProtocolBufferException failure) {
                throw new IllegalArgumentException("Invalid physical split descriptor", failure);
            }
        }
    }

    /** Testable exact logical context issued only from an already-authorized, retained Dataset version. */
    record Context(String manifestSha256, String schemaSha256, String planSha256,
            String qualifiedSource, String snapshot, String sourceIdentity, String catalogSha256,
            String storageScopeSha256, ConnectorFormat format, String publicationRoot) {
        Context {
            for (String digest : List.of(manifestSha256, schemaSha256, planSha256, catalogSha256,
                    storageScopeSha256)) {
                if (!Sha256Digests.isSha256Hex(digest)) throw new IllegalArgumentException("Missing exact digest");
            }
            if (qualifiedSource == null || qualifiedSource.isBlank() || snapshot == null || snapshot.isBlank()
                    || sourceIdentity == null || sourceIdentity.isBlank()
                    || publicationRoot == null || publicationRoot.isBlank()) {
                throw new IllegalArgumentException("Missing physical source selection");
            }
            java.util.Objects.requireNonNull(format);
        }
    }

    /** Only the returned opaque SHA token identifies a member; descriptors never come back from a client. */
    public record Member(String id, QualifiedFile file) {}

    /**
     * Application-confirmed progress in one exact immutable plan member, not a server receipt or authorization.
     * Physical gaps are allowed; there is no global row offset. A short confirmed page exhausts the member.
     */
    public record Checkpoint(String planSha256, String memberId, long confirmedPosition, boolean exhausted) {
        private static final String PREFIX = "physical-locator-checkpoint-v1:";
        private static final Pattern TOKEN = Pattern.compile(PREFIX
                + "([0-9a-f]{64}):([0-9a-f]{64}):(-1|0|[1-9][0-9]{0,18}):([01])");

        /** Preserve the existing private start/position constructor as a non-exhausted checkpoint. */
        public Checkpoint(String planSha256, String memberId, long confirmedPosition) {
            this(planSha256, memberId, confirmedPosition, false);
        }

        public Checkpoint {
            if (!Sha256Digests.isSha256Hex(planSha256) || !Sha256Digests.isSha256Hex(memberId)
                    || confirmedPosition < -1) {
                throw new IllegalArgumentException("Invalid physical Dataset checkpoint");
            }
        }

        /** Canonical opaque token shared with the Python storage client; contains no read ticket or credentials. */
        public String token() {
            return PREFIX + planSha256 + ":" + memberId + ":" + confirmedPosition + ":" + (exhausted ? "1" : "0");
        }

        /** Restore only the exact canonical token version, never a permissive or path-based selector. */
        public static Checkpoint fromToken(String token) {
            if (token == null) throw new IllegalArgumentException("Missing physical Dataset checkpoint");
            var match = TOKEN.matcher(token);
            if (!match.matches()) throw new IllegalArgumentException("Invalid physical Dataset checkpoint token");
            return new Checkpoint(match.group(1), match.group(2), Long.parseLong(match.group(3)),
                    "1".equals(match.group(4)));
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
     * Reuse the ordinary guarded split enumeration. Its retained source must itself have attached the
     * original publication receipt; no independent current-object lookup may invent a version.
     * This prepares descriptors only; the normal Dataset read lifetime still owns any future dispatch.
     */
    public static DatasetPhysicalSplitPlan prepare(TrainingDatasetLifecycleStore.Version version,
            QuerySession guarded, AuthorizedRelation relation, CatalogRegistry registry, ObjectLocation route,
            Instant now) {
        var fence = guarded.snapshotReadFence().orElseThrow(
                () -> new IllegalStateException("Dataset split plan requires its admitted query fence"));
        var context = context(version, fence, route, now);
        RetainedScanEvidence.requireComplete(fence, relation.sources());
        requireCompilation(context, relation);
        return prepareIncrementally(context, route, MAX_PLAN_BYTES, visitor ->
                SplitFetcher.visitRawConnectorSplits(relation.sources(), registry, guarded.sourceSnapshots(),
                        relation.outputNames(), guarded, FileGranularity.WHOLE_OBJECT, visitor));
    }

    /** Internal durable preparation, not a read lease or an exposed stable-cursor capability. */
    static DatasetPhysicalSplitManifest.StoredPlan prepareStored(TrainingDatasetStatementService.SnapshotRead read,
            CatalogRegistry registry, TrainingDatasetSourceRetention retention,
            TrainingDatasetLifecycleStore lifecycle, java.time.Clock clock) {
        var version = read.version();
        var guarded = read.session();
        var relation = read.relation();
        Instant now = clock.instant();
        var fence = guarded.snapshotReadFence().orElseThrow(
                () -> new IllegalStateException("Dataset split plan requires its admitted query fence"));
        var source = version.definition().source();
        var handle = registry.getCatalog(TrainingDatasetSourceRetention.name(source).catalog());
        var descriptor = handle.getDescriptor();
        if (handle.getState() != CatalogState.ACTIVE
                || !Sha256Digests.matchesSha256(CatalogExecutionBindingFactory.from(descriptor).toByteArray(),
                        fence.catalogSha256())) {
            throw new IllegalStateException("Dataset physical manifest requires its original catalog deployment");
        }
        var properties = descriptor.properties();
        CatalogStorageRoutingContract.requireS3Routing(properties);
        String scopeProfile = new ExactSourceReadContract.PublicationScope(
                ConnectorFormat.fromFormatName(source.format()), source.location()).scopeProfile();
        var route = ObjectLocation.forRoot(scopeProfile, StorageType.S3, source.location(),
                properties.get("native.storage.s3.endpoint"), properties.get("native.storage.s3.region"),
                Map.of(), Map.of("path-style-access", properties.get("native.storage.s3.path-style-access")));
        var context = context(version, fence, route, now);
        RetainedScanEvidence.requireComplete(fence, relation.sources());
        requireCompilation(context, relation);
        if (read.members().size() != 1) {
            throw new IllegalStateException("Physical Dataset manifest requires one retained source");
        }
        retention.requirePhysicalPublicationScope(version, read.members().get(0), route);
        return DatasetPhysicalSplitManifest.openOrSeal(context, route, lifecycle.physicalManifests(),
                version.definition().key(),
                version.intent().orElseThrow(), clock,
                visitor -> {
                    var publication = requireRoute(context, route);
                    var verifier = new DatasetPhysicalManifest.MemberVerifier(version, context.storageScopeSha256());
                    DatasetRetainedSourceAuthority.visitRetainedSplits(version, read.members(), guarded, relation,
                            registry, retention, read.validateOwner(), durableEnrollmentBudget(),
                            RetainedDescriptorUse.PHYSICAL_LOCATOR, split -> {
                                var file = new QualifiedFile(split);
                                requireQualified(context, route, publication, file);
                                visitor.accept(verifier.enroll(split));
                            });
                });
    }

    /** The store independently enforces descriptor bytes, member count, and each intake/page bound. */
    static SplitPlanningBudget durableEnrollmentBudget() {
        return new SplitPlanningBudget(System.nanoTime()
                + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(ROOT_ENROLLMENT_TIMEOUT_MS),
                DatasetPhysicalManifest.MAX_ROOT_MEMBERS, FileGranularity.WHOLE_OBJECT,
                new SplitPlanningBudget.EncodedMetadataBudget(DatasetPhysicalManifest.MAX_ROOT_BYTES));
    }

    static Context context(TrainingDatasetLifecycleStore.Version version,
            QuerySession.SnapshotReadFence fence, ObjectLocation route, Instant now) {
        var definition = version.definition();
        var format = definition.source().format();
        if (version.state() != TrainingDatasetState.PUBLISHED
                || version.pinState() != TrainingDatasetPinState.PINNED
                || definition.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !definition.retentionUntil().isAfter(now)) {
            throw new IllegalStateException("Dataset source is not qualified for physical locator pages");
        }
        var connectorFormat = ConnectorFormat.fromFormatName(format);
        if (fence.sourceCount() != 1 || !definition.source().id().equals(fence.source())
                || !definition.source().snapshot().equals(Long.toString(fence.snapshot()))
                || !Sha256Digests.equalSha256(definition.sourceCatalogSha256(), fence.catalogSha256())
                || !version.snapshot().orElseThrow().sourceReadIdentity().equals(fence.sourceIdentity())) {
            throw new IllegalStateException("Dataset split plan differs from its immutable source selection");
        }
        return new Context(version.snapshot().orElseThrow().manifestSha256(), definition.outputSchemaSha256(),
                fence.planSha256(), fence.source(), definition.source().snapshot(), fence.sourceIdentity(),
                fence.catalogSha256(), route.revisionScopeSha256(), connectorFormat,
                definition.source().location());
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
        return preparePage(context, requireCheckpoint(from), from, current, maxRows);
    }

    static PreparedPage preparePage(Context context, Member member, Checkpoint from,
            AuthorizedRelation current, int maxRows) {
        return preparePage(context, member, from, current, maxRows, current.outputNames());
    }

    static PreparedPage preparePage(Context context, Member member, Checkpoint from,
            AuthorizedRelation current, int maxRows, List<String> columns) {
        if (from.exhausted()) throw new IllegalStateException("Physical Dataset checkpoint member is exhausted");
        requireCompilation(context, current);
        return new PreparedPage(member, from,
                PhysicalLocatorPagePlan.forRelation(current).page(from.confirmedPosition(), maxRows, columns));
    }

    static void requireCompilation(Context context, AuthorizedRelation relation) {
        if (relation.sources().size() != 1 || !relation.splitIndependent()
                || relation.stageGraph().stages().size() != 1 || !relation.stageGraph().transfers().isEmpty()
                || !Sha256Digests.matchesSha256(relation.planBytes(), context.planSha256())) {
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

    @FunctionalInterface
    interface SplitEnumeration {
        void visit(Consumer<ConnectorSplit> visitor);
    }

    /** Own one bounded accumulator; a failed visit/close cannot expose even a partial plan. */
    static DatasetPhysicalSplitPlan prepareIncrementally(Context context, ObjectLocation route, long maxBytes,
            SplitEnumeration enumeration) {
        Objects.requireNonNull(enumeration, "split enumeration");
        var plan = new Accumulator(context, route, maxBytes);
        enumeration.visit(file -> {
            try {
                plan.requireCapacity();
                var descriptor = CanonicalConnectorSplit.from(file);
                plan.add(new QualifiedFile(descriptor));
            } catch (RuntimeException | Error failure) {
                plan.fail();
                throw failure;
            }
        });
        return plan.finish();
    }

    static DatasetPhysicalSplitPlan prepare(Context context, ObjectLocation route, List<QualifiedFile> files) {
        if (files.size() > MAX_SPLITS) throw new IllegalArgumentException("Physical split plan exceeds its bound");
        return replayQualified(context, route, visitor -> files.forEach(visitor));
    }

    @FunctionalInterface
    interface QualifiedEnumeration {
        void visit(Consumer<QualifiedFile> visitor);
    }

    /** Revalidate every saved descriptor under the exact current source context before exposing a plan. */
    static DatasetPhysicalSplitPlan replayQualified(Context context, ObjectLocation route,
            QualifiedEnumeration enumeration) {
        var plan = new Accumulator(context, route, MAX_PLAN_BYTES);
        enumeration.visit(file -> {
            try {
                plan.add(file);
            } catch (RuntimeException | Error failure) {
                plan.fail();
                throw failure;
            }
        });
        return plan.finish();
    }

    static long retainedBytes(QualifiedFile file) {
        return DatasetPhysicalManifest.retainedBytes(file.revision(), file.encoded());
    }

    static String memberId(Context context, QualifiedFile file) {
        return DatasetPhysicalManifest.memberId(context.manifestSha256(), file.revision(), file.encoded());
    }

    private static final class Accumulator {
        private final Context context;
        private final ObjectLocation route;
        private final ExactSourceReadContract.PhysicalLocatorPublication publication;
        private final long limit;
        private final TreeMap<String, QualifiedFile> ordered = new TreeMap<>();
        private final HashSet<String> keys = new HashSet<>();
        private long bytes;
        private boolean failed;

        private Accumulator(Context context, ObjectLocation route, long limit) {
            this.publication = requireRoute(context, route);
            if (limit <= 0 || limit > MAX_PLAN_BYTES) {
                throw new IllegalArgumentException("Invalid physical split plan byte bound");
            }
            this.context = context;
            this.route = route;
            this.limit = limit;
        }

        void fail() { failed = true; }

        void requireCapacity() {
            if (failed) throw new IllegalStateException("Physical split plan has a failed qualification");
            if (ordered.size() >= MAX_SPLITS) {
                throw new IllegalArgumentException("Physical split plan exceeds its bound");
            }
        }

        void add(QualifiedFile file) {
            requireCapacity();
            requireQualified(context, route, publication, file);
            long cost = retainedBytes(file);
            String dedupKey = file.revision().objectKey() + "\0" + file.revision().versionId();
            if (cost > limit - bytes || !keys.add(dedupKey)) {
                throw new IllegalArgumentException("Physical split plan is oversized or repeats an object");
            }
            bytes += cost;
            if (ordered.put(memberId(context, file), file) != null) {
                throw new IllegalArgumentException("Duplicate physical split");
            }
        }

        DatasetPhysicalSplitPlan finish() {
            if (failed) throw new IllegalStateException("Physical split plan has a failed qualification");
            var hash = new DatasetPhysicalManifest.PlanIdentity(context.manifestSha256(), context.schemaSha256(),
                    context.planSha256(), context.qualifiedSource(), context.snapshot(), context.sourceIdentity(),
                    context.catalogSha256(), context.storageScopeSha256()).begin(ordered.size());
            var members = new ArrayList<Member>(ordered.size());
            ordered.forEach((id, file) -> {
                Sha256Digests.updateUtf8Frame(hash, id);
                members.add(new Member(id, file));
            });
            return new DatasetPhysicalSplitPlan(context, HexFormat.of().formatHex(hash.digest()), members);
        }
    }

    /** Metadata-only continuation; independent of application-confirmed physical row progress. */
    public record MetadataCursor(String planSha256, String lastMemberId) {
        public MetadataCursor {
            if (!Sha256Digests.isSha256Hex(planSha256) || !Sha256Digests.isSha256Hex(lastMemberId)) {
                throw new IllegalArgumentException("Invalid exact Dataset metadata cursor");
            }
        }
    }

    /** Bounded opaque member identities; storage descriptors and provider receipts stay server-side. */
    public record MetadataPage(List<String> memberIds, Optional<MetadataCursor> next) {
        public MetadataPage {
            memberIds = List.copyOf(memberIds);
            Objects.requireNonNull(next);
        }
    }

    /** Page an already sealed bounded plan without copying its complete descriptor inventory. */
    public MetadataPage metadataPage(Optional<MetadataCursor> after, int limit) {
        Objects.requireNonNull(after);
        if (limit <= 0 || limit > MAX_METADATA_PAGE) {
            throw new IllegalArgumentException("Invalid Dataset metadata page limit");
        }
        int begin = after.map(cursor -> requireMemberIndex(cursor.planSha256(), cursor.lastMemberId()) + 1)
                .orElse(0);
        int end = Math.min(members.size(), begin + limit);
        var ids = members.subList(begin, end).stream().map(Member::id).toList();
        var next = end < members.size()
                ? Optional.of(new MetadataCursor(sha256, members.get(end - 1).id())) : Optional.<MetadataCursor>empty();
        return new MetadataPage(ids, next);
    }

    /** The first canonical member, or no work for a completely empty exact plan. */
    public Optional<Checkpoint> begin() {
        return initialMember(0);
    }

    /**
     * Resume an application-confirmed checkpoint only in the same complete immutable plan. A confirmed
     * exhausted member advances to the next canonical member; the final one has no further read.
     * This performs no I/O and never authorizes a source or asserts prior member consumption.
     */
    public Optional<Checkpoint> resume(Checkpoint checkpoint) {
        int index = requireMemberIndex(checkpoint.planSha256(), checkpoint.memberId());
        return checkpoint.exhausted() ? initialMember(index + 1) : Optional.of(checkpoint);
    }

    private Optional<Checkpoint> initialMember(int index) {
        if (index >= members.size()) return Optional.empty();
        return Optional.of(new Checkpoint(sha256, members.get(index).id(), -1));
    }

    /** Resolve an opaque member only inside the exact complete plan carried by the checkpoint. */
    public Member requireCheckpoint(Checkpoint checkpoint) {
        return members.get(requireMemberIndex(checkpoint.planSha256(), checkpoint.memberId()));
    }

    private int requireMemberIndex(String planSha256, String memberId) {
        if (!Sha256Digests.equalSha256(sha256, planSha256)) {
            throw new IllegalStateException("Checkpoint belongs to another Dataset plan");
        }
        int low = 0;
        int high = members.size() - 1;
        while (low <= high) {
            int mid = low + (high - low) / 2;
            var member = members.get(mid);
            int order = member.id().compareTo(memberId);
            if (order == 0) return mid;
            if (order < 0) {
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        throw new IllegalStateException("Checkpoint does not address an admitted member");
    }

    static ExactSourceReadContract.PhysicalLocatorPublication requireRoute(Context context, ObjectLocation route) {
        var publication = new ExactSourceReadContract.PhysicalLocatorPublication(
                context.format(), route.profile().type(), route.profile().name(), context.publicationRoot(),
                context.storageScopeSha256());
        var root = java.net.URI.create(publication.tableRoot());
        if (!route.profile().prefix().equals(route.baseKey())
                || !route.profile().bucket().equals(root.getHost())
                || !route.baseKey().equals(root.getPath().substring(1))
                || !Sha256Digests.equalSha256(context.storageScopeSha256(), route.revisionScopeSha256())) {
            throw new IllegalArgumentException("Physical split plan route differs from the immutable publication");
        }
        return publication;
    }

    static void requireQualified(Context context, ObjectLocation route,
            ExactSourceReadContract.PhysicalLocatorPublication publication, QualifiedFile file) {
        requireQualified(context, route, publication, file.descriptor());
    }

    /** Reuse the immutable descriptor already parsed by the caller, preserving all route checks. */
    static void requireQualified(Context context, ObjectLocation route,
            ExactSourceReadContract.PhysicalLocatorPublication publication, DataSplit split) {
        var revision = publication.requireReceipt(split);
        if (!context.qualifiedSource().equals(split.getSourceId())
                || !context.snapshot().equals(split.getSourceSnapshot())
                || !Sha256Digests.matchesSha256(split.getCatalog().toByteArray(), context.catalogSha256())) {
            throw new IllegalArgumentException("Stable cursor split differs from its retained source authority");
        }
        // The protocol's qualified publication checked the original retained receipt and rooted URI.
        // The filesystem independently checks its exact routing/relative path before planning.
        var uri = java.net.URI.create(split.getOpaqueLocation());
        route.requireRevisionPath(revision.provider(), revision);
        if (!route.profile().bucket().equals(uri.getHost())
                || !uri.getPath().substring(1).equals(revision.objectKey())) {
            throw new IllegalArgumentException("Exact revision does not address the physical split object");
        }
    }

}
