package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

/** Private single-version Lance publication reservation under the original settled maintenance run.
 * This port grants neither Worker dispatch nor public COMPACT eligibility. */
@Internal
public interface LanceCompactionAuthority {
    /** Metadata only. The original run must reopen the file inventory under its table term. */
    interface Candidates {
        Optional<Candidate> compactionCandidate(org.pangrova.connector.api.session.ConnectorSession session,
                SourceTableKey key, String registeredTableId, String registeredLocation);
    }

    record Candidate(SourceTableState head, int members) {}

    interface Provider {
        LanceCompactionAuthority lanceCompactionAuthority();
    }

    /** The original recorded run, before any plan fingerprint or V249 stage is allocated. */
    record PlanningAdmission(CompactionPlanningRequest request, SourceSnapshot source, boolean coveredBTree) {
        public PlanningAdmission(CompactionPlanningRequest request, SourceSnapshot source) {
            this(request, source, false);
        }

        public PlanningAdmission {
            Objects.requireNonNull(request);
            Objects.requireNonNull(source);
            var base = source.table();
            var expected = version(base.tableId(), base.version(), base.revision());
            var catalog = request.catalog();
            if (!Admission.isExactAcceptedSource(source)
                    || !Admission.isOriginalSelection(request.table(), expected, source)
                    || !request.run().versionBefore().equals(expected.token()) || !base.key().equals(request.key())
                    || !source.reference().deployment().catalog().equals(catalog.getCatalogName())
                    || !source.reference().deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                    || source.reference().deployment().revision() != catalog.getCatalogRevision()
                    || !source.reference().tenant().equals(request.security().getTenantId())) {
                throw new IllegalArgumentException("Lance planning requires its original recorded run and source");
            }
        }
    }

    /** Immutable original recorded OSS selection; the caller still needs its live maintenance owner. */
    record OssMaintenanceSource(SourceTableKey key, TableIdentity table, String versionToken) {
        public OssMaintenanceSource {
            Objects.requireNonNull(key);
            Objects.requireNonNull(table);
            if (!"LANCE".equals(table.format()) || !table.hasFormatUuid()
                    || !usesOss(table)
                    || versionToken == null || versionToken.isBlank()) {
                throw new IllegalArgumentException("Expected an admitted original OSS maintenance source");
            }
        }

        /** Match only the current exact catalog head locked by the existing maintenance catalog. */
        public void requireCurrent(SourceTableState head) {
            if (head == null || head.version() <= 0 || !key.equals(head.key())
                    || !table.formatTableUuid().equals(head.tableId()) || !table.location().equals(head.datasetUri())
                    || !table.schemaFingerprint().equals(HexFormat.of().formatHex(head.schemaSha256()))
                    || !versionToken.equals(version(head.tableId(), head.version(), head.revision()).token())) {
                throw new IllegalStateException("Original OSS maintenance selection is no longer current");
            }
        }
    }

    /** Resolve the provider from the original admitted table location, not from a fresh serving lookup. */
    static boolean usesOss(TableIdentity table) {
        return StorageObjectScope.remoteProvider(table.location()).filter(StorageType.OSS::equals).isPresent();
    }

    /** Discover only the current sealed source of an independently registered maintenance table. */
    default Optional<SourceSnapshot> findOriginalOssMaintenanceHead(
            SourceTableKey key, String registeredTableId, String registeredLocation) {
        return Optional.empty();
    }

    /** The single read-only maintenance source and its exact observer or write seal. */
    record SealedOssMaintenanceSource(SourceSnapshot snapshot, AcceptedSourceClosure closure) {
        public SealedOssMaintenanceSource {
            Objects.requireNonNull(snapshot);
            Objects.requireNonNull(closure);
            if (!snapshot.reference().datasetUri().startsWith("oss://")
                    || !SourceRetentionIdentity.from(snapshot.reference()).equals(closure.publication())) {
                throw new IllegalArgumentException("OSS maintenance closure differs from its original publication");
            }
        }
    }

    /** Reopen the current OSS maintenance source; not a public snapshot, file or retention grant. */
    default SealedOssMaintenanceSource reopenOriginalOssMaintenanceSource(OssMaintenanceSource requested) {
        throw new UnsupportedOperationException("Original OSS maintenance source is not installed");
    }

    /** Bounded complete metadata-only original source before V249. No stage, mutation or read grant is allocated. */
    StageSource openPlanningSource(PlanningAdmission admission);

    /** The coordinator resolves this only for the independently authenticated original registered Worker. */
    default AssignedPlanningSource openAssignedPlanningSource(PlanningAdmission admission,
            LanceRecordedPlanningCommand locator, LanceOrdinaryRewriteGroup.Profile profile,
            String registeredWorkerId, WorkerExecutionIdentity registeredWorker) {
        return openAssignedPlanningSource(admission, locator, profile,
                new LanceCompactionFinalWorkerLease.Target(registeredWorkerId, registeredWorker));
    }

    default AssignedPlanningSource openAssignedPlanningSource(PlanningAdmission admission,
            LanceRecordedPlanningCommand locator, LanceOrdinaryRewriteGroup.Profile profile,
            LanceCompactionFinalWorkerLease.Target worker) {
        throw new UnsupportedOperationException("Original recorded Lance planning issuance is unavailable");
    }

    /** Read-only projection of the original source and exact previously committed journal entry. */
    record AssignedPlanningSource(StageSource source, TaskAdmissionSealRequest seal) {
        public AssignedPlanningSource {
            Objects.requireNonNull(source);
            Objects.requireNonNull(seal);
        }

        /** Decode the original journal entry without transferring transport ownership to the catalog store. */
        public static AssignedPlanningSource fromJournal(StageSource source, byte[] stored,
                LanceRecordedPlanningCommand locator, ExecutionAnchor owner,
                LanceCompactionFinalWorkerLease.Target worker, long exactDeadline) {
            final TaskAdmissionSealRequest original;
            try {
                original = TaskAdmissionSealRequest.parseFrom(stored);
            } catch (IOException failure) {
                throw new IllegalStateException("Malformed original Lance planning journal seal", failure);
            }
            var attempt = original.getAttempt();
            var issued = attempt.getExecutionOwner();
            if (!worker.identity().toProto().equals(attempt.getWorkerExecutionIdentity())
                    || !owner.ownerId().equals(issued.getOwnerId())
                    || !owner.ownerIncarnation().equals(issued.getOwnerIncarnation())
                    || owner.fencingToken() != issued.getFencingToken()) {
                throw new IllegalStateException("Lance planner journal differs from its exact registered owner");
            }
            locator.requireSeal(original, exactDeadline);
            return new AssignedPlanningSource(source, original);
        }
    }

    /** Original accepted complete source plus the same Worker physical output session. No public qualification. */
    Stage openStage(Admission admission, CompactionStageRequest request);

    /** Bounded complete original source, not a selected read partition or an IO grant. */
    final class StageSource {
        private static final int MAX_WIRE_BYTES = 2 * 1024 * 1024;
        private final AcceptedSourceSnapshotRef accepted;
        private final List<LanceReadObjectReceipt> orderedReceipts;
        private final String completeMembershipSha256;
        private final IndexRoster indexRoster;
        private final Set<UUID> originalSegments;
        private final Set<String> originalIndexPaths;

        private StageSource(AcceptedSourceSnapshotRef accepted, List<LanceReadObjectReceipt> orderedReceipts,
                String completeMembershipSha256, IndexRoster indexRoster, OriginalMembers original) {
            this.accepted = accepted;
            this.orderedReceipts = List.copyOf(orderedReceipts);
            this.completeMembershipSha256 = completeMembershipSha256;
            this.indexRoster = Objects.requireNonNull(indexRoster);
            this.originalSegments = Set.copyOf(original.segments());
            this.originalIndexPaths = original.paths();
        }

        /** One covered logical BTree. Its first canonical UUID anchors the digest of all physical members. */
        public record BTreeContributor(UUID segment, int fieldId, String membershipSha256) {
            private static final int DIGEST_BYTES = 32;
            private static final int NATIVE_EVIDENCE_BYTES = 2 * Long.BYTES + Integer.BYTES + DIGEST_BYTES;

            public BTreeContributor {
                Objects.requireNonNull(segment);
                if ((segment.getMostSignificantBits() == 0 && segment.getLeastSignificantBits() == 0) || fieldId < 0) {
                    throw new IllegalArgumentException("Invalid original BTree identity");
                }
                Sha256Digests.requireSha256(membershipSha256, "original BTree object roster");
            }

            /** Fixed Native ABI bytes: UUID, big-endian stable field, then the roster digest. */
            public byte[] nativeEvidence() {
                return ByteBuffer.allocate(NATIVE_EVIDENCE_BYTES).putLong(segment.getMostSignificantBits())
                        .putLong(segment.getLeastSignificantBits()).putInt(fieldId)
                        .put(HexFormat.of().parseHex(membershipSha256)).array();
            }

            /** Decode the verified Native planner's bounded contributor identity. */
            public static BTreeContributor reopenNative(byte[] bytes) {
                if (bytes.length != NATIVE_EVIDENCE_BYTES) {
                    throw new IllegalArgumentException("Invalid original Native BTree evidence");
                }
                var wire = ByteBuffer.wrap(bytes);
                var id = new UUID(wire.getLong(), wire.getLong());
                int field = wire.getInt();
                var digest = new byte[DIGEST_BYTES];
                wire.get(digest);
                return new BTreeContributor(id, field, HexFormat.of().formatHex(digest));
            }
        }

        /** The Native count is the number of logical indices, independent of physical segment count. */
        record IndexRoster(List<BTreeContributor> entries) {
            IndexRoster {
                entries = List.copyOf(entries);
                if (entries.size() > 1) {
                    throw new IllegalArgumentException("The current Lance maintenance cohort admits at most one index");
                }
            }

            String digest(String acceptedMembershipSha256) {
                Sha256Digests.requireSha256(acceptedMembershipSha256, "original source membership");
                var digest = Sha256Digests.sha256();
                Sha256Digests.updateUtf8Frame(digest, "pangrova-lance-compaction-index-roster-v1");
                Sha256Digests.updateUtf8Frame(digest, acceptedMembershipSha256);
                Sha256Digests.updateUtf8Frame(digest, Integer.toString(entries.size()));
                for (var entry : entries) {
                    Sha256Digests.updateUtf8Frame(digest, "BTREE");
                    Sha256Digests.updateUtf8Frame(digest, Integer.toString(entry.fieldId()));
                    Sha256Digests.updateUtf8Frame(digest, entry.segment().toString());
                    Sha256Digests.updateUtf8Frame(digest, entry.membershipSha256());
                }
                return HexFormat.of().formatHex(digest.digest());
            }
        }

        /** Freeze only a contributor from the independently reopened current original accepted publication. */
        StageSource withOriginalBTree(LanceScalarIndexEvidence.AcceptedCoverage coverage) {
            Objects.requireNonNull(coverage);
            var source = SourceSnapshotCodec.decode(accepted, accepted.getCatalog());
            if (btreeContributor().isPresent() || !source.datasetUri().startsWith("s3://")
                    || !SourceRetentionIdentity.from(source).equals(coverage.publication())
                    || !coverage.residualSha256().isEmpty()) {
                throw new IllegalArgumentException("BTree rewrite requires the original fully covered publication");
            }
            var original = retainedBTreeMembers();
            if (!original.segments().equals(coverage.segments())) {
                throw new IllegalArgumentException("BTree segments differ from the original accepted coverage");
            }
            coverage.requireOriginalMembers(original.members());
            return withBTree(original.contributor(source, coverage.fieldId()), original);
        }

        /** Reopen an authenticated planning projection; the sealed locator checks its full scope separately. */
        StageSource reopenOriginalBTree(BTreeContributor evidence) {
            var source = SourceSnapshotCodec.decode(accepted, accepted.getCatalog());
            var original = retainedBTreeMembers();
            if (btreeContributor().isPresent() || !source.datasetUri().startsWith("s3://")
                    || !original.contributor(source, evidence.fieldId()).equals(evidence)) {
                throw new IllegalArgumentException("BTree receipt roster differs from its sealed original");
            }
            return withBTree(evidence, original);
        }

        private StageSource withBTree(BTreeContributor contributor, OriginalMembers original) {
            return new StageSource(accepted, orderedReceipts,
                    completeMembershipSha256, new IndexRoster(List.of(contributor)), original);
        }

        boolean singleIndexSegment() { return originalSegments.size() == 1; }
        boolean ownsOriginalSegment(UUID id) { return originalSegments.contains(id); }
        boolean originalIndexMember(String path) { return originalIndexPaths.contains(path); }

        private record OriginalMembers(List<UUID> segments, List<CatalogObjectMembership.ExactReceipt> members,
                Set<String> paths) {
            BTreeContributor contributor(AcceptedSourceSnapshot source, int fieldId) {
                return new BTreeContributor(segments.get(0), fieldId, btreeDigest(source, members));
            }
        }

        private OriginalMembers retainedBTreeMembers() {
            var scoped = new ArrayList<CatalogObjectMembership.ExactReceipt>();
            var segments = new HashSet<UUID>();
            var paths = new HashSet<String>();
            for (var member : orderedReceipts.subList(1, orderedReceipts.size())) {
                var path = member.getRelativePath();
                if (!path.startsWith("_indices/")) continue;
                int end = path.indexOf('/', "_indices/".length());
                if (end < 0 || !path.substring(end + 1).matches("[A-Za-z0-9_.=-]+[.]lance")
                        || !paths.add(path) || paths.size() > LanceCompactionIndexCandidate.MAX_FILES) {
                    throw new IllegalArgumentException("BTree rewrite has an unqualified index member");
                }
                var spelling = path.substring("_indices/".length(), end);
                var segment = UUID.fromString(spelling);
                if (!segment.toString().equals(spelling) || segment.equals(new UUID(0, 0))) {
                    throw new IllegalArgumentException("BTree rewrite has a noncanonical physical segment");
                }
                segments.add(segment);
                scoped.add(NativeDatasetReadReceiptCodec.decodeObject(accepted.getDatasetUri(), member));
            }
            if (segments.size() != 1 && segments.size() != 3) {
                throw new IllegalArgumentException("BTree rewrite requires one or three original physical segments");
            }
            // UUID.compareTo orders signed longs and can select the wrong Native anchor.
            return new OriginalMembers(segments.stream().sorted(Comparator.comparing(UUID::toString)).toList(),
                    List.copyOf(scoped), Set.copyOf(paths));
        }

        private static String btreeDigest(AcceptedSourceSnapshot source,
                List<CatalogObjectMembership.ExactReceipt> members) {
            var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
            long bytes = 0;
            for (var member : members) {
                long extent = member.revision().sizeBytes();
                if (extent <= 0 || extent > LanceScalarIndexProposal.MAX_INDEX_BYTES - bytes) {
                    throw new IllegalArgumentException("BTree rewrite exceeds its original index bound");
                }
                bytes += extent;
            }
            var required = members.stream().map(member ->
                    new CatalogObjectMembership.Required(member.uri(), member.revision().sizeBytes()));
            return CatalogObjectMembership.verifyExact(scope, required.iterator(), members.iterator()).digest(scope);
        }

        /** Original run-level metadata inventory, under the original catalog admission. */
        public static StageSource complete(AcceptedSourceSnapshot reference, CompactionPlanningRequest request,
                AcceptedSourceClosure closure, List<CatalogObjectMembership.ExactReceipt> data) {
            return complete(reference, request.catalog(), closure, data);
        }

        /** Previously issued stage inventory, under that same original catalog admission. */
        public static StageSource complete(AcceptedSourceSnapshot reference, CompactionStageRequest request,
                AcceptedSourceClosure closure, List<CatalogObjectMembership.ExactReceipt> data) {
            return complete(reference, request.catalogBinding(), closure, data);
        }

        /** Only the actual original stage authority supplies the complete durable closure. */
        private static StageSource complete(AcceptedSourceSnapshot reference, CatalogExecutionBinding binding,
                AcceptedSourceClosure closure, List<CatalogObjectMembership.ExactReceipt> data) {
            Objects.requireNonNull(reference);
            Objects.requireNonNull(closure);
            data = List.copyOf(data);
            if (!SourceRetentionIdentity.from(reference).equals(closure.publication())
                    || data.isEmpty() || data.size() != closure.dataObjects()
                    || data.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
                throw new IllegalArgumentException("Ordinary maintenance source exceeds its complete original cohort");
            }
            var scope = new CatalogObjectMembership.Scope(reference.exactRevisionScopeSha256(),
                    reference.datasetUri());
            var manifest = closure.manifest().toMembershipReceipt(scope);
            if (!manifest.uri().equals(reference.datasetUri() + "/" + reference.manifestRelativePath())
                    || manifest.bytes() != reference.manifestSize()
                    || !Sha256Digests.equalSha256(manifest.sha256(),
                            HexFormat.of().formatHex(reference.manifestSha256()))) {
                throw new IllegalArgumentException("Ordinary maintenance manifest differs from the original source");
            }
            var membership = CatalogObjectMembership.verifyExact(scope, data.stream()
                    .map(member -> new CatalogObjectMembership.Required(member.uri(), member.revision().sizeBytes()))
                    .iterator(), data.iterator());
            if (membership.objectCount(scope) != closure.dataObjects()
                    || !Sha256Digests.equalSha256(membership.digest(scope), closure.dataMembershipSha256())) {
                throw new IllegalArgumentException(
                        "Ordinary maintenance receipts differ from the complete original seal");
            }
            var accepted = SourceSnapshotCodec.encode(reference, binding);
            var ordered = encodeOrdered(reference, closure, data);
            if (accepted.getSerializedSize() > MAX_WIRE_BYTES) {
                throw new IllegalArgumentException("Ordinary maintenance wire source exceeds its bound");
            }
            return new StageSource(accepted, ordered, closure.dataMembershipSha256(), new IndexRoster(List.of()),
                    new OriginalMembers(List.of(), List.of(), Set.of()));
        }

        private static List<LanceReadObjectReceipt> encodeOrdered(AcceptedSourceSnapshot reference,
                AcceptedSourceClosure closure, List<CatalogObjectMembership.ExactReceipt> data) {
            var ordered = new ArrayList<LanceReadObjectReceipt>(data.size() + 1);
            ordered.add(NativeDatasetReadReceiptCodec.encodeObject(reference.datasetUri(), closure.manifest()));
            int paths = 0;
            int bytes = 0;
            for (var member : data) {
                var encoded = NativeDatasetReadReceiptCodec.encodeObject(reference.datasetUri(), member);
                paths = Math.addExact(paths, encoded.getRelativePath().length());
                if (member.uri().equals(closure.manifest().uri())
                        || paths > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES) {
                    throw new IllegalArgumentException("Ordinary maintenance source paths exceed the original bound");
                }
                ordered.add(encoded);
            }
            for (var member : ordered) bytes = Math.addExact(bytes, member.getSerializedSize());
            if (bytes > MAX_WIRE_BYTES) {
                throw new IllegalArgumentException("Ordinary maintenance wire source exceeds its bound");
            }
            return ordered;
        }

        public AcceptedSourceSnapshotRef accepted() { return accepted; }
        /** Original manifest first, then all original ASCII-ordered object receipts. */
        public List<LanceReadObjectReceipt> orderedReceipts() { return orderedReceipts; }
        public String completeMembershipSha256() { return completeMembershipSha256; }
        /** The same bounded original index roster crosses Java Native calls for both roles. */
        public byte[] nativeIndexRoster() {
            return encodeNativeIndexRoster(btreeContributor());
        }

        /** Encodes the verified zero-or-one BTree source without granting a new qualification. */
        public static byte[] encodeNativeIndexRoster(Optional<BTreeContributor> contributor) {
            byte[] entry = contributor.map(BTreeContributor::nativeEvidence).orElseGet(() -> new byte[0]);
            return ByteBuffer.allocate(2 + entry.length).put((byte) 1)
                    .put((byte) (contributor.isPresent() ? 1 : 0)).put(entry).array();
        }

        /** Decodes only the canonical envelope; the old nullable scalar wire is not accepted. */
        static Optional<BTreeContributor> reopenNativeIndexRoster(byte[] bytes) {
            if (bytes == null || bytes.length < 2 || bytes[0] != 1) {
                throw new IllegalArgumentException("Invalid original Native index roster version");
            }
            if (bytes[1] == 0 && bytes.length == 2) return Optional.empty();
            if (bytes[1] == 1 && bytes.length == 2 + BTreeContributor.NATIVE_EVIDENCE_BYTES) {
                return Optional.of(BTreeContributor.reopenNative(Arrays.copyOfRange(bytes, 2, bytes.length)));
            }
            throw new IllegalArgumentException("Invalid original Native index roster count or extent");
        }

        public Optional<BTreeContributor> btreeContributor() {
            return indexRoster.entries().stream().findFirst();
        }
    }

    record Stage(StageSource source, MaintenanceStageObjectAuthority.Session objects) {
        public Stage {
            Objects.requireNonNull(source);
            Objects.requireNonNull(objects);
        }
    }

    /** Actual zero-group SDK plan before settlement; no physical object or successor version is allocated. */
    record NoRewrite(Admission admission, CompactionPlanningRequest request, LanceOrdinaryPlanResult.Prepared prepared,
            CompactionPlanPage empty) {
        public NoRewrite {
            Objects.requireNonNull(admission);
            Objects.requireNonNull(request);
            Objects.requireNonNull(prepared);
            Objects.requireNonNull(empty);
            var plan = admission.plan();
            if (!request.run().equals(plan.run()) || !request.budget().equals(plan.budget())
                    || !request.table().equals(plan.table()) || !request.principal().equals(admission.principal())
                    || !request.key().equals(admission.source().table().key())
                    || !request.table().location().equals(admission.source().reference().datasetUri())) {
                throw new IllegalArgumentException(
                        "Empty Lance plan differs from the original recorded run and source");
            }
            org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(request.table().location());
            prepared.requireNoRewrite(plan, empty);
        }
    }

    /** Complete only the exact settled original empty page from the qualified Native planner. */
    void completeNoRewrite(NoRewrite original);

    /** Historical stage evidence, under the current original run; never reopens a live Worker stage. */
    MaintenanceStageObjectAuthority.Settled reopenSettledStageObjects(Admission admission, long pageOrdinal,
            CompactionStage.Receipt receipt);

    /** Candidate reservation only after every original settled stage has its exact physical result and receipts. */
    SourcePublicationReservation reserveVerifiedPublication(Admission admission,
            CompactionMaintenance.SettlementSource settlements);

    long MAX_FINAL_METADATA_BYTES = 8L * 1024 * 1024;

    /** The same original complete maintenance run owns the two frozen final SDK metadata objects. */
    FinalPublication openPublicationObjects(Admission admission, CompactionMaintenance.SettlementSource settlements);

    /** A qualified dispatch proposal; the catalog independently reopens its own current admission and source. */
    record FinalizationDispatch(Admission admission, SourcePublicationReservation reservation,
            CompactionPlanningRequest request, LanceOrdinaryRewriteGroup.Profile profile,
            LanceCompactionFinalWorkerLease lease, URI privateEndpoint,
            Optional<LanceCompactionFinalWorkerLease> originalProducer) {
        public FinalizationDispatch {
            Objects.requireNonNull(admission);
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(request);
            Objects.requireNonNull(profile);
            Objects.requireNonNull(lease);
            Objects.requireNonNull(privateEndpoint);
            Objects.requireNonNull(originalProducer);
            requireOriginalWorkerPair(lease, originalProducer);
            requirePrivateFinalizationEndpoint(privateEndpoint);
        }
    }

    /** Applies the same qualified Worker-pair check before either side uses a dispatch. */
    static void requireOriginalWorkerPair(LanceCompactionFinalWorkerLease lease,
            Optional<LanceCompactionFinalWorkerLease> originalProducer) {
        boolean readingBack = lease.role() == LanceFinalizationRole.OBSERVER;
        if (readingBack != originalProducer.isPresent() || originalProducer.filter(producer ->
                producer.role() != LanceFinalizationRole.PRODUCER
                        || !producer.owner().equals(lease.owner())
                        || producer.controlEpoch() != lease.controlEpoch()
                        || producer.deadlineEpochMs() != lease.deadlineEpochMs()
                        || producer.memoryBytes() != lease.memoryBytes()
                        || !Objects.equals(producer.indexedContributor(), lease.indexedContributor())
                        || !producer.producer().equals(lease.producer())
                        || !producer.observer().equals(lease.observer())).isPresent()) {
            throw new IllegalArgumentException("Lance finalization changed the original Worker pair");
        }
    }

    /** Applies the original private HTTPS endpoint shape check to dispatch and wire input. */
    static void requirePrivateFinalizationEndpoint(URI privateEndpoint) {
        if (!"https".equals(privateEndpoint.getScheme()) || privateEndpoint.getHost() == null
                || privateEndpoint.getPort() <= 0 || privateEndpoint.getUserInfo() != null
                || privateEndpoint.getQuery() != null || privateEndpoint.getFragment() != null) {
            throw new IllegalArgumentException("Lance finalization requires its original private Worker endpoint");
        }
    }

    /** Durable issuance, not a private transport grant; only a previously stored join may be reopened. */
    record FinalizationIssued(SourcePrepareInvocation invocation, Optional<String> joinedSha256) {
        public FinalizationIssued {
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(joinedSha256).ifPresent(value ->
                    Sha256Digests.requireSha256(value, "joined Native response"));
        }
    }

    /**
     * Reads the existing final role assignment, or binds a previously unassigned exact publication once.
     * Merely reading cannot enroll any Worker or allocate another publication.
     */
    Optional<LanceCompactionFinalAssignment> finalAssignment(Admission admission,
            SourcePublicationReservation reservation, CompactionPlanningRequest request,
            Optional<LanceCompactionFinalAssignment> proposal);

    /** Issue or reopen one exact final Worker role, without publishing or replacing any object. */
    FinalizationIssued issueFinalization(FinalizationDispatch request);

    /** Reopens only a previously issued invocation for the authenticated Worker. Never allocates or joins a role. */
    default FinalizationIssued reopenFinalization(FinalizationDispatch request, SourcePrepareInvocation offered,
            String registeredWorker, WorkerExecutionIdentity live) {
        return reopenFinalization(request, offered, new LanceCompactionFinalWorkerLease.Target(registeredWorker, live));
    }

    FinalizationIssued reopenFinalization(FinalizationDispatch request, SourcePrepareInvocation offered,
            LanceCompactionFinalWorkerLease.Target worker);

    /** Reopens the original invocation by its credential-free locator and existing live Worker identity. */
    default FinalizationIssued reopenFinalization(FinalizationDispatch request, LanceCompactionFinalCommand locator,
            String registeredWorker, WorkerExecutionIdentity live) {
        return reopenFinalization(request, locator, new LanceCompactionFinalWorkerLease.Target(registeredWorker, live));
    }

    FinalizationIssued reopenFinalization(FinalizationDispatch request, LanceCompactionFinalCommand locator,
            LanceCompactionFinalWorkerLease.Target worker);

    /** Records the original producer reply; an observer is joined only in the publication transaction. */
    default FinalizationIssued joinFinalization(FinalizationDispatch request, LanceCompactionFinalJoin joined,
            String registeredWorker, WorkerExecutionIdentity live, FinalizationDrain drain) {
        return joinFinalization(request, joined, new LanceCompactionFinalWorkerLease.Target(registeredWorker, live), drain);
    }

    FinalizationIssued joinFinalization(FinalizationDispatch request, LanceCompactionFinalJoin joined,
            LanceCompactionFinalWorkerLease.Target worker, FinalizationDrain drain);

    /** Actual independently authenticated release of the original Native finalization Worker, not a logical task result. */
    record FinalizationDrain(TaskAdmissionSealRequest seal, TaskReport release) {
        public FinalizationDrain {
            Objects.requireNonNull(seal);
            Objects.requireNonNull(release);
            if (!seal.getAttempt().equals(release.getAttempt())
                    || release.getState() != TaskState.TASK_STATE_CANCELLED
                    || release.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED
                    || release.getExecutionDrainState()
                            != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                    || !LanceCompactionFinalCommand.JOINED_CODE.equals(release.getError().getCode())
                    || !CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(release).equals(release)) {
                throw new IllegalArgumentException("Lance finalization requires actual original Native release");
            }
        }

        public void requireOriginal(SourcePrepareInvocation original, LanceCompactionFinalWorkerLease role) {
            LanceCompactionFinalCommand.from(role.role(), original)
                    .requireSeal(seal, role);
        }

        public byte[] releaseBytes() { return release.toByteArray(); }

        /** Compares against the exact stored issuance, retaining protobuf equality semantics. */
        public void requireJournal(byte[] stored, LanceCompactionFinalCommand locator,
                LanceCompactionFinalWorkerLease lease) {
            if (!seal.equals(journalSeal(stored, locator, lease))) {
                throw new IllegalArgumentException("Finalization release differs from its original Coordinator journal");
            }
        }

        /** Reopens the original release without exposing wire types to catalog persistence. */
        public static FinalizationDrain fromJournal(byte[] storedSeal, byte[] storedRelease,
                LanceCompactionFinalCommand locator, LanceCompactionFinalWorkerLease lease) {
            try {
                return new FinalizationDrain(journalSeal(storedSeal, locator, lease),
                        TaskReport.parseFrom(storedRelease));
            } catch (IOException failure) {
                throw new IllegalStateException("Invalid durable original Lance finalization release", failure);
            }
        }

        private static TaskAdmissionSealRequest journalSeal(byte[] stored, LanceCompactionFinalCommand locator,
                LanceCompactionFinalWorkerLease lease) {
            try {
                var original = TaskAdmissionSealRequest.parseFrom(stored);
                locator.requireSeal(original, lease);
                return original;
            } catch (IOException failure) {
                throw new IllegalStateException("Invalid original Lance finalization task seal", failure);
            }
        }
    }

    /** Retains a bounded witness only after the original authenticated Worker and physical exit were verified. */
    default void retainFinalObservation(FinalizationDispatch dispatch, SourcePrepareInvocation issued,
            CompactionMaintenance.SettlementSource settlements, LanceCompactionFinalJoin observation,
            String registeredWorker, WorkerExecutionIdentity live, FinalizationDrain drain) {
        retainFinalObservation(dispatch, issued, settlements, observation,
                new LanceCompactionFinalWorkerLease.Target(registeredWorker, live), drain);
    }

    void retainFinalObservation(FinalizationDispatch dispatch, SourcePrepareInvocation issued,
            CompactionMaintenance.SettlementSource settlements, LanceCompactionFinalJoin observation,
            LanceCompactionFinalWorkerLease.Target worker, FinalizationDrain drain);

    /** Reopens the original retained observation from catalog receipts without sending a physical task. */
    Optional<LanceCompactionFinalJoin> reopenFinalObservation(FinalizationDispatch dispatch,
            SourcePrepareInvocation issued, CompactionMaintenance.SettlementSource settlements);

    /** Verified observer and format-owned replacement; the catalog reopens all persisted members before adopting. */
    record FinalizationAdoption(FinalizationDispatch dispatch, CompactionMaintenance.SettlementSource settlements,
            LanceCompactionFinalJoin joined, String workerId, WorkerExecutionIdentity worker, SourceTableState next) {
        public LanceCompactionFinalWorkerLease.Target authenticatedTarget() {
            return new LanceCompactionFinalWorkerLease.Target(workerId, worker);
        }

        public FinalizationAdoption {
            Objects.requireNonNull(dispatch);
            Objects.requireNonNull(settlements);
            Objects.requireNonNull(joined);
            Objects.requireNonNull(worker);
            Objects.requireNonNull(next);
            if (workerId == null || workerId.isBlank()
                    || dispatch.lease().role() != LanceFinalizationRole.OBSERVER
                    || !(joined.outcome() instanceof LanceCompactionFinalJoin.Observation)) {
                throw new IllegalArgumentException("Lance compaction adoption requires the actual original observer");
            }
        }
    }

    /** Join the exact observer, seal receipts, CAS HEAD and finish the original run in one transaction. */
    SourceSnapshot adoptFinalization(FinalizationAdoption adoption);

    /** No provider or SDK permission is conveyed; this is only the original bounded physical receipt session. */
    record FinalPublication(SourcePublicationReservation reservation, Instant startedAt,
            MaintenanceStageObjectAuthority.Session objects,
            Supplier<List<MaintenanceStageObjectAuthority.Recorded>> originalInventory) {
        public FinalPublication {
            Objects.requireNonNull(objects);
            Objects.requireNonNull(originalInventory);
            FinalIdentity.from(reservation, startedAt);
        }

        /** One immutable publication per original run; the complete settlement fingerprint remains the SDK tag. */
        public UUID transactionId() { return identity().transactionId(); }

        /** The exact original persisted time and transaction are used for preparation, observation and retry. */
        public FinalIdentity identity() { return FinalIdentity.from(reservation, startedAt); }

        /** Read-only replay: no new durable rows or provider requests are issued here. */
        public List<MaintenanceStageObjectAuthority.Recorded> reopenOriginalOutputs() {
            return reopenFinalOutputs(objects, originalInventory);
        }

        /** Match observed metadata to the same physical receipt slots before attempting original catalog CAS. */
        public FinalMetadataReceipts verifyMetadata(CatalogObjectMembership.ExactReceipt observedManifest,
                CatalogObjectMembership.ExactReceipt observedTransaction) {
            Objects.requireNonNull(observedManifest);
            Objects.requireNonNull(observedTransaction);
            return verifyMetadataPair(Optional.of(observedManifest), Optional.of(observedTransaction));
        }

        /** Reads the authoritative pair once under the live original fence. */
        public FinalMetadataReceipts reopenVerifiedMetadata() {
            return verifyMetadataPair(Optional.empty(), Optional.empty());
        }

        /** Read the original verified pair and INDEX outputs under the same exact publication fence. */
        IndexedFinalReceipts verifyIndexedMetadata(LanceCompactionIndexCandidate.CompleteInventory proposal,
                List<CatalogObjectMembership.ExactReceipt> observed) {
            return verifyIndexedMetadata(proposal, reopenOriginalOutputs(), observed);
        }

        /** After restart, rebuild the indexed proof from original slots and independent observations. */
        public IndexedFinalReceipts reopenVerifiedIndexedMetadata(StageSource source,
                List<CatalogObjectMembership.ExactReceipt> observed) {
            var originalSource = source.accepted();
            if (!originalSource.equals(SourceSnapshotCodec.encode(reservation.baseSnapshot().orElseThrow(),
                    originalSource.getCatalog()))) {
                throw new IllegalArgumentException("Indexed recovery requires its original accepted source");
            }
            var original = reopenOriginalOutputs();
            var proposal = LanceCompactionIndexCandidate.reopen(source, identity(), original.stream()
                    .map(row -> row.slot().output()).toList());
            return verifyIndexedMetadata(proposal, original, observed);
        }

        private IndexedFinalReceipts verifyIndexedMetadata(LanceCompactionIndexCandidate.CompleteInventory proposal,
                List<MaintenanceStageObjectAuthority.Recorded> original,
                List<CatalogObjectMembership.ExactReceipt> observed) {
            var identity = identity();
            if (!identity.equals(proposal.index().finalIdentity())) {
                throw new IllegalArgumentException("Indexed outputs belong to a different final publication");
            }
            var verified = proposal.requireVerifiedSlots(original);
            String digest = proposal.verifyJoined(verified, observed);
            var manifest = identity.requireObject(verified, identity.manifestUri(), Optional.empty());
            var transaction = identity.requireObject(verified, identity.transactionUri(), Optional.empty());
            var indexes = verified.stream().filter(receipt ->
                    !receipt.uri().equals(identity.manifestUri()) && !receipt.uri().equals(identity.transactionUri()))
                    .toList();
            var pair = new FinalMetadataReceipts(reservation.base().key(), reservation.base().revision(),
                    reservation.baseSnapshot().orElseThrow(), identity, manifest, transaction);
            objects.requireActive();
            return new IndexedFinalReceipts(pair, indexes, digest, proposal.index());
        }

        private FinalMetadataReceipts verifyMetadataPair(
                Optional<CatalogObjectMembership.ExactReceipt> observedManifest,
                Optional<CatalogObjectMembership.ExactReceipt> observedTransaction) {
            return reopenFinalMetadata(reservation.base().key(), reservation.base().revision(),
                    reservation.baseSnapshot().orElseThrow(), identity(), objects::requireActive,
                    objects::verifiedOutputs, observedManifest, observedTransaction);
        }
    }

    /** Original physically verified outputs; does not itself publish or qualify an indexed snapshot. */
    final class IndexedFinalReceipts {
        private final FinalMetadataReceipts metadata;
        private final List<CatalogObjectMembership.ExactReceipt> indexMembers;
        private final String inventorySha256;
        private final LanceCompactionIndexCandidate index;

        private IndexedFinalReceipts(FinalMetadataReceipts metadata,
                List<CatalogObjectMembership.ExactReceipt> indexMembers, String inventorySha256,
                LanceCompactionIndexCandidate index) {
            this.metadata = metadata;
            this.indexMembers = List.copyOf(indexMembers);
            this.inventorySha256 = inventorySha256;
            this.index = index;
        }

        public UUID successor() { return index.successor(); }
        StageSource.BTreeContributor originalContributor() { return index.original(); }
        public int fieldId() { return index.original().fieldId(); }
        public FinalMetadataReceipts metadata() { return metadata; }
        public List<CatalogObjectMembership.ExactReceipt> indexMembers() { return indexMembers; }
        public String inventorySha256() { return inventorySha256; }
    }

    /** Read-only slot evidence to hand to Native, not an independently observed result. */
    record IndexedObserverInput(FinalMetadataReceipts metadata, UUID successor, int fieldId,
            List<CatalogObjectMembership.ExactReceipt> members) {
        public IndexedObserverInput {
            Objects.requireNonNull(metadata);
            Objects.requireNonNull(successor);
            members = List.copyOf(members);
        }

        /** Manifest, transaction, then the canonical exact successor member order. */
        public List<LanceReadObjectReceipt> observationReceipts() {
            var receipts = new java.util.ArrayList<>(metadata.observationReceipts());
            for (var member : members) {
                receipts.add(NativeDatasetReadReceiptCodec.encodeObject(metadata.identity().root(), member));
            }
            return List.copyOf(receipts);
        }

        /** Preserve exact provider versions after Native has independently validated this successor. */
        public LanceCompactionFinalJoin.ObservedIndex joinedIndex() {
            var receipts = new java.util.ArrayList<>(members);
            receipts.add(metadata.manifest());
            receipts.add(metadata.transaction());
            receipts.sort(java.util.Comparator.comparing(CatalogObjectMembership.ExactReceipt::uri));
            return new LanceCompactionFinalJoin.ObservedIndex(successor, fieldId, receipts);
        }
    }

    /** Read-only Worker evidence; no publication reservation or slot mutation crosses this boundary. */
    static FinalMetadataReceipts reopenObservedMetadata(SourceTableKey key, LanceFinalizationReadPlan readPlan,
            FinalIdentity identity, Runnable requireCurrent,
            Supplier<List<CatalogObjectMembership.ExactReceipt>> readVerified) {
        var source = readPlan.source();
        if (!key.tenant().equals(source.tenant())) {
            throw new IllegalArgumentException("Observer metadata is outside the original accepted tenant");
        }
        identity.requireOriginalTargets(readPlan);
        return reopenFinalMetadata(key, readPlan.tableRevision(), source, identity, requireCurrent, readVerified,
                Optional.empty(), Optional.empty());
    }

    private static FinalMetadataReceipts reopenFinalMetadata(SourceTableKey key, long tableRevision,
            AcceptedSourceSnapshot source, FinalIdentity identity, Runnable requireCurrent,
            Supplier<List<CatalogObjectMembership.ExactReceipt>> readVerified,
            Optional<CatalogObjectMembership.ExactReceipt> observedManifest,
            Optional<CatalogObjectMembership.ExactReceipt> observedTransaction) {
        requireCurrent.run();
        var verified = List.copyOf(readVerified.get());
        if (verified.size() != 2) {
            throw new IllegalStateException("Final rewrite requires its two original verified objects");
        }
        var manifest = identity.requireObject(verified, identity.manifestUri(), observedManifest);
        var transaction = identity.requireObject(verified, identity.transactionUri(), observedTransaction);
        requireCurrent.run();
        return new FinalMetadataReceipts(key, tableRevision, source, identity, manifest, transaction);
    }

    /** Reopens the bounded original inventory under the same live slot-session fence. */
    static List<MaintenanceStageObjectAuthority.Recorded> reopenFinalOutputs(
            MaintenanceStageObjectAuthority.Session objects,
            Supplier<List<MaintenanceStageObjectAuthority.Recorded>> originalInventory) {
        objects.requireActive();
        var recorded = List.copyOf(originalInventory.get());
        objects.requireActive();
        return recorded;
    }

    /** Evidence of the two existing receipt slots; not a confirmation that catalog CAS has run. */
    final class FinalMetadataReceipts {
        private final SourceTableKey sourceKey;
        private final long tableRevision;
        private final AcceptedSourceSnapshot source;
        private final FinalIdentity identity;
        private final CatalogObjectMembership.ExactReceipt manifest;
        private final CatalogObjectMembership.ExactReceipt transaction;

        private FinalMetadataReceipts(SourceTableKey sourceKey, long tableRevision, AcceptedSourceSnapshot source,
                FinalIdentity identity, CatalogObjectMembership.ExactReceipt manifest,
                CatalogObjectMembership.ExactReceipt transaction) {
            this.sourceKey = sourceKey;
            this.tableRevision = tableRevision;
            this.source = source;
            this.identity = identity;
            this.manifest = manifest;
            this.transaction = transaction;
        }

        public FinalIdentity identity() { return identity; }
        public CatalogObjectMembership.ExactReceipt manifest() { return manifest; }
        public CatalogObjectMembership.ExactReceipt transaction() { return transaction; }

        /** Observer ABI order is manifest then transaction, independent of provider ordinal. */
        public List<LanceReadObjectReceipt> observationReceipts() {
            return List.of(NativeDatasetReadReceiptCodec.encodeObject(identity.root(), manifest),
                    NativeDatasetReadReceiptCodec.encodeObject(identity.root(), transaction));
        }

        void requireOriginal(Admission admission, AcceptedSourceSnapshotRef original) {
            var expected = admission.source();
            if (!sourceKey.equals(expected.table().key())
                    || tableRevision != expected.table().revision()
                    || !identity.transactionId().equals(admission.plan().run().runId())
                    || !original.equals(SourceSnapshotCodec.encode(expected.reference(), original.getCatalog()))
                    || !original.equals(SourceSnapshotCodec.encode(source, original.getCatalog()))) {
                throw new IllegalArgumentException("Final metadata belongs to another original maintenance run");
            }
        }
    }

    /** Nonsecret immutable values the native producer and the independent observer must share. */
    record FinalIdentity(UUID transactionId, String intentSha256, long timestampEpochNanos, String root,
            String scopeSha256, String manifestUri, String transactionUri) {
        private static final long NANOS_PER_SECOND = 1_000_000_000L;

        /** Rebuilds immutable values from the original reservation, not an issuance or object grant. */
        public static FinalIdentity from(SourcePublicationReservation reservation, Instant startedAt) {
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(startedAt);
            var txn = UUID.fromString(reservation.executionId());
            long timestamp = Math.addExact(Math.multiplyExact(startedAt.getEpochSecond(), NANOS_PER_SECOND),
                    startedAt.getNano());
            var root = reservation.base().datasetUri();
            var base = reservation.baseSnapshot().orElseThrow(
                    () -> new IllegalArgumentException("Final rewrite requires its exact original snapshot"));
            if (timestamp <= 0 || txn.equals(new UUID(0, 0)) || !txn.toString().equals(reservation.executionId())
                    || !Sha256Digests.isSha256Hex(reservation.exactRevisionScopeSha256())
                    || !base.exactRevisionScopeSha256().equals(reservation.exactRevisionScopeSha256())
                    || !(root.startsWith("s3://") || root.startsWith("oss://"))) {
                throw new IllegalArgumentException("Final rewrite requires its original exact durable reservation");
            }
            return new FinalIdentity(txn, reservation.fingerprint(), timestamp, root,
                    reservation.exactRevisionScopeSha256(), root + "/" + reservation.manifestRelativePath(),
                    root + "/" + transactionRelativePath(reservation));
        }

        /** Checks the exact two original target names against the immutable parent before opening storage. */
        void requireOriginalTargets(LanceFinalizationReadPlan readPlan) {
            var source = readPlan.source();
            if (!readPlan.plan().run().runId().equals(transactionId)
                    || !source.datasetUri().equals(root)
                    || !source.exactRevisionScopeSha256().equals(scopeSha256)
                    || timestampEpochNanos <= 0 || !Sha256Digests.isSha256Hex(intentSha256)
                    || !manifestUri.equals(root + "/" + finalManifestRelativePath(intentSha256))
                    || !transactionUri.equals(root + "/" + transactionRelativePath(source.version(), transactionId))) {
                throw new IllegalArgumentException("Original Lance finalization metadata targets differ");
            }
        }

        CatalogObjectMembership.ExactReceipt requireObject(List<CatalogObjectMembership.ExactReceipt> all,
                String uri, Optional<CatalogObjectMembership.ExactReceipt> observed) {
            var receipt = all.stream().filter(value -> uri.equals(value.uri())).findFirst()
                    .orElseThrow(() -> new IllegalStateException("Missing original final metadata receipt"));
            var bound = receipt.toMembershipReceipt(new CatalogObjectMembership.Scope(scopeSha256, root));
            if (bound.bytes() <= 0 || bound.bytes() > MAX_FINAL_METADATA_BYTES
                    || (observed.isPresent() && !receipt.equals(observed.orElseThrow()))) {
                throw new IllegalStateException("Observed final metadata differs from its original receipt");
            }
            return receipt;
        }
    }

    static String transactionRelativePath(SourcePublicationReservation reservation) {
        return transactionRelativePath(reservation.base().version(), UUID.fromString(reservation.executionId()));
    }

    private static String transactionRelativePath(long parentVersion, UUID run) {
        return "_transactions/" + parentVersion + "-" + run + ".txn";
    }

    static String finalManifestRelativePath(String intentSha256) {
        return "_pangrova/prepared/" + intentSha256 + ".manifest";
    }

    /** Private format metadata path, shared with the Native ordinary rewrite stage result. */
    static String stageResultUri(String tableRoot, UUID originalAttempt) {
        return tableRoot + "/_pangrova/maintenance/" + Objects.requireNonNull(originalAttempt) + ".rewrite";
    }

    /** Canonical result-first object roster for the independently reopened durable stage. */
    static List<LanceReadObjectReceipt> stageReadbackReceipts(Admission admission, CompactionStage.Attempt attempt,
            MaintenanceStageObjectAuthority.Settled settled) {
        return stageReadbackReceipts(LanceFinalizationReadPlan.from(admission), attempt, settled);
    }

    /** The Worker reopens the same stage receipts using only its verified physical read contract. */
    static List<LanceReadObjectReceipt> stageReadbackReceipts(LanceFinalizationReadPlan admission,
            CompactionStage.Attempt attempt, MaintenanceStageObjectAuthority.Settled settled) {
        var root = admission.source().datasetUri();
        var budget = admission.plan().budget();
        if (!admission.plan().equals(attempt.plan()) || !attempt.identity().equals(settled.receipt().identity())
                || settled.data().isEmpty() || settled.receipt().outputFiles() > budget.maxOutputFilesPerGroup()
                || settled.receipt().outputBytes() > budget.maxOutputBytesPerGroup()
                || !settled.result().uri().equals(stageResultUri(root, attempt.attemptId()))) {
            throw new IllegalArgumentException("Readback differs from its original Lance settled stage");
        }
        var scope = new CatalogObjectMembership.Scope(admission.source().exactRevisionScopeSha256(),
                root);
        settled.result().toMembershipReceipt(scope);
        var result = new ArrayList<LanceReadObjectReceipt>(settled.receipt().outputFiles());
        result.add(NativeDatasetReadReceiptCodec.encodeObject(root, settled.result()));
        var paths = new java.util.HashSet<String>();
        for (var data : settled.data()) {
            data.toMembershipReceipt(scope);
            if (!data.uri().startsWith(root + "/data/") || !paths.add(data.uri())) {
                throw new IllegalArgumentException("Finalization requires unique original settled data");
            }
            result.add(NativeDatasetReadReceiptCodec.encodeObject(root, data));
        }
        return List.copyOf(result);
    }

    /** The actual catalog independently reopens every original settled page and source receipt. */
    SourcePublicationReservation reservePublication(Admission admission,
            CompactionMaintenance.SettlementSource settlements);

    /** Same opaque source token used by the Lance retained table metadata and maintenance owner. */
    static TableVersionToken version(String tableId, long version, long revision) {
        return TableVersionToken.of("LANCE", tableId, Long.toString(version), Long.toString(revision));
    }

    record Admission(String principal, CompactionPlan plan, SourceSnapshot source) {
        public Admission {
            if (principal == null || principal.isBlank()) {
                throw new IllegalArgumentException("Lance maintenance requires its original principal");
            }
            Objects.requireNonNull(plan, "original plan");
            Objects.requireNonNull(source, "original accepted source");
            if (!isExactAcceptedSource(source) || !isOriginalSelection(plan.table(), plan.source(), source)) {
                throw new IllegalArgumentException("Lance compaction differs from its original accepted source");
            }
        }

        /** Validates that the accepted snapshot is the exact physical identity of its catalog row. */
        static boolean isExactAcceptedSource(SourceSnapshot source) {
            var table = source.table();
            var reference = source.reference();
            return table.version() > 0 && reference.tenant().equals(table.key().tenant())
                    && reference.tableId().equals(table.tableId()) && reference.generation() == table.generation()
                    && reference.datasetUri().equals(table.datasetUri()) && reference.version() == table.version()
                    && Arrays.equals(reference.schemaSha256(), table.schemaSha256())
                    && !reference.exactRevisionScopeSha256().isEmpty();
        }

        private static boolean isOriginalSelection(TableIdentity selected, TableVersionToken version,
                SourceSnapshot source) {
            var table = source.table();
            return "LANCE".equals(selected.format()) && selected.formatTableUuid().equals(table.tableId())
                    && selected.location().equals(table.datasetUri())
                    && selected.schemaFingerprint().equals(HexFormat.of().formatHex(table.schemaSha256()))
                    && version.equals(LanceCompactionAuthority.version(
                            table.tableId(), table.version(), table.revision()));
        }

        /** This is the existing source reservation identity, not another durable run state. */
        public String fingerprint(String settledSha256) {
            Sha256Digests.requireSha256(settledSha256, "exact settled rewrite");
            var reference = source.reference();
            var digest = Sha256Digests.sha256();
            for (String field : new String[] {"pangrova-lance-compaction-publication-v1",
                    plan.identity().admissionSha256(), principal, reference.deployment().catalog(),
                    reference.deployment().incarnation(), Long.toString(reference.deployment().revision()),
                    reference.tenant(), reference.tableId(), Long.toString(reference.generation()),
                    reference.datasetUri(), Long.toString(reference.version()), reference.membershipId(),
                    HexFormat.of().formatHex(reference.manifestSha256()),
                    HexFormat.of().formatHex(reference.schemaSha256()),
                    reference.exactRevisionScopeSha256(), settledSha256}) {
                Sha256Digests.updateUtf8Frame(digest, field);
            }
            return HexFormat.of().formatHex(digest.digest());
        }
    }
}
