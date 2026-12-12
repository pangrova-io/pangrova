package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.session.QuerySession.RetainedReadSelection;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.security.api.enums.Privilege;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.Set;
import java.util.function.Consumer;
import org.pangrova.coordinator.feature.enums.RetainedDescriptorUse;

/** Checks complete durable member authority before selecting protected sources; no new source is implied. */
@org.pangrova.common.api.annotation.Internal
public final class DatasetRetainedSourceAuthority {
    private DatasetRetainedSourceAuthority() {}

    /**
     * A stored catalog definition and the complete independently held source list must agree.
     * Every version must have its complete enrolled member set, including single-source definitions.
     */
    static List<SourceHoldStatus> validate(Version version, TrainingDatasetVersion logical,
            List<SourceHoldStatus> stored) {
        var definition = version.definition();
        if (!definition.key().equals(new Key(logical.id(), logical.version()))) {
            throw new IllegalStateException("Dataset retained authority differs from its catalog version");
        }
        if (stored.isEmpty()) {
            throw new IllegalStateException("Dataset has no enrolled source holds");
        }
        var members = DatasetSourceHold.validate(stored.stream().map(SourceHoldStatus::hold).toList(),
                definition, logical.sourceSnapshots());
        var bySource = new HashMap<String, SourceHoldStatus>();
        for (var status : stored) {
            bySource.put(status.hold().source().id(), status);
        }
        for (var hold : members) {
            requireOwner(definition, hold);
        }
        version.intent().ifPresent(intent -> DatasetSourceHold.requireAuthority(members, definition, intent));
        var ordered = members.stream().map(member -> bySource.get(member.source().id())).toList();
        if (version.state() == TrainingDatasetState.PUBLISHED) {
            requirePinned(version, ordered);
            if (definition.publicSnapshotVector()) {
                var intent = version.intent().orElseThrow();
                String expected = TrainingDatasetLifecycleStore.publishedVectorManifest(definition, logical, intent,
                        org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.sha256(
                                intent.authorizationScope()), members);
                if (!Sha256Digests.equalSha256(expected, version.readManifestSha256().orElseThrow())) {
                    throw new IllegalStateException("Dataset publication differs from its retained source vector");
                }
            }
            if (definition.strategy() == TrainingDatasetReadStrategy.SNAPSHOT && !version.snapshot().orElseThrow()
                    .sourceReadIdentity().equals(ordered.get(0).hold().readIdentity())) {
                throw new IllegalStateException("Dataset publication differs from its retained primary identity");
            }
        }
        return ordered;
    }

    /** Current qualified ordinary reads and exports require the actual canonical single-member receipt. */
    static DatasetSourceHold requireSinglePinned(Version version, List<SourceHoldStatus> stored) {
        if (version.definition().privateSingletonQualification()) {
            throw new IllegalStateException("Private singleton qualification is not a public retained read");
        }
        if (stored.size() != 1) {
            throw new IllegalStateException("Single-source Dataset requires exactly one enrolled source hold");
        }
        var definition = version.definition();
        var holds = DatasetSourceHold.validate(stored.stream().map(SourceHoldStatus::hold).toList(),
                definition, Map.of(definition.source().id(), definition.source().snapshot()));
        requirePinned(version, stored);
        DatasetSourceHold.requireAuthority(holds, definition, version.intent().orElseThrow());
        return holds.get(0);
    }

    /** Admission and retention release use the same exact connector owner identity. */
    static void requireOwner(Definition definition, DatasetSourceHold hold) {
        boolean primary = definition.source().id().equals(hold.source().id());
        String expectedOwner = primary ? definition.pinOwner()
                : SnapshotPinOwner.forTrainingDataset(DatasetSourceHold.ownerDigest(
                        definition.pinOwner(), hold.source().id())).id();
        if ((primary && !definition.source().equals(hold.source())) || !expectedOwner.equals(hold.owner())) {
            throw new IllegalStateException("Dataset retained member differs from its canonical owner");
        }
    }

    /** Reauthorize every source in canonical order, including an unqualified multi-member publication candidate. */
    static List<SourceHoldStatus> requireSelect(Version version, TrainingDatasetVersion logical,
            List<SourceHoldStatus> stored, Consumer<QualifiedTableName> checkSelect) {
        var members = validate(version, logical, stored);
        for (var member : members) {
            checkSelect.accept(TrainingDatasetSourceRetention.name(member.hold().source()));
        }
        return members;
    }

    /**
     * Assembles a candidate read fence only from complete confirmed member identities and the protected
     * compilation. After complete proof, verify every connector's current owner, in canonical source order.
     * A durable PINNED receipt is not evidence that a physical external tag remains active.
     * PUBLISHING multi-member versions remain barred from public reads by the lifecycle.
     */
    static SnapshotReadFence pinnedFence(Version version, TrainingDatasetVersion logical,
            List<SourceHoldStatus> stored, AuthorizedRelation relation, Consumer<DatasetSourceHold> validateOwner) {
        Objects.requireNonNull(validateOwner, "retained owner validator");
        var members = validate(version, logical, stored);
        if (version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || (version.state() != TrainingDatasetState.PUBLISHING
                    && version.state() != TrainingDatasetState.PUBLISHED)
                || !Sha256Digests.matchesSha256(logical.normalizedPlan(), logical.normalizedPlanSha256())
                || !Sha256Digests.matchesSha256(relation.planBytes(), logical.normalizedPlanSha256())) {
            throw new IllegalStateException("Dataset retained fence requires the immutable protected compilation");
        }
        requirePinned(version, members);
        var selectedPermissions = version.intent().orElseThrow().authorizationScope().permissions().stream()
                .filter(permission -> permission.privilege() == Privilege.SELECT).toList();
        if (!Set.copyOf(selectedPermissions).equals(Set.copyOf(relation.requireReadPermissions()))) {
            throw new IllegalStateException("Dataset retained read policy differs from its admitted compilation");
        }
        var holds = members.stream().map(SourceHoldStatus::hold).toList();
        var selections = new HashMap<String, RetainedReadSelection>();
        for (var hold : holds) {
            add(selections, TrainingDatasetSourceRetention.name(hold.source()), hold.source().snapshot(),
                    hold.readIdentity(), hold.catalogSha256());
        }
        var fence = SnapshotReadFence.forSources(selections, logical.normalizedPlanSha256());
        RetainedScanEvidence.requireComplete(fence, relation.sources());
        // External connector validation is read-only. Never reacquire a missing owner here or infer it
        // from SQL member status, and never validate a partial or inconsistent compilation.
        holds.forEach(validateOwner);
        return fence;
    }

    /** Metadata proof only: no SQL result, split descriptor, URI, or execution authority escapes the parent lock. */
    record CandidatePlan(String manifestSha256, Map<String, SplitCoverage> sources,
            boolean privateSingletonQualification) {
        CandidatePlan {
            sources = Map.copyOf(sources);
            if (!Sha256Digests.isSha256Hex(manifestSha256)
                    || (privateSingletonQualification ? sources.size() != 1 : sources.size() < 2)
                    || sources.size() > DatasetSourceHold.MAX_SOURCES) {
                throw new IllegalArgumentException("Invalid source planning summary");
            }
            sources.forEach((source, coverage) -> {
                if (coverage.identities().stream().anyMatch(member -> !source.equals(member.sourceId()))) {
                    throw new IllegalArgumentException("Dataset split coverage differs from its source");
                }
            });
        }

        String coverageSha256() {
            var digest = Sha256Digests.sha256();
            appendFrame(digest, privateSingletonQualification
                    ? "dataset-private-paimon-singleton-coverage-v1" : "dataset-source-vector-coverage-v1");
            appendFrame(digest, manifestSha256);
            appendFrame(digest, Integer.toString(sources.size()));
            var ordered = new java.util.TreeMap<String, SplitCoverage>(
                    org.pangrova.common.text.Utf8Order::compareUnsigned);
            ordered.putAll(sources);
            ordered.forEach((id, coverage) -> {
                appendFrame(digest, id);
                appendFrame(digest, Long.toString(coverage.count()));
                appendFrame(digest, coverage.sha256());
            });
            return java.util.HexFormat.of().formatHex(digest.digest());
        }
    }

    /** Stable source-qualified metadata only. Never contains a URI, descriptor bytes or a read ticket. */
    public record SplitIdentity(String sourceId, String splitId, String descriptorSha256) {
        public SplitIdentity {
            if (sourceId == null || sourceId.isBlank() || splitId == null || splitId.isBlank()
                    || !Sha256Digests.isSha256Hex(descriptorSha256)) {
                throw new IllegalArgumentException("Invalid qualified Dataset split identity");
            }
        }
    }

    record SplitCoverage(long count, String sha256, List<SplitIdentity> identities) {
        SplitCoverage {
            identities = List.copyOf(identities);
            if (count != identities.size() || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid split coverage");
            }
            for (int i = 1; i < identities.size(); i++) {
                if (org.pangrova.common.text.Utf8Order.compareUnsigned(
                        identities.get(i - 1).splitId(), identities.get(i).splitId()) >= 0) {
                    throw new IllegalArgumentException("Dataset split identities are not in canonical order");
                }
            }
            if (!Sha256Digests.equalSha256(sha256, splitCoverageDigest(identities))) {
                throw new IllegalArgumentException("Dataset split coverage differs from its canonical identities");
            }
        }
    }

    /** Metadata enumeration position, not an acknowledgement of a physical task or row. */
    public record QualificationCheckpoint(String leaseSha256, String coverageSha256, String sourceId,
            int nextIndex, Optional<SplitIdentity> previous) {
        public QualificationCheckpoint {
            Objects.requireNonNull(previous);
            if (!Sha256Digests.isSha256Hex(leaseSha256) || !Sha256Digests.isSha256Hex(coverageSha256)
                    || sourceId == null || sourceId.isBlank() || nextIndex < 0
                    || (nextIndex == 0) != previous.isEmpty()
                    || previous.filter(split -> !sourceId.equals(split.sourceId())).isPresent()) {
                throw new IllegalArgumentException("Invalid qualification metadata checkpoint");
            }
        }
    }

    public record QualificationPage(List<SplitIdentity> members, QualificationCheckpoint next, boolean complete) {
        public QualificationPage {
            members = List.copyOf(members);
            Objects.requireNonNull(next);
            if (members.size() > PreparedQualificationPlan.MAX_PAGE) {
                throw new IllegalArgumentException("Oversized Dataset qualification metadata page");
            }
        }
    }

    /**
     * Exact private PREPARING lease and complete immutable metadata plan from the same locked callback.
     * Discovery pages do not authorize any task, and an old process-local object is not a live read lease.
     * To reopen after restart, call prepareQualificationPlan again against the durable authority.
     */
    public static final class PreparedQualificationPlan {
        private static final int MAX_PAGE = 256;
        private final ReadLease lease;
        private final CandidatePlan plan;
        private final String leaseSha256;
        private final String coverageSha256;

        private PreparedQualificationPlan(ReadLease lease, CandidatePlan plan, ReadRequest requested) {
            this.lease = Objects.requireNonNull(lease);
            this.plan = Objects.requireNonNull(plan);
            leaseSha256 = qualificationLeaseIdentity(lease.request());
            coverageSha256 = plan.coverageSha256();
            if (lease.state() != TrainingDatasetReadState.PREPARING
                || !leaseSha256.equals(qualificationLeaseIdentity(requested))
                    || !lease.request().manifestSha256().equals(plan.manifestSha256())) {
                throw new IllegalStateException("Dataset metadata handoff differs from its prepared qualification");
            }
        }

        public ReadLease lease() { return lease; }

        public String coverageSha256() { return coverageSha256; }

        /** Starts a metadata-only checkpoint for one exact member of this prepared lease. */
        public QualificationCheckpoint start(String sourceId) {
            requireSource(sourceId);
            return new QualificationCheckpoint(leaseSha256, coverageSha256, sourceId, 0, Optional.empty());
        }

        /** Reads a bounded metadata page under this exact prepared lease and source checkpoint. */
        public QualificationPage page(String sourceId, QualificationCheckpoint from, int limit) {
            Objects.requireNonNull(from);
            List<SplitIdentity> source = requireSource(sourceId).identities();
            int start = from.nextIndex();
            if (limit <= 0 || limit > MAX_PAGE || !leaseSha256.equals(from.leaseSha256())
                    || !coverageSha256.equals(from.coverageSha256()) || !sourceId.equals(from.sourceId())
                    || start > source.size()
                    || (start > 0 && !source.get(start - 1).equals(from.previous().orElseThrow()))) {
                throw new IllegalArgumentException(
                        "Dataset qualification checkpoint differs from its exact source or lease");
            }
            int end = Math.min(source.size(), start + limit);
            var next = end == start ? from : new QualificationCheckpoint(leaseSha256, coverageSha256,
                    sourceId, end, Optional.of(source.get(end - 1)));
            return new QualificationPage(source.subList(start, end), next, end == source.size());
        }

        private SplitCoverage requireSource(String sourceId) {
            var source = sourceId == null ? null : plan.sources().get(sourceId);
            if (source == null) throw new IllegalArgumentException("Unknown qualified Dataset source");
            return source;
        }
    }

    private static String qualificationLeaseIdentity(ReadRequest request) {
        // Read identity is bound to the actual authenticated owner, definition, manifest and projection.
        // The durable PREPARING lease independently checks its exact expiration on every reopen;
        // expiration is not a split identity or a client authorization.
        if (request.strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw new IllegalArgumentException("Qualification checkpoint requires a snapshot lease");
        }
        var digest = Sha256Digests.sha256();
        var id = request.key().id();
        for (String field : List.of("dataset-qualification-lease-v1", id.tenantId(), id.catalogName(),
                id.schemaName(), id.datasetName(), Long.toString(request.key().version()),
                request.manifestSha256(), request.principal(), request.readId(), request.ownerId(),
                request.ownerIncarnation(), Long.toString(request.ownerFence()),
                Integer.toString(request.columns().size()))) {
            appendFrame(digest, field);
        }
        request.columns().forEach(column -> appendFrame(digest, column));
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    /** Borrow the real catalog service only through its exact protected inspection operation. */
    static QualificationPlanner qualificationPlanner(CatalogRegistry catalogs) {
        return qualificationPlanner(catalogs,
                new TrainingDatasetSourceRetention(catalogs, Optional.empty()));
    }

    static QualificationPlanner qualificationPlanner(CatalogRegistry catalogs,
            TrainingDatasetSourceRetention retention) {
        return new QualificationPlanner(catalogs, retention);
    }

    /** The same concrete planner owns qualification coverage and lease admission; no supplied coverage is trusted. */
    static final class QualificationPlanner {
        private final CatalogRegistry catalogs;
        private final TrainingDatasetSourceRetention retention;

        private QualificationPlanner(CatalogRegistry catalogs, TrainingDatasetSourceRetention retention) {
            this.catalogs = Objects.requireNonNull(catalogs);
            this.retention = Objects.requireNonNull(retention);
        }

        private CandidatePlan inspect(TrainingDatasetLifecycleStore.SnapshotPlanningReceipt receipt,
                QuerySession caller, AuthorizedRelation relation) {
            return inspectLocked(receipt, caller, relation, catalogs, retention, Optional.empty());
        }

        /** Enumerate real protected split metadata under the same locked version/member observation. */
        CandidatePlan inspectCandidate(TrainingDatasetLifecycleStore lifecycle, Key key, Intent intent,
                java.time.Instant now, QuerySession caller, AuthorizedRelation relation) {
            requireCandidateCaller(key, intent, caller);
            try (var operation = caller.queryAuthority().orElseThrow().enterOperation()) {
                return lifecycle.inspectSnapshotPlanning(key, intent, now, receipt ->
                        inspect(receipt, caller, relation));
            }
        }

        /** Records only the actual metadata proof; the candidate is still PUBLISHING and not publicly readable. */
        SnapshotQualificationReceipt qualifyCandidate(TrainingDatasetLifecycleStore lifecycle, Key key,
                Intent intent, java.time.Instant now, QuerySession caller, AuthorizedRelation relation) {
            requireCandidateCaller(key, intent, caller);
            try (var operation = caller.queryAuthority().orElseThrow().enterOperation()) {
                return lifecycle.snapshotQualifications().recordQualification(key, intent, now, receipt ->
                        inspect(receipt, caller, relation).coverageSha256());
            }
        }

        /** Qualifies only the frozen relational partition allocation, not an executable generation. */
        TrainingDatasetStatementService.MaterializationInputQualification qualifyMaterializationInputs(
                TrainingDatasetLifecycleStore lifecycle, Key key, Intent intent, java.time.Instant now,
                QuerySession caller, AuthorizedRelation relation) {
            requireCandidateCaller(key, intent, caller);
            try (var operation = caller.queryAuthority().orElseThrow().enterOperation()) {
                var prepared = new AtomicReference<RetainedMaterializationInputPlan.Summary>();
                var receipt = lifecycle.snapshotQualifications().recordQualification(key, intent, now, locked -> {
                    var allocator = new RetainedMaterializationInputPlan(locked.members(), relation);
                    var coverage = inspectLocked(locked, caller, relation, catalogs, retention,
                            Optional.of(allocator::accept));
                    var allocation = allocator.finish();
                    if (caller.queryAuthority().orElseThrow().isClosed()) {
                        throw new IllegalStateException("Dataset query closed during materialization allocation");
                    }
                    if (!prepared.compareAndSet(null, allocation)) {
                        throw new IllegalStateException(
                                "Materialization input qualification repeated inside inspection");
                    }
                    return coverage.coverageSha256();
                });
                var inputs = Objects.requireNonNull(prepared.get(), "Materialization input allocation");
                return new TrainingDatasetStatementService.MaterializationInputQualification(receipt,
                        inputs.stageGraphSha256(), inputs.allocationSha256(), inputs.sourceSplitCounts(),
                        inputs.partitionCount());
            }
        }

        /** Reserves a private PREPARING lease against the actual query owner and revalidates every live source. */
        ReadLease prepareQualification(TrainingDatasetLifecycleStore lifecycle, ReadRequest request, Intent intent,
                java.time.Instant now, QuerySession caller, AuthorizedRelation relation) {
            return prepareQualificationPlan(lifecycle, request, intent, now, caller, relation).lease();
        }

        /** No plan escapes unless the same actual V193 transaction confirms the existing durable coverage and lease. */
        PreparedQualificationPlan prepareQualificationPlan(TrainingDatasetLifecycleStore lifecycle,
                ReadRequest request, Intent intent, java.time.Instant now, QuerySession caller,
                AuthorizedRelation relation) {
            requireCandidateCaller(request.key(), intent, caller);
            if (!request.readId().equals(caller.queryId())) {
                throw new IllegalStateException("Qualification read differs from its metadata query owner");
            }
            try (var operation = caller.queryAuthority().orElseThrow().enterOperation()) {
                var inspected = new AtomicReference<CandidatePlan>();
                var lease = lifecycle.snapshotQualifications().prepareQualification(request, intent, now, receipt -> {
                    var plan = inspect(receipt, caller, relation);
                    if (!inspected.compareAndSet(null, plan)) {
                        throw new IllegalStateException(
                                "Dataset qualification planning repeated inside its lease admission");
                    }
                    return plan.coverageSha256();
                });
                var plan = inspected.get();
                if (plan == null) {
                    throw new IllegalStateException("Dataset qualification omitted its metadata inspection");
                }
                return new PreparedQualificationPlan(lease, plan, request);
            }
        }
    }

    static void requireCandidateCaller(Key key, Intent intent, QuerySession caller) {
        if (!key.id().tenantId().equals(caller.tenantId())
                || !intent.principal().equals(caller.userIdentity().principal())
                || caller.queryAuthority().isEmpty() || caller.snapshotReadFence().isPresent()
                || !caller.sourceSnapshots().isEmpty()
                || !caller.sourceIncrementalRanges().isEmpty()) {
            throw new IllegalStateException("Dataset candidate planning requires its unbound authenticated owner");
        }
    }

    private static CandidatePlan inspectLocked(TrainingDatasetLifecycleStore.SnapshotPlanningReceipt receipt,
            QuerySession caller, AuthorizedRelation relation, CatalogRegistry catalogs,
            TrainingDatasetSourceRetention retention, Optional<Consumer<DataSplit>> allocation) {
        var validateOwner = retention.ownerValidator(receipt.version(), receipt.members());
        verifyPlanningSchemas(receipt, relation);
        var fence = pinnedFence(receipt.version(), receipt.logical(), receipt.members(), relation, validateOwner);
        var selectors = new HashMap<String, Long>();
        var coverage = new HashMap<String, java.util.SortedMap<String, String>>();
        for (var member : receipt.members()) {
            var hold = member.hold();
            String id = hold.source().id();
            var name = TrainingDatasetSourceRetention.name(hold.source());
            selectors.put(PlanningSnapshotSelectors.tableKey(name.catalog(), name.schema(), name.table()),
                    Long.parseLong(hold.source().snapshot()));
            coverage.put(id, new java.util.TreeMap<>(org.pangrova.common.text.Utf8Order::compareUnsigned));
        }
        var guarded = caller.withSourceSnapshots(selectors).withSnapshotReadFence(fence);
        var uses = allocation.isPresent()
                ? Set.of(RetainedDescriptorUse.COVERAGE, RetainedDescriptorUse.PHYSICAL_LOCATOR)
                : Set.of(RetainedDescriptorUse.COVERAGE);
        visitRetainedEvidence(receipt.version(), receipt.members(), guarded, relation, catalogs, retention,
                validateOwner, SplitPlanningBudget.standard(), uses, evidence -> {
                    recordSplit(evidence.descriptor(RetainedDescriptorUse.COVERAGE), coverage);
                    allocation.ifPresent(consumer -> consumer.accept(
                            evidence.descriptor(RetainedDescriptorUse.PHYSICAL_LOCATOR)));
                });
        var summary = new HashMap<String, SplitCoverage>();
        coverage.forEach((id, descriptors) -> summary.put(id, coverage(id, descriptors)));
        return new CandidatePlan(receipt.manifestSha256(), summary,
                receipt.version().definition().privateSingletonQualification());
    }

    /** Both descriptor domains are derived from the same exact retained source observation. */
    record RetainedSplitEvidence(DataSplit coverage, DataSplit physical) {
        static RetainedSplitEvidence observe(DatasetSourceHold hold, DataSplit ordinary,
                PaimonRetainedFileRead authoritative, Set<RetainedDescriptorUse> uses, CoverageBudget budget) {
            if (authoritative == null) {
                DatasetSelectedSourceEvidence.requireSplit(hold, ordinary);
                return new RetainedSplitEvidence(ordinary, ordinary);
            }
            var coverage = select(hold, authoritative, uses, RetainedDescriptorUse.COVERAGE);
            var physical = select(hold, authoritative, uses, RetainedDescriptorUse.PHYSICAL_LOCATOR);
            // The requested variants describe one immutable Paimon split, not two source reads.
            budget.requireAuthoritativeBytes(Math.max(encodedBytes(coverage), encodedBytes(physical)));
            return new RetainedSplitEvidence(coverage, physical);
        }

        private static DataSplit select(DatasetSourceHold hold, PaimonRetainedFileRead authoritative,
                Set<RetainedDescriptorUse> uses, RetainedDescriptorUse use) {
            if (!uses.contains(use)) return null;
            var split = use.fromPaimon(authoritative);
            DatasetSelectedSourceEvidence.requireSplit(hold, split);
            return split;
        }

        private static int encodedBytes(DataSplit split) {
            return split == null ? 0 : split.getSerializedSize();
        }

        DataSplit descriptor(RetainedDescriptorUse use) {
            var selected = switch (use) {
                case COVERAGE -> coverage;
                case PHYSICAL_LOCATOR -> physical;
            };
            return Objects.requireNonNull(selected, "Original retained split descriptor");
        }
    }

    /**
     * Own one complete retained-source descriptor stream. Ordinary connectors keep their bound split
     * owner; the authoritative Paimon publication is restored and visited directly using its original
     * retained owner. All sources share the caller's total count and deadline. No execution is granted.
     */
    static void visitRetainedSplits(Version version, List<SourceHoldStatus> retained, QuerySession guarded,
            AuthorizedRelation relation, CatalogRegistry catalogs, TrainingDatasetSourceRetention retention,
            Consumer<DatasetSourceHold> validateOwner, SplitPlanningBudget planningBudget,
            RetainedDescriptorUse use, Consumer<DataSplit> visitor) {
        visitRetainedEvidence(version, retained, guarded, relation, catalogs, retention, validateOwner,
                planningBudget, Set.of(use), evidence -> visitor.accept(evidence.descriptor(use)));
    }

    private static void visitRetainedEvidence(Version version, List<SourceHoldStatus> retained, QuerySession guarded,
            AuthorizedRelation relation, CatalogRegistry catalogs, TrainingDatasetSourceRetention retention,
            Consumer<DatasetSourceHold> validateOwner, SplitPlanningBudget planningBudget,
            Set<RetainedDescriptorUse> uses, Consumer<RetainedSplitEvidence> visitor) {
        var members = new HashMap<String, DatasetSourceHold>();
        retained.forEach(member -> members.put(member.hold().source().id(), member.hold()));
        var budget = new CoverageBudget(planningBudget);
        Runnable checkpoint = () -> {
            budget.requireCurrent();
            if (guarded.queryAuthority().orElseThrow().isClosed()) {
                throw new IllegalStateException("Dataset retained metadata query closed during planning");
            }
        };
        java.util.function.BiConsumer<DataSplit, PaimonRetainedFileRead> visit =
                (split, authoritative) -> {
                    checkpoint.run();
                    budget.record();
                    var hold = members.get(split.getSourceId());
                    if (hold == null) throw new IllegalStateException("Dataset split contains an unretained source");
                    visitor.accept(RetainedSplitEvidence.observe(hold, split, authoritative, uses, budget));
                };
        checkpoint.run();
        retained.forEach(member -> validateOwner.accept(member.hold()));
        var ordinary = relation.sources().stream().filter(scan ->
                !retention.usesAuthoritativePublication(members.get(scan.qualifiedName()))).toList();
        for (var scan : ordinary) {
            retention.requireQualifiedReadUse(version, members.get(scan.qualifiedName()),
                    scan.readBinding().orElseThrow());
        }
        SplitFetcher.visitBoundConnectorSplits(ordinary, catalogs, guarded.sourceSnapshots(),
                relation.outputNames(), guarded, planningBudget,
                split -> visit.accept(CanonicalConnectorSplit.from(split), null));
        checkpoint.run();
        for (var member : retained) {
            var hold = member.hold();
            if (!retention.usesAuthoritativePublication(hold)) continue;
            checkpoint.run();
            var actual = retention.inspectPaimon(version, member, checkpoint,
                    file -> visit.accept(file.candidate().descriptor(), file));
            checkpoint.run();
            for (var scan : relation.sources()) {
                if (hold.source().id().equals(scan.qualifiedName())) {
                    var compiled = scan.readBinding().orElseThrow();
                    requirePaimonSelection(actual, compiled);
                }
            }
        }
        // A SQL PINNED receipt is never a live physical owner proof after connector I/O either.
        retained.forEach(member -> validateOwner.accept(member.hold()));
        checkpoint.run();
    }

    static void requirePaimonSelection(org.pangrova.connector.api.metadata.table.ConnectorReadSelection actual,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection compiled) {
        if (!actual.declaration().equals(compiled.declaration())
                || !actual.schemaIdentity().equals(compiled.schemaIdentity())
                || !actual.snapshotId().equals(compiled.snapshotId())
                || !actual.sourceIdentity().equals(compiled.sourceIdentity())
                || actual.state() != compiled.state() || actual.physicalOwner().isEmpty()
                || !actual.physicalOwner().equals(compiled.physicalOwner())) {
            throw new IllegalStateException("Paimon inspected declaration differs from the protected selection");
        }
    }

    private static void verifyPlanningSchemas(TrainingDatasetLifecycleStore.SnapshotPlanningReceipt receipt,
            AuthorizedRelation relation) {
        var definition = receipt.version().definition();
        if (!definition.columns().equals(relation.outputNames())
                || !Sha256Digests.matchesSha256(
                        DurableTabularExportPlanner.trainingOutputSchema(relation).toByteArray(),
                        definition.outputSchemaSha256())
                || relation.sourceSchemaNames().size() != receipt.members().size()) {
            throw new IllegalStateException("Dataset candidate compiled source/output schema differs");
        }
        var members = new HashMap<String, DatasetSourceHold>();
        receipt.members().forEach(member -> members.put(member.hold().source().id(), member.hold()));
        for (var scan : relation.sources()) {
            var hold = members.get(scan.qualifiedName());
            if (hold == null) throw new IllegalStateException("Dataset compilation contains an unretained source");
            DatasetSelectedSourceEvidence.requireSelection(hold, scan,
                    relation.requireSourceSchema(scan.qualifiedName()));
        }
    }

    /** The same stage limit applies to the full mixed-format metadata collector. */
    static final class CoverageBudget {
        private final SplitPlanningBudget stage;
        private int count;

        CoverageBudget(SplitPlanningBudget stage) {
            this.stage = Objects.requireNonNull(stage);
        }

        void record() {
            requireCurrent();
            if (count >= stage.remainingSplits()) {
                throw new IllegalStateException("Dataset split coverage exceeds its stage capacity");
            }
            count++;
        }

        void requireAuthoritativeBytes(int bytes) {
            requireCurrent();
            if (stage.encodedMetadata().reserve(bytes) != bytes) {
                throw new IllegalStateException("Dataset retained Paimon split exceeds its stage metadata budget");
            }
        }

        void requireCurrent() {
            if (Thread.currentThread().isInterrupted() || System.nanoTime() - stage.deadlineNanos() >= 0) {
                throw new IllegalStateException("Dataset split coverage exceeded its stage deadline");
            }
        }
    }

    private static void recordSplit(DataSplit split,
            Map<String, java.util.SortedMap<String, String>> coverage) {
        if (coverage.get(split.getSourceId()).putIfAbsent(split.getSplitId(),
                Sha256Digests.sha256Hex(split.toByteArray())) != null) {
            throw new IllegalStateException("Dataset candidate repeats an exact source split");
        }
    }

    private static SplitCoverage coverage(String sourceId, java.util.SortedMap<String, String> descriptors) {
        var identities = new ArrayList<SplitIdentity>(descriptors.size());
        descriptors.forEach((splitId, digest) -> identities.add(new SplitIdentity(sourceId, splitId, digest)));
        return new SplitCoverage(identities.size(), splitCoverageDigest(identities), identities);
    }

    private static String splitCoverageDigest(List<SplitIdentity> identities) {
        var digest = Sha256Digests.sha256();
        digest.update("dataset-source-split-set-v1".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(identities.size()).array());
        for (var member : identities) {
            appendFrame(digest, member.splitId());
            appendFrame(digest, member.descriptorSha256());
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static void appendFrame(java.security.MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    static void requirePinned(Version version, List<SourceHoldStatus> members) {
        if (version.pinState() != TrainingDatasetPinState.PINNED || version.intent().isEmpty()
                || members.stream().anyMatch(member -> member.state() != TrainingDatasetPinState.PINNED)) {
            throw new IllegalStateException("Dataset retained authority requires every source hold");
        }
    }

    private static void add(Map<String, RetainedReadSelection> selections, QualifiedTableName name,
            String snapshot, String identity, String catalogSha256) {
        long value = Long.parseLong(snapshot);
        if (value <= 0 || !Long.toString(value).equals(snapshot)) {
            throw new IllegalStateException("Dataset retained source requires a canonical positive snapshot");
        }
        String key = PlanningSnapshotSelectors.tableKey(name.catalog(), name.schema(), name.table());
        if (selections.putIfAbsent(key, new RetainedReadSelection(value, identity, catalogSha256)) != null) {
            throw new IllegalStateException("Dataset retained source selectors are ambiguous");
        }
    }
}
