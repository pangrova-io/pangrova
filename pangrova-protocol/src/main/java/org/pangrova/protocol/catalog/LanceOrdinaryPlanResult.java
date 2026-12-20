package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/** Actual ordinary pinned SDK plan facts; no source data, credentials, or stage/publication right. */
@Internal
public record LanceOrdinaryPlanResult(String planSha256, List<GroupFact> groups,
        LanceCompactionAuthority.StageSource.BTreeContributor btreeContributor) {
    private static final String UNPARTITIONED = Sha256Digests.sha256Hex("pangrova-lance-ordinary-unpartitioned-v1");

    public LanceOrdinaryPlanResult {
        Sha256Digests.requireSha256(planSha256, "original SDK plan digest");
        groups = List.copyOf(groups);
        if (groups.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("Ordinary SDK plan exceeds the bounded original source cohort");
        }
        for (int index = 0; index < groups.size(); index++) {
            if (groups.get(index).ordinal() != index) {
                throw new IllegalArgumentException("Ordinary SDK plan groups are not in original order");
            }
        }
    }

    /** An ordinary rewrite has no selected BTree contributor. */
    public LanceOrdinaryPlanResult(String planSha256, List<GroupFact> groups) {
        this(planSha256, groups, null);
    }

    /** The actual bounded JNI planner returns the independently checked source evidence, if indexed. */
    public static LanceOrdinaryPlanResult nativeResult(String planSha256, GroupFact[] groups, byte[] indexRoster) {
        return new LanceOrdinaryPlanResult(planSha256, List.of(groups),
                LanceCompactionAuthority.StageSource.reopenNativeIndexRoster(indexRoster).orElse(null));
    }

    /** Ordinary Native plan fixtures have no contributor. */
    public LanceOrdinaryPlanResult(String planSha256, GroupFact[] groups) {
        this(planSha256, List.of(groups), null);
    }

    /** These are exactly the original SDK group's metadata and descriptor hashes. */
    public record GroupFact(long ordinal, String taskSha256, String inventorySha256,
            int inputFiles, long inputBytes, long physicalRows) {
        public GroupFact {
            Sha256Digests.requireSha256(taskSha256, "original SDK task digest");
            Sha256Digests.requireSha256(inventorySha256, "original SDK inventory digest");
            if (ordinal < 0 || inputFiles <= 0 || inputBytes <= 0 || physicalRows <= 0) {
                throw new IllegalArgumentException("Invalid original SDK group facts");
            }
        }
    }

    /** Actual original finite plan admission; even a zero-group plan has its real SDK identity. */
    public CompactionPlan admission(CompactionPlanningRequest request) {
        return new CompactionPlan(request.run(), request.table(),
                new TableVersionToken("LANCE", request.run().versionBefore()), planSha256, request.budget());
    }

    /** Freeze the same original group input references that the existing V249 Worker decodes. */
    public List<CompactionPlanPage> pages(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource original, LanceOrdinaryRewriteGroup.Profile profile) {
        Objects.requireNonNull(profile);
        var source = original.accepted();
        if (!Objects.equals(original.btreeContributor().orElse(null), btreeContributor)) {
            throw new IllegalArgumentException("Native SDK plan differs from its original BTree source");
        }
        if (!request.table().format().equals("LANCE") || !request.table().formatTableUuid().equals(source.getTableId())
                || !request.table().location().equals(source.getDatasetUri())
                || !source.getCatalog().equals(request.catalog()) || !source.getTenantId().equals(request.tenant())
                || !request.table().schemaFingerprint().equals(HexFormat.of().formatHex(
                        source.getPhysicalSchemaSha256().getDigest().toByteArray()))
                || profile.nativeBytes() > request.budget().maxWorkingSetBytesPerGroup()) {
            throw new IllegalArgumentException("Ordinary SDK plan differs from its original metadata source");
        }
        long files = 0;
        long bytes = 0;
        for (var group : groups) {
            files = Math.addExact(files, group.inputFiles());
            bytes = Math.addExact(bytes, group.inputBytes());
        }
        var data = original.orderedReceipts().stream().skip(1)
                .filter(member -> btreeContributor == null || member.getRelativePath().startsWith("data/")).toList();
        boolean idle = groups.isEmpty() && data.size() == 1 && original.singleIndexSegment();
        if (btreeContributor != null && groups.size() != 1 && !idle) {
            throw new IllegalArgumentException("Recorded BTree SDK plan requires exactly one bounded rewrite group");
        }
        long retainedBytes = data.stream().mapToLong(v -> v.getRevision().getSizeBytes()).reduce(0, Math::addExact);
        if (files > data.size() || bytes > retainedBytes) {
            throw new IllegalArgumentException("Ordinary SDK plan exceeds the complete original source inventory");
        }
        String manifest = HexFormat.of().formatHex(source.getManifestSha256().getDigest().toByteArray());
        var scope = new CompactionPlan.Scope(request.tableSha256(), UNPARTITIONED, OptionalInt.empty());
        var plan = admission(request);
        var work = new ArrayList<CompactionPlan.Group>(groups.size());
        for (var group : groups) {
            var reference = new LanceOrdinaryRewriteGroup(manifest, planSha256, group.ordinal(), group.taskSha256(),
                    group.inventorySha256(), group.inputFiles(), group.inputBytes(), group.physicalRows(), profile,
                    btreeContributor);
            work.add(new CompactionPlan.Group(group.ordinal(), scope, group.inventorySha256(),
                    reference.inputReference(), group.inputFiles(), group.inputBytes(), profile.nativeBytes()));
        }
        return paginate(plan, work);
    }

    /** Freeze the observed Native result with its exact recorded request and retained source. */
    public Prepared prepare(CompactionPlanningRequest request, LanceCompactionAuthority.StageSource original,
            LanceOrdinaryRewriteGroup.Profile profile) {
        return new Prepared(request, original, admission(request), pages(request, original, profile), groups.isEmpty(),
                LanceRecordedPlanObservation.from(request, original, profile, this));
    }

    /**
     * In-process plan evidence, not a durable terminal receipt. Requires the original catalog to be
     * reopened by the serving Worker after the Native planner joins. No storage permission travels here.
     */
    public static final class Prepared {
        private final CompactionPlanningRequest request;
        private final LanceCompactionAuthority.StageSource original;
        private final CompactionPlan plan;
        private final List<CompactionPlanPage> pages;
        private final boolean noGroups;
        private final LanceRecordedPlanObservation observation;

        private Prepared(CompactionPlanningRequest request, LanceCompactionAuthority.StageSource original,
                CompactionPlan plan, List<CompactionPlanPage> pages, boolean noGroups,
                LanceRecordedPlanObservation observation) {
            this.request = request;
            this.original = original;
            this.plan = plan;
            this.pages = pages;
            this.noGroups = noGroups;
            this.observation = observation;
        }

        public boolean indexed() { return original.btreeContributor().isPresent(); }
        public CompactionPlan plan() { return plan; }
        public List<CompactionPlanPage> pages() { return pages; }

        /** Wire projection only; the serving Worker retains authentication and the original join checkpoint. */
        public LanceRecordedPlanObservation observation() { return observation; }

        /** Only the source originally consumed by this run may survive the post-Native recheck. */
        public void requireOriginal(CompactionPlanningRequest current, LanceCompactionAuthority.StageSource observed) {
            if (!request.equals(current) || !original.accepted().equals(observed.accepted())
                    || !original.orderedReceipts().equals(observed.orderedReceipts())
                    || !original.completeMembershipSha256().equals(observed.completeMembershipSha256())
                    || !original.btreeContributor().equals(observed.btreeContributor())) {
                throw new IllegalStateException("Original planning source changed during actual SDK planning");
            }
        }

        /** An empty transport page alone is insufficient: the accepted SDK plan must have computed zero groups. */
        public void requireNoRewrite(CompactionPlan expected, CompactionPlanPage empty) {
            if (!noGroups || !plan.equals(expected) || pages.size() != 1 || !pages.get(0).equals(empty)) {
                throw new IllegalArgumentException("Empty compaction differs from its original Native plan");
            }
        }
    }

    private static List<CompactionPlanPage> paginate(CompactionPlan plan, List<CompactionPlan.Group> groups) {
        var output = new ArrayList<CompactionPlanPage>();
        var cursor = CompactionPlanPage.Cursor.start(plan);
        do {
            int index = Math.toIntExact(cursor.ordinal());
            int end = index;
            long metadata = cursor.token().map(String::length).orElse(0);
            while (end < groups.size() && end - index < plan.budget().maxGroupsPerPage()) {
                long candidate = metadata + groups.get(end).inputReference().length();
                int continuation = end + 1 < groups.size() ? token(plan, end + 1).length() : 0;
                if (candidate + continuation > plan.budget().maxReferenceBytesPerPage()) break;
                metadata = candidate;
                end++;
            }
            if (index == end && end < groups.size()) {
                throw new IllegalArgumentException("Original SDK group exceeds its admitted page budget");
            }
            var next = end == groups.size() ? Optional.<CompactionPlanPage.Cursor>empty()
                    : Optional.of(new CompactionPlanPage.Cursor(plan, end, Optional.of(token(plan, end))));
            output.add(new CompactionPlanPage(cursor, groups.subList(index, end), next));
            if (next.isEmpty()) return List.copyOf(output);
            cursor = next.orElseThrow();
        } while (true);
    }

    private static String token(CompactionPlan plan, int ordinal) {
        return plan.fingerprint() + ":" + ordinal;
    }
}
