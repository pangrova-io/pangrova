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
public record LanceOrdinaryPlanResult(String planSha256, List<GroupFact> groups) {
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

    /** Constructor used by the actual private bounded JNI planner. */
    public LanceOrdinaryPlanResult(String planSha256, GroupFact[] groups) {
        this(planSha256, List.of(groups));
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
        long retainedBytes = original.orderedReceipts().stream().skip(1)
                .mapToLong(v -> v.getRevision().getSizeBytes()).reduce(0, Math::addExact);
        if (files > original.orderedReceipts().size() - 1L || bytes > retainedBytes) {
            throw new IllegalArgumentException("Ordinary SDK plan exceeds the complete original source inventory");
        }
        String manifest = HexFormat.of().formatHex(source.getManifestSha256().getDigest().toByteArray());
        var scope = new CompactionPlan.Scope(request.tableSha256(), UNPARTITIONED, OptionalInt.empty());
        var plan = admission(request);
        var work = new ArrayList<CompactionPlan.Group>(groups.size());
        for (var group : groups) {
            var reference = new LanceOrdinaryRewriteGroup(manifest, planSha256, group.ordinal(), group.taskSha256(),
                    group.inventorySha256(), group.inputFiles(), group.inputBytes(), group.physicalRows(), profile);
            work.add(new CompactionPlan.Group(group.ordinal(), scope, group.inventorySha256(),
                    reference.inputReference(), group.inputFiles(), group.inputBytes(), profile.nativeBytes()));
        }
        return paginate(plan, work);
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
