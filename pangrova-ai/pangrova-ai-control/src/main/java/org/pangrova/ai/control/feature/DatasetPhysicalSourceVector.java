package org.pangrova.ai.control.feature;

import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.substrait.IndependentUnionInputs;

import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Immutable occurrence commitment for a strict, independently readable retained source union. */
@Internal
public record DatasetPhysicalSourceVector(String planSha256, List<Occurrence> occurrences) {
    public record Occurrence(int id, DatasetSourceHold hold, String scopeSha256, String branchSha256) {
        public Occurrence {
            if (id < 0 || id >= DatasetSourceHold.MAX_SOURCES
                    || !Sha256Digests.isSha256Hex(scopeSha256) || !Sha256Digests.isSha256Hex(branchSha256)) {
                throw new IllegalArgumentException("Invalid physical source occurrence");
            }
            Objects.requireNonNull(hold);
        }
    }

    public DatasetPhysicalSourceVector {
        occurrences = List.copyOf(occurrences);
        if (!Sha256Digests.isSha256Hex(planSha256) || occurrences.size() < 2
                || occurrences.size() > DatasetSourceHold.MAX_SOURCES) {
            throw new IllegalArgumentException("Invalid physical source vector");
        }
        var sources = new java.util.HashSet<String>();
        for (int index = 0; index < occurrences.size(); index++) {
            var occurrence = occurrences.get(index);
            if (occurrence.id() != index || !sources.add(occurrence.hold().source().id())) {
                throw new IllegalArgumentException("Physical source occurrences must be distinct and ordered");
            }
        }
    }

    /** The same admitted immutable plan and pinned members are independently checked on every reopen. */
    public static DatasetPhysicalSourceVector from(TrainingDatasetLifecycleStore.Version version,
            FeatureCatalogStore.TrainingDatasetVersion logical,
            List<TrainingDatasetLifecycleStore.SourceHoldStatus> held,
            Map<String, String> scopes, String authorizationScopeSha256) {
        if (!version.definition().publicSnapshotVector()
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || version.state() != TrainingDatasetState.PUBLISHED
                || version.pinState() != TrainingDatasetPinState.PINNED
                || held.stream().anyMatch(member -> member.state() != TrainingDatasetPinState.PINNED)
                || !Sha256Digests.matchesSha256(logical.normalizedPlan(), logical.normalizedPlanSha256())) {
            throw new IllegalStateException("Physical vector requires its original pinned protected publication");
        }
        var holds = DatasetSourceHold.validate(held.stream().map(
                TrainingDatasetLifecycleStore.SourceHoldStatus::hold).toList(), version.definition(),
                logical.sourceSnapshots());
        var intent = version.intent().orElseThrow();
        DatasetSourceHold.requireAuthority(holds, version.definition(), intent);
        String published = TrainingDatasetLifecycleStore.publishedVectorManifest(version.definition(), logical,
                intent, authorizationScopeSha256, holds);
        if (!published.equals(version.snapshot().orElseThrow().manifestSha256())) {
            throw new IllegalStateException("Physical vector differs from the original logical publication");
        }
        var bySource = new HashMap<String, DatasetSourceHold>();
        holds.forEach(hold -> bySource.put(hold.source().id(), hold));
        if (!bySource.keySet().equals(scopes.keySet())) {
            throw new IllegalArgumentException("Physical vector scopes differ from the exact retained sources");
        }
        var bytes = logical.normalizedPlan();
        var branches = IndependentUnionInputs.prove(bytes, bySource.keySet()).orElseThrow(
                () -> new IllegalArgumentException("Physical vector requires independently readable union branches"));
        var branchPlans = IndependentUnionInputs.branchPlans(bytes, bySource.keySet());
        var occurrences = branches.stream().map(branch -> new Occurrence(branch.ordinal(),
                bySource.get(branch.sourceId()), scopes.get(branch.sourceId()),
                Sha256Digests.sha256Hex(branchPlans.get(branch.ordinal()))))
                .toList();
        return new DatasetPhysicalSourceVector(logical.normalizedPlanSha256(), occurrences);
    }

    /** Independently observed immutable namespace for every retained source. */
    public Map<String, String> scopes() {
        var scopes = new HashMap<String, String>();
        for (var occurrence : occurrences) {
            scopes.put(occurrence.hold().source().id(), occurrence.scopeSha256());
        }
        return Map.copyOf(scopes);
    }

    public Occurrence requireSource(String id) {
        return occurrences.stream().filter(occurrence -> occurrence.hold().source().id().equals(id)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Descriptor has no original source occurrence"));
    }

    /** Commits all immutable scope identities, including a source with zero physical members. */
    public String sha256() {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "dataset-physical-source-vector-v1");
        Sha256Digests.updateUtf8Frame(digest, planSha256);
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(occurrences.size()));
        for (var occurrence : occurrences) {
            var hold = occurrence.hold();
            var source = hold.source();
            for (String field : List.of(Integer.toString(occurrence.id()), source.id(), source.snapshot(),
                    source.format(), source.uuid(), source.location(), source.schemaFingerprint(), hold.catalogSha256(),
                    hold.readIdentity(), hold.owner(), occurrence.scopeSha256(), occurrence.branchSha256())) {
                Sha256Digests.updateUtf8Frame(digest, field);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
