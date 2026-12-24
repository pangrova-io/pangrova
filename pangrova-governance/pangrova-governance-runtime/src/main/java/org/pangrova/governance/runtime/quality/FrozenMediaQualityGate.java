package org.pangrova.governance.runtime.quality;

import org.pangrova.common.crypto.Sha256Digests;

import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Deterministic production rules over the exact proved payload roster, not current paths. */
public final class FrozenMediaQualityGate {
    private static final int MAX_MEMBERS = 256;
    private static final int MAX_COHORT_MEMBERS = 128;

    public enum Split { TRAIN, VALIDATION, TEST }

    public enum AllowedUse { TRAINING, EVALUATION }

    public enum Violation {
        DUPLICATE_INTERVAL, CROSS_SPLIT_GROUP, CROSS_SPLIT_OVERLAP, SPLIT_BELOW_MINIMUM, EMPTY_MEDIA,
        CROSS_SPLIT_COHORT
    }

    /** Binds each original member to a declared business grouping and split. */
    public record Assignment(String memberId, String groupId, Split split) {
        public Assignment {
            requireIdentifier(memberId);
            requireIdentifier(groupId);
            Objects.requireNonNull(split);
        }
    }

    public enum CohortKind { DOCUMENT, EPISODE, DRIVE, REVIEWED_NEAR_DUPLICATE }

    /** One explicitly reviewed overlapping business or content cohort, not a generated similarity decision. */
    public record Cohort(String id, CohortKind kind, String evidenceSha256, List<String> members) {
        public Cohort {
            requireIdentifier(id);
            Objects.requireNonNull(kind);
            Sha256Digests.requireSha256(evidenceSha256, "frozen media cohort review evidence");
            members = List.copyOf(members).stream().sorted().toList();
            if (members.size() < 2 || members.size() > MAX_COHORT_MEMBERS
                    || members.stream().distinct().count() != members.size()) {
                throw new IllegalArgumentException("A frozen media cohort requires distinct bounded members");
            }
            members.forEach(FrozenMediaQualityGate::requireIdentifier);
        }

        @Override public List<String> members() { return List.copyOf(members); }
    }

    /** Explicit policy including the allowed-use metadata and minimum independent split sizes. */
    public record Policy(String revision, List<AllowedUse> allowedUses, Map<Split, Integer> minimumCounts,
            List<Assignment> assignments, List<Cohort> cohorts) {
        public Policy(String revision, List<AllowedUse> allowedUses, Map<Split, Integer> minimumCounts,
                List<Assignment> assignments) {
            this(revision, allowedUses, minimumCounts, assignments, List.of());
        }

        public Policy {
            requireIdentifier(revision);
            allowedUses = List.copyOf(allowedUses).stream().distinct().sorted().toList();
            minimumCounts = Map.copyOf(minimumCounts);
            assignments = List.copyOf(assignments).stream().sorted(Comparator.comparing(Assignment::memberId))
                    .toList();
            cohorts = List.copyOf(cohorts).stream().sorted(Comparator.comparing(Cohort::id)).toList();
            if (cohorts.size() > MAX_COHORT_MEMBERS
                    || cohorts.stream().map(Cohort::id).distinct().count() != cohorts.size()) {
                throw new IllegalArgumentException("Frozen media cohort identities must be distinct and bounded");
            }
            if (allowedUses.isEmpty() || assignments.isEmpty() || assignments.size() > MAX_MEMBERS
                    || assignments.stream().map(Assignment::memberId).distinct().count() != assignments.size()
                    || minimumCounts.isEmpty()
                    || minimumCounts.values().stream().anyMatch(count -> count < 1 || count > MAX_MEMBERS)) {
                throw new IllegalArgumentException("Invalid frozen media quality policy bounds or coverage");
            }
        }

        @Override public List<AllowedUse> allowedUses() { return List.copyOf(allowedUses); }

        @Override public Map<Split, Integer> minimumCounts() { return Map.copyOf(minimumCounts); }

        @Override public List<Assignment> assignments() { return List.copyOf(assignments); }

        @Override public List<Cohort> cohorts() { return List.copyOf(cohorts); }

    }

    /** Digest is the verified full object; interval selects the declared original bytes. */
    public record Member(String memberId, String contentSha256, long offset, long length) {
        public Member {
            requireIdentifier(memberId);
            Sha256Digests.requireSha256(contentSha256, "proved media object");
            if (offset < 0 || length < 0 || offset > Long.MAX_VALUE - length) {
                throw new IllegalArgumentException("Invalid proved Dataset media quality extent");
            }
        }
    }

    /** Contains only immutable identities and bounded aggregate validation evidence. */
    public record Report(String definitionSha256, String proofRootSha256, String policySha256,
            Map<Split, Integer> splitCounts, Set<Violation> violations) {
        public Report {
            splitCounts = Map.copyOf(splitCounts);
            violations = Set.copyOf(violations);
        }

        @Override public Map<Split, Integer> splitCounts() { return Map.copyOf(splitCounts); }

        @Override public Set<Violation> violations() { return Set.copyOf(violations); }

        /** A candidate changes its disposition only after a newly frozen policy or roster is evaluated. */
        public boolean allowsPublication() {
            return violations.isEmpty();
        }
    }

    private record Interval(String contentSha256, long start, long stop, Split split) {
        @Override
        public boolean equals(Object other) {
            return this == other || other instanceof Interval interval
                    && start == interval.start && stop == interval.stop && split == interval.split
                    && Sha256Digests.equalSha256(contentSha256, interval.contentSha256);
        }

        @Override
        public int hashCode() {
            return Objects.hash(contentSha256, start, stop, split);
        }
    }

    private record ExactContent(String digest, long start, long stop) {}

    private FrozenMediaQualityGate() {}

    /** Recalculates the decision solely from one canonical policy and one exact Worker-proved roster. */
    public static Report evaluate(String definitionSha256, String proofRootSha256, String policySha256,
            Policy policy, List<Member> members) {
        Sha256Digests.requireSha256(definitionSha256, "Dataset quality definition");
        Sha256Digests.requireSha256(proofRootSha256, "Dataset quality proof root");
        Sha256Digests.requireSha256(policySha256, "Dataset quality policy");
        var lookup = new HashMap<String, Member>();
        for (var member : members) {
            if (lookup.put(member.memberId(), member) != null) {
                throw new IllegalArgumentException("Proved media roster contains duplicate member identities");
            }
        }
        requireExactRoster(policy, lookup.keySet());
        var splitCounts = new EnumMap<Split, Integer>(Split.class);
        var groupSplits = new HashMap<String, Split>();
        var exactContents = new HashSet<ExactContent>();
        var violations = java.util.EnumSet.noneOf(Violation.class);
        var intervals = new java.util.ArrayList<Interval>(members.size());
        for (var declared : policy.assignments()) {
            var member = lookup.get(declared.memberId());
            splitCounts.merge(declared.split(), 1, Integer::sum);
            var previous = groupSplits.putIfAbsent(declared.groupId(), declared.split());
            if (previous != null && previous != declared.split()) {
                violations.add(Violation.CROSS_SPLIT_GROUP);
            }
            long end = member.offset() + member.length();
            if (member.length() == 0) {
                violations.add(Violation.EMPTY_MEDIA);
            }
            if (!exactContents.add(new ExactContent(member.contentSha256(), member.offset(), end))) {
                violations.add(Violation.DUPLICATE_INTERVAL);
            }
            intervals.add(new Interval(member.contentSha256(), member.offset(), end, declared.split()));
        }
        if (separatesCohort(policy)) {
            violations.add(Violation.CROSS_SPLIT_COHORT);
        }
        if (overlapsAcrossSplits(intervals)) {
            violations.add(Violation.CROSS_SPLIT_OVERLAP);
        }
        policy.minimumCounts().forEach((split, count) -> {
            if (splitCounts.getOrDefault(split, 0) < count) {
                violations.add(Violation.SPLIT_BELOW_MINIMUM);
            }
        });
        return new Report(definitionSha256, proofRootSha256, policySha256, splitCounts, violations);
    }

    /** The published policy covers exactly the original member IDs, never a selected subset. */
    public static void requireExactRoster(Policy policy, Set<String> originalMemberIds) {
        if (!policy.assignments().stream().map(Assignment::memberId)
                .collect(java.util.stream.Collectors.toUnmodifiableSet()).equals(originalMemberIds)) {
            throw new IllegalArgumentException("Media quality policy must cover every original frozen member exactly");
        }
        for (var cohort : policy.cohorts()) {
            if (!originalMemberIds.containsAll(cohort.members())) {
                throw new IllegalArgumentException(
                        "Media quality cohort must use only its exact original frozen roster");
            }
        }
    }

    private static boolean separatesCohort(Policy policy) {
        var byMember = new HashMap<String, Split>();
        policy.assignments().forEach(assignment -> byMember.put(assignment.memberId(), assignment.split()));
        for (var cohort : policy.cohorts()) {
            var members = cohort.members();
            var first = byMember.get(members.get(0));
            if (members.stream().anyMatch(member -> byMember.get(member) != first)) {
                return true;
            }
        }
        return false;
    }

    private static boolean overlapsAcrossSplits(List<Interval> intervals) {
        intervals.sort(Comparator.comparing(Interval::contentSha256).thenComparingLong(Interval::start));
        var ends = new EnumMap<Split, Long>(Split.class);
        String digest = null;
        for (var range : intervals) {
            if (digest == null || !Sha256Digests.equalSha256(digest, range.contentSha256())) {
                ends.clear();
                digest = range.contentSha256();
            }
            if (range.start() == range.stop()) {
                continue;
            }
            if (ends.entrySet().stream().anyMatch(prior -> prior.getKey() != range.split()
                    && prior.getValue() > range.start())) {
                return true;
            }
            ends.merge(range.split(), range.stop(), Math::max);
        }
        return false;
    }

    private static void requireIdentifier(String id) {
        if (id == null || id.isBlank() || id.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 128) {
            throw new IllegalArgumentException("Invalid frozen media quality identifier");
        }
    }
}
