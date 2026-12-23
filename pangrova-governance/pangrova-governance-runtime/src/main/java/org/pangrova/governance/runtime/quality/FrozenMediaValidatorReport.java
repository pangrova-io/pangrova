package org.pangrova.governance.runtime.quality;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;

import java.nio.charset.StandardCharsets;

import java.security.MessageDigest;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Producer-attested external validation, never evidence that Pangrova ran an industry decoder or model. */
public record FrozenMediaValidatorReport(String producerIdentitySha256, String validatorArtifactSha256,
        String reportSha256, Thresholds thresholds, List<Observation> members) {
    private static final int MAX_MEMBERS = 256;
    private static final int MAX_COUNT = 1_000_000;
    private static final long PPM = 1_000_000L;

    public record Thresholds(int minimumMemberRequiredPpm, int minimumRequiredPpm, int maximumMemberMissingSensorPpm,
            int maximumMissingSensorPpm, long maximumClockDeviationNanos, int minimumCategories, int minimumSources,
            int minimumRegions, int minimumScenes) {
        public Thresholds {
            if (!ratio(minimumMemberRequiredPpm) || !ratio(minimumRequiredPpm)
                    || !ratio(maximumMemberMissingSensorPpm) || !ratio(maximumMissingSensorPpm)
                    || maximumClockDeviationNanos < 0 || !coverage(minimumCategories) || !coverage(minimumSources)
                    || !coverage(minimumRegions) || !coverage(minimumScenes)) {
                throw new IllegalArgumentException("Invalid external media validation thresholds");
            }
        }
    }

    /** Only bounded metadata; no business labels, source URLs or decoded media are held here. */
    public record Observation(String memberId, String sliceSha256, boolean mediaValid, boolean sourceAllowed,
            boolean labelConsistent, int requiredFields, int presentFields, int expectedSensors, int missingSensors,
            long clockDeviationNanos, String category, String source, String region, String scene) {
        public Observation {
            if (!identifier(memberId) || !Sha256Digests.isSha256Hex(sliceSha256)
                    || !boundedCounts(requiredFields, presentFields, expectedSensors, missingSensors)
                    || clockDeviationNanos < 0
                    || !opaqueIdentifier(category) || !opaqueIdentifier(source)
                    || !opaqueIdentifier(region) || !opaqueIdentifier(scene)) {
                throw new IllegalArgumentException("Invalid bounded external media validation observation");
            }
        }
    }

    public enum Violation {
        INVALID_MEDIA, DISALLOWED_SOURCE, CONFLICTING_LABEL, MEMBER_REQUIRED_FIELDS,
        MEMBER_MISSING_SENSORS, CLOCK_DEVIATION, AGGREGATE_REQUIRED_FIELDS, AGGREGATE_MISSING_SENSORS,
        CATEGORY_COVERAGE, SOURCE_COVERAGE, REGION_COVERAGE, SCENE_COVERAGE
    }

    public FrozenMediaValidatorReport {
        if (!Sha256Digests.isSha256Hex(producerIdentitySha256)
                || !Sha256Digests.isSha256Hex(validatorArtifactSha256) || !Sha256Digests.isSha256Hex(reportSha256)
                || thresholds == null || members == null || members.isEmpty() || members.size() > MAX_MEMBERS
                || members.stream().anyMatch(java.util.Objects::isNull)) {
            throw new IllegalArgumentException("Invalid bounded producer-attested media validation report");
        }
        members = members.stream()
                .sorted(Comparator.comparing(Observation::memberId, Utf8Order::compareUnsigned)).toList();
        if (members.stream().map(Observation::memberId).distinct().count() != members.size()
                || !Sha256Digests.equalSha256(reportSha256,
                        fingerprint(producerIdentitySha256, validatorArtifactSha256, thresholds, members))) {
            throw new IllegalArgumentException("External media report digest or member roster differs");
        }
    }

    @Override public List<Observation> members() { return List.copyOf(members); }

    /** The immutable report is attested by the currently authenticated original Dataset owner. */
    public void requireProducer(String tenant, String principal) {
        if (tenant == null || principal == null
                || !Sha256Digests.equalSha256(producerIdentitySha256, producerIdentity(tenant, principal))) {
            throw new IllegalArgumentException(
                    "External validator report was not attested by the original Dataset owner");
        }
    }

    /** Tenant and authenticated principal are separately framed, never concatenated ambiguously. */
    public static String producerIdentity(String tenant, String principal) {
        if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()) {
            throw new IllegalArgumentException("External validator producer identity is absent");
        }
        var digest = Sha256Digests.sha256();
        frame(digest, "dataset-media-validator-producer-v1", tenant, principal);
        return HexFormat.of().formatHex(digest.digest());
    }

    /** No omitted, foreign or extra member can qualify the original roster. */
    public void requireExactRoster(Set<String> originalMembers) {
        if (!members.stream().map(Observation::memberId).collect(Collectors.toUnmodifiableSet())
                .equals(originalMembers)) {
            throw new IllegalArgumentException(
                    "External validator report must cover the original media roster exactly");
        }
    }

    /** Declared slice digests for comparison to the independently verified retained bytes. */
    public Map<String, String> memberDigests() {
        return members.stream().collect(Collectors.toUnmodifiableMap(Observation::memberId, Observation::sliceSha256));
    }

    /** Computes mandatory member and weighted aggregate checks without truncating ratios. */
    public Set<Violation> violations() {
        var failures = EnumSet.noneOf(Violation.class);
        long required = 0;
        long present = 0;
        long expected = 0;
        long missing = 0;
        var categories = new HashSet<String>();
        var sources = new HashSet<String>();
        var regions = new HashSet<String>();
        var scenes = new HashSet<String>();
        for (var member : members) {
            if (!member.mediaValid()) failures.add(Violation.INVALID_MEDIA);
            if (!member.sourceAllowed()) failures.add(Violation.DISALLOWED_SOURCE);
            if (!member.labelConsistent()) failures.add(Violation.CONFLICTING_LABEL);
            if (below(member.presentFields(), member.requiredFields(), thresholds.minimumMemberRequiredPpm())) {
                failures.add(Violation.MEMBER_REQUIRED_FIELDS);
            }
            if (above(member.missingSensors(), member.expectedSensors(), thresholds.maximumMemberMissingSensorPpm())) {
                failures.add(Violation.MEMBER_MISSING_SENSORS);
            }
            if (member.clockDeviationNanos() > thresholds.maximumClockDeviationNanos()) {
                failures.add(Violation.CLOCK_DEVIATION);
            }
            required += member.requiredFields();
            present += member.presentFields();
            expected += member.expectedSensors();
            missing += member.missingSensors();
            categories.add(member.category());
            sources.add(member.source());
            regions.add(member.region());
            scenes.add(member.scene());
        }
        if (below(present, required, thresholds.minimumRequiredPpm())) {
            failures.add(Violation.AGGREGATE_REQUIRED_FIELDS);
        }
        if (above(missing, expected, thresholds.maximumMissingSensorPpm())) {
            failures.add(Violation.AGGREGATE_MISSING_SENSORS);
        }
        if (coverageCount(categories) < thresholds.minimumCategories()) failures.add(Violation.CATEGORY_COVERAGE);
        if (coverageCount(sources) < thresholds.minimumSources()) failures.add(Violation.SOURCE_COVERAGE);
        if (coverageCount(regions) < thresholds.minimumRegions()) failures.add(Violation.REGION_COVERAGE);
        if (coverageCount(scenes) < thresholds.minimumScenes()) failures.add(Violation.SCENE_COVERAGE);
        return Set.copyOf(failures);
    }

    /** Length-framed UTF-8, with canonical sorted members; never hash a caller-provided result string. */
    public static String fingerprint(String producer, String validator, Thresholds thresholds,
            List<Observation> observations) {
        var digest = Sha256Digests.sha256();
        frame(digest, "dataset-media-validator-report-v1", producer, validator,
                thresholds.minimumMemberRequiredPpm(), thresholds.minimumRequiredPpm(),
                thresholds.maximumMemberMissingSensorPpm(), thresholds.maximumMissingSensorPpm(),
                thresholds.maximumClockDeviationNanos(), thresholds.minimumCategories(), thresholds.minimumSources(),
                thresholds.minimumRegions(), thresholds.minimumScenes(), observations.size());
        observations.stream().sorted(Comparator.comparing(Observation::memberId, Utf8Order::compareUnsigned))
                .forEach(member -> frame(digest, member.memberId(), member.sliceSha256(),
                        member.mediaValid(), member.sourceAllowed(),
                        member.labelConsistent(), member.requiredFields(), member.presentFields(),
                        member.expectedSensors(), member.missingSensors(), member.clockDeviationNanos(),
                        member.category(), member.source(), member.region(), member.scene()));
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void frame(MessageDigest digest, Object... values) {
        for (var value : values) Sha256Digests.updateUtf8Frame(digest, value.toString());
    }

    private static boolean boundedCounts(int required, int present, int expected, int missing) {
        return required >= 1 && required <= MAX_COUNT && present >= 0 && present <= required
                && expected >= 0 && expected <= MAX_COUNT && missing >= 0 && missing <= expected;
    }

    private static boolean identifier(String value) {
        return value != null && !value.isBlank() && StandardCharsets.UTF_8.newEncoder().canEncode(value)
                && value.getBytes(StandardCharsets.UTF_8).length <= 128
                && value.codePoints().noneMatch(Character::isISOControl);
    }

    private static boolean opaqueIdentifier(String value) {
        return value != null && value.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}");
    }

    private static boolean ratio(int value) { return value >= 0 && value <= PPM; }

    private static boolean coverage(int value) { return value >= 0 && value <= MAX_MEMBERS; }

    private static int coverageCount(Set<String> groups) {
        return groups.size() - (groups.contains("NOT_APPLICABLE") ? 1 : 0);
    }

    private static boolean below(long numerator, long denominator, int minimumPpm) {
        return numerator * PPM < denominator * minimumPpm;
    }

    private static boolean above(long numerator, long denominator, int maximumPpm) {
        return numerator * PPM > denominator * maximumPpm;
    }
}
