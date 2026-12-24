package org.pangrova.governance.api.quality;

import com.fasterxml.jackson.annotation.JsonInclude;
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
    private static final long MIN_EPOCH_MILLIS = -62_135_596_800_000L;
    private static final long MAX_EPOCH_MILLIS = 253_402_300_799_999L;

    /** Exact UTC Unix millisecond horizon; a member contributes only its observed event bucket. */
    public record TimeCoverage(long windowStartEpochMillis, long windowEndEpochMillis, long bucketMillis,
            int minimumBuckets) {
        public TimeCoverage {
            if (!epoch(windowStartEpochMillis) || !epoch(windowEndEpochMillis)
                    || windowEndEpochMillis <= windowStartEpochMillis || bucketMillis <= 0
                    || bucketMillis > windowEndEpochMillis - windowStartEpochMillis
                    || minimumBuckets < 1 || !coverage(minimumBuckets)
                    || minimumBuckets > 1 + (windowEndEpochMillis - windowStartEpochMillis - 1) / bucketMillis) {
                throw new IllegalArgumentException("Invalid original UTC time coverage horizon");
            }
        }

        /** Returns a canonical zero-based bucket index, never inferred from Stage revision or object time. */
        public long bucket(EventTime event) {
            if (event == null || event.epochMillis() < windowStartEpochMillis
                    || event.epochMillis() >= windowEndEpochMillis) {
                throw new IllegalArgumentException("Original event time is outside the frozen UTC horizon");
            }
            return (event.epochMillis() - windowStartEpochMillis) / bucketMillis;
        }
    }

    /** Producer-attested event extracted from the exact independently verified retained slice bytes. */
    public record EventTime(long epochMillis, String evidenceSliceSha256) {
        public EventTime {
            if (!epoch(epochMillis) || !Sha256Digests.isSha256Hex(evidenceSliceSha256)) {
                throw new IllegalArgumentException("Invalid original event time evidence");
            }
        }
    }

    public record Thresholds(int minimumMemberRequiredPpm, int minimumRequiredPpm, int maximumMemberMissingSensorPpm,
            int maximumMissingSensorPpm, long maximumClockDeviationNanos, int minimumCategories, int minimumSources,
            int minimumRegions, int minimumScenes,
            @JsonInclude(JsonInclude.Include.NON_NULL) TimeCoverage timeCoverage) {
        public Thresholds(int minimumMemberRequiredPpm, int minimumRequiredPpm, int maximumMemberMissingSensorPpm,
                int maximumMissingSensorPpm, long maximumClockDeviationNanos, int minimumCategories, int minimumSources,
                int minimumRegions, int minimumScenes) {
            this(minimumMemberRequiredPpm, minimumRequiredPpm, maximumMemberMissingSensorPpm, maximumMissingSensorPpm,
                    maximumClockDeviationNanos, minimumCategories, minimumSources, minimumRegions, minimumScenes, null);
        }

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
            long clockDeviationNanos, String category, String source, String region, String scene,
            @JsonInclude(JsonInclude.Include.NON_NULL) EventTime eventTime) {
        public Observation(String memberId, String sliceSha256, boolean mediaValid, boolean sourceAllowed,
                boolean labelConsistent, int requiredFields, int presentFields, int expectedSensors, int missingSensors,
                long clockDeviationNanos, String category, String source, String region, String scene) {
            this(memberId, sliceSha256, mediaValid, sourceAllowed, labelConsistent, requiredFields, presentFields,
                    expectedSensors, missingSensors, clockDeviationNanos, category, source, region, scene, null);
        }

        public Observation {
            if (!identifier(memberId) || !Sha256Digests.isSha256Hex(sliceSha256)
                    || !boundedCounts(requiredFields, presentFields, expectedSensors, missingSensors)
                    || clockDeviationNanos < 0
                    || !opaqueIdentifier(category) || !opaqueIdentifier(source)
                    || !opaqueIdentifier(region) || !opaqueIdentifier(scene)) {
                throw new IllegalArgumentException("Invalid bounded external media validation observation");
            }
            if (eventTime != null && !Sha256Digests.equalSha256(sliceSha256, eventTime.evidenceSliceSha256())) {
                throw new IllegalArgumentException("Event time evidence must identify the exact original slice");
            }
        }

        /** The versioned time contract requires an event observation for every member, or for none. */
        public void requireTimeShape(Thresholds thresholds) {
            if ((thresholds.timeCoverage() != null) != (eventTime != null)) {
                throw new IllegalArgumentException("Frozen time coverage requires every original event observation");
            }
        }
    }

    public enum Violation {
        INVALID_MEDIA, DISALLOWED_SOURCE, CONFLICTING_LABEL, MEMBER_REQUIRED_FIELDS,
        MEMBER_MISSING_SENSORS, CLOCK_DEVIATION, AGGREGATE_REQUIRED_FIELDS, AGGREGATE_MISSING_SENSORS,
        CATEGORY_COVERAGE, SOURCE_COVERAGE, REGION_COVERAGE, SCENE_COVERAGE, EVENT_TIME_OUTSIDE_WINDOW, TIME_COVERAGE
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
        var times = new HashSet<Long>();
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
            if (thresholds.timeCoverage() != null) {
                try {
                    times.add(thresholds.timeCoverage().bucket(member.eventTime()));
                } catch (IllegalArgumentException outside) {
                    failures.add(Violation.EVENT_TIME_OUTSIDE_WINDOW);
                }
            }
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
        if (thresholds.timeCoverage() != null && times.size() < thresholds.timeCoverage().minimumBuckets()) {
            failures.add(Violation.TIME_COVERAGE);
        }
        return Set.copyOf(failures);
    }

    /** Length-framed UTF-8, with canonical sorted members; never hash a caller-provided result string. */
    public static String fingerprint(String producer, String validator, Thresholds thresholds,
            List<Observation> observations) {
        var digest = Sha256Digests.sha256();
        var time = thresholds.timeCoverage();
        frame(digest, time == null ? "dataset-media-validator-report-v1" : "dataset-media-validator-report-time-v2",
                producer, validator,
                thresholds.minimumMemberRequiredPpm(), thresholds.minimumRequiredPpm(),
                thresholds.maximumMemberMissingSensorPpm(), thresholds.maximumMissingSensorPpm(),
                thresholds.maximumClockDeviationNanos(), thresholds.minimumCategories(), thresholds.minimumSources(),
                thresholds.minimumRegions(), thresholds.minimumScenes());
        if (time != null) {
            frame(digest, time.windowStartEpochMillis(), time.windowEndEpochMillis(), time.bucketMillis(),
                    time.minimumBuckets());
        }
        frame(digest, observations.size());
        observations.stream().sorted(Comparator.comparing(Observation::memberId, Utf8Order::compareUnsigned))
                .forEach(member -> {
                    member.requireTimeShape(thresholds);
                    frame(digest, member.memberId(), member.sliceSha256(), member.mediaValid(), member.sourceAllowed(),
                            member.labelConsistent(), member.requiredFields(), member.presentFields(),
                            member.expectedSensors(), member.missingSensors(), member.clockDeviationNanos(),
                            member.category(), member.source(), member.region(), member.scene());
                    if (time != null) {
                        frame(digest, member.eventTime().epochMillis(), member.eventTime().evidenceSliceSha256());
                    }
                });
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

    private static boolean epoch(long value) { return value >= MIN_EPOCH_MILLIS && value <= MAX_EPOCH_MILLIS; }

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
