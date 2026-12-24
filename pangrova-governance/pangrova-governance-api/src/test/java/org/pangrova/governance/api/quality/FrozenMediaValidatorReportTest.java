package org.pangrova.governance.api.quality;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport.Observation;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport.Thresholds;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport.Violation;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FrozenMediaValidatorReportTest {
    private static final String PRODUCER = FrozenMediaValidatorReport.producerIdentity("tenant-a", "fixture-owner");
    private static final String VALIDATOR = "a".repeat(64);

    @Test
    void exactWeightedBoundsAndCoverageRequireBothMemberAndAggregateRules() {
        var thresholds = new Thresholds(800_000, 900_000, 500_000, 250_000, 5, 2, 2, 2, 2);
        var one = new Observation("样本一", "1".repeat(64), true, true, true,
                10, 8, 2, 1, 5, "cat-a", "src-a", "region-a", "scene-a");
        var two = new Observation("sample-b", "2".repeat(64), true, true, true,
                10, 10, 2, 0, 4, "cat-b", "src-b", "region-b", "scene-b");
        var report = report(thresholds, List.of(one, two));
        assertThat(report.violations()).isEmpty();
        assertThat(report.reportSha256()).isEqualTo("c9e8784c4c65e4ff4e4262eb216c9deeb247a5075a1ec1d65b901400ddd97f75");
        report.requireProducer("tenant-a", "fixture-owner");
        report.requireExactRoster(Set.of("sample-b", "样本一"));
        assertThatThrownBy(() -> report.requireProducer("tenant-b", "fixture-owner"))
                .hasMessageContaining("original Dataset owner");
        assertThat(report.reportSha256()).isEqualTo(report(thresholds, List.of(two, one)).reportSha256());
        assertThatThrownBy(() -> report.requireProducer("tenant-a", "untrusted")).hasMessageContaining("original Dataset owner");
        assertThatThrownBy(() -> report.requireExactRoster(Set.of("foreign", "sample-b")))
                .hasMessageContaining("original media roster");

        var bad = new Observation("sample-b", "2".repeat(64), false, false, false,
                10, 0, 2, 2, 6, "cat-a", "src-a", "region-a", "scene-a");
        assertThat(report(thresholds, List.of(one, bad)).violations()).containsExactlyInAnyOrder(
                Violation.INVALID_MEDIA, Violation.DISALLOWED_SOURCE, Violation.CONFLICTING_LABEL,
                Violation.MEMBER_REQUIRED_FIELDS, Violation.MEMBER_MISSING_SENSORS, Violation.CLOCK_DEVIATION,
                Violation.AGGREGATE_REQUIRED_FIELDS, Violation.AGGREGATE_MISSING_SENSORS,
                Violation.CATEGORY_COVERAGE, Violation.SOURCE_COVERAGE, Violation.REGION_COVERAGE, Violation.SCENE_COVERAGE);
        assertThatThrownBy(() -> new FrozenMediaValidatorReport(PRODUCER, VALIDATOR, report.reportSha256(),
                thresholds, List.of(one, bad))).hasMessageContaining("report digest");
    }

    @Test
    void notApplicableCoverageDoesNotInventSensorsOrClasses() {
        var member = new Observation("image", "1".repeat(64), true, true, true,
                1, 1, 0, 0, 0, "NOT_APPLICABLE", "src-a", "NOT_APPLICABLE", "NOT_APPLICABLE");
        var noSensorRule = new Thresholds(1_000_000, 1_000_000, 0, 0, 0, 0, 1, 0, 0);
        assertThat(report(noSensorRule, List.of(member)).violations()).isEmpty();
        var classRule = new Thresholds(1_000_000, 1_000_000, 0, 0, 0, 1, 1, 1, 1);
        assertThat(report(classRule, List.of(member)).violations()).containsExactlyInAnyOrder(
                Violation.CATEGORY_COVERAGE, Violation.REGION_COVERAGE, Violation.SCENE_COVERAGE);
    }

    @Test
    void frozenTimeHorizonBindsActualSliceAndDistinctUtcBuckets() {
        var time = new FrozenMediaValidatorReport.TimeCoverage(1000, 4000, 1000, 2);
        var thresholds = new Thresholds(800_000, 900_000, 500_000, 250_000, 5, 2, 2, 2, 2, time);
        var one = new Observation("样本一", "1".repeat(64), true, true, true,
                10, 8, 2, 1, 5, "cat-a", "src-a", "region-a", "scene-a",
                new FrozenMediaValidatorReport.EventTime(1000, "1".repeat(64)));
        var two = eventTwo(2000);
        var good = report(thresholds, List.of(one, two));
        assertThat(good.violations()).isEmpty();
        assertThat(good.reportSha256()).isEqualTo("c2c60aafea53ac4d550f48822dfb9712a4118c6247a8abf64fe00ceea668aab8");
        assertThat(report(thresholds, List.of(two, one)).reportSha256()).isEqualTo(good.reportSha256());
        assertThat(report(thresholds, List.of(one, eventTwo(1999))).violations()).contains(Violation.TIME_COVERAGE);
        assertThat(report(thresholds, List.of(one, eventTwo(4000))).violations())
                .contains(Violation.EVENT_TIME_OUTSIDE_WINDOW, Violation.TIME_COVERAGE);
        var missing = new Observation("sample-b", "2".repeat(64), true, true, true,
                10, 10, 2, 0, 4, "cat-b", "src-b", "region-b", "scene-b");
        assertThatThrownBy(() -> report(thresholds, List.of(one, missing))).hasMessageContaining("event observation");
        assertThatThrownBy(() -> new Observation("sample-b", "2".repeat(64), true, true, true,
                10, 10, 2, 0, 4, "cat-b", "src-b", "region-b", "scene-b",
                new FrozenMediaValidatorReport.EventTime(2000, "1".repeat(64)))).hasMessageContaining("exact original slice");
        assertThatThrownBy(() -> new FrozenMediaValidatorReport.TimeCoverage(1000, 4000, 1000, 4))
                .hasMessageContaining("coverage horizon");
    }

    private static Observation eventTwo(long time) {
        return new Observation("sample-b", "2".repeat(64), true, true, true,
                10, 10, 2, 0, 4, "cat-b", "src-b", "region-b", "scene-b",
                new FrozenMediaValidatorReport.EventTime(time, "2".repeat(64)));
    }

    private static FrozenMediaValidatorReport report(Thresholds thresholds, List<Observation> members) {
        return new FrozenMediaValidatorReport(PRODUCER, VALIDATOR,
                FrozenMediaValidatorReport.fingerprint(PRODUCER, VALIDATOR, thresholds, members), thresholds, members);
    }
}
