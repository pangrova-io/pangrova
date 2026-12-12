package org.pangrova.scheduler.admission;

import org.junit.jupiter.api.Test;
import org.pangrova.scheduler.api.enums.StageGraphDefect;
import org.pangrova.scheduler.api.exception.StageGraphException;
import org.pangrova.scheduler.admission.StageScheduler.StageInfo;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatNoException;

class StageSchedulerTest {
    private final StageScheduler scheduler = new StageScheduler();

    @Test
    void ordersEachStageAfterItsDependencies() {
        var order = scheduler.scheduleStages(List.of(
                stage("scan", List.of()),
                stage("filter", List.of("scan")),
                stage("join", List.of("filter")),
                stage("aggregate", List.of("join"))));

        assertThat(order).containsExactly("scan", "filter", "join", "aggregate");
    }

    @Test
    void placesDeclaredOutputsLastAcrossIndependentBranches() {
        var order = scheduler.scheduleStages(List.of(
                stage("output", List.of("left", "right"), true),
                stage("left", List.of("probe")),
                stage("probe", List.of()),
                stage("right", List.of("build")),
                stage("build", List.of())));

        assertThat(order).endsWith("output");
        assertPrecedes(order, "probe", "left");
        assertPrecedes(order, "left", "output");
        assertPrecedes(order, "build", "right");
        assertPrecedes(order, "right", "output");
    }

    @Test
    void repeatedSchedulingYieldsTheSameOrder() {
        var stages = List.of(
                stage("a", List.of()),
                stage("b", List.of()),
                stage("c", List.of("a", "b")),
                stage("d", List.of("b")),
                stage("e", List.of("c", "d"), true));

        assertThat(scheduler.scheduleStages(stages)).isEqualTo(scheduler.scheduleStages(stages));
    }

    @Test
    void duplicateStageIdIsReportedAsADuplicateNotACycle() {
        assertDefect(StageGraphDefect.DUPLICATE_STAGE_ID, List.of(
                stage("scan", List.of()),
                stage("scan", List.of("scan"))));
    }

    @Test
    void unknownDependencyIsReportedAsUndeclaredNotACycle() {
        assertDefect(StageGraphDefect.UNDECLARED_DEPENDENCY, List.of(
                stage("join", List.of("missing"))));
    }

    @Test
    void cycleNamesTheParticipatingStages() {
        assertDefect(StageGraphDefect.CYCLE, List.of(
                stage("ready", List.of()),
                stage("left", List.of("right")),
                stage("right", List.of("left"))), "left", "right");
    }

    @Test
    void declaredOutputThatFeedsAnotherStageIsRejected() {
        assertDefect(StageGraphDefect.OUTPUT_NOT_SINK, List.of(
                stage("partial", List.of(), true),
                stage("final", List.of("partial"), true)), "partial", "final");
    }

    @Test
    void selfAndRepeatedDependenciesAreRejectedDistinctly() {
        assertDefect(StageGraphDefect.SELF_DEPENDENCY, List.of(stage("scan", List.of("scan"))));
        assertDefect(StageGraphDefect.DUPLICATE_DEPENDENCY, List.of(
                stage("seed", List.of()),
                stage("scan", List.of("seed", "seed"))));
    }

    @Test
    void blankAndNullDescriptorsAreRejectedAsMissingIdentifiers() {
        assertDefect(StageGraphDefect.MISSING_STAGE_ID, List.of(stage(" ", List.of())));
        assertThatExceptionOfType(StageGraphException.class)
                .isThrownBy(() -> scheduler.scheduleStages(Arrays.asList((StageInfo) null)));
    }

    @Test
    void validationAcceptsTheOrderItWouldReturn() {
        assertThatNoException().isThrownBy(() -> scheduler.validateDag(List.of(
                stage("leaf", List.of()),
                stage("middle", List.of("leaf")),
                stage("output", List.of("middle"), true))));
        assertDefect(StageGraphDefect.CYCLE, List.of(
                stage("left", List.of("right")),
                stage("right", List.of("left"))));
    }

    @Test
    void emptyGraphHasNoStagesToOrder() {
        assertThat(scheduler.scheduleStages(List.of())).isEmpty();
    }

    private void assertDefect(StageGraphDefect expected, List<StageInfo> stages, String... mentions) {
        assertThatExceptionOfType(StageGraphException.class)
                .isThrownBy(() -> scheduler.scheduleStages(stages))
                .satisfies(failure -> {
                    assertThat(failure.defect()).isEqualTo(expected);
                    for (String mention : mentions) {
                        assertThat(failure).hasMessageContaining(mention);
                    }
                });
    }

    private static void assertPrecedes(List<String> order, String before, String after) {
        assertThat(order.indexOf(before)).isLessThan(order.indexOf(after));
    }

    private static StageInfo stage(String id, List<String> dependencies) {
        return stage(id, dependencies, false);
    }

    private static StageInfo stage(String id, List<String> dependencies, boolean output) {
        return new StageInfo(id, dependencies, output);
    }
}
