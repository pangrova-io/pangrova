package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Retained;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Physical;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Public SQL, original Meta source retention, Native execution and scheduled publication. */
@E2ETest
@Isolated
class IndependentContinuousQueryRetainedFullE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String SOURCE = "spec_catalog.default.cq_original_source";
    private static final int TARGET=1, BEFORE=2, BASE_PHYSICAL=3;
    private static final String LOGICAL = "spec_catalog.default.cq_original_full";

    @Test
    void scheduledFullRefreshKeepsAndReleasesEachOriginalSnapshot() throws Exception {
        try (var storage=new IndependentStageStorage();var processes = new IndependentLocalProcesses()) {
            try {
                processes.enableScheduledMaterializations();
                IndependentMaterializationFixture.start(processes, storage, SOURCE, "id");
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (17)", FLIGHT);
                processes.query("CREATE CONTINUOUS QUERY " + LOGICAL
                        + " REFRESH EVERY 'PT20S' AS SELECT id FROM " + SOURCE, FLIGHT);
                var initial=published(processes,LOGICAL);
                var initialRetained=requireOriginalFull(processes,LOGICAL,initial);
                assertThat(rows(processes,LOGICAL)).containsExactly(17L);

                processes.command("INSERT INTO " + SOURCE + " VALUES (23)", FLIGHT);
                var observed = new AtomicReference<Retained>();
                await("scheduled original FULL publication after source advance").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(3)).untilAsserted(() -> {
                            var current=published(processes,LOGICAL);
                            assertThat(current.id()).isNotEqualTo(initial.id());
                            assertThat(current.sources()).isNotEqualTo(initial.sources());
                            var retained=requireOriginalFull(processes,LOGICAL,current);
                            assertThat(retained.trigger()).isEqualTo("SCHEDULED");
                            assertThat(retained.selection(TARGET).snapshot()).isNotEqualTo(initialRetained.selection(TARGET).snapshot());
                            assertThat(rows(processes,LOGICAL)).containsExactly(17L,23L);
                            observed.set(retained);
                        });
                processes.query("ALTER DYNAMIC TABLE " + LOGICAL + " SUSPEND", FLIGHT);
                assertThat(ProcessMaterializationOracle.assertPublished(processes, LOGICAL, "FULL",
                        null, 17L, 23L)).isEqualTo(observed.get().generation());
                await("positive release of both original FULL role owners").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(2)).untilAsserted(() -> {
                            requireReleased(processes,LOGICAL,initialRetained);
                            requireReleased(processes,LOGICAL,observed.get());
                        });
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("CQ diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = RefreshKind.class, names = {"INCREMENTAL_APPEND_ONLY", "INCREMENTAL_PARTITION_REPLACE"})
    void namedIntervalRefreshesThePublishedFullAndKeepsEveryOccurrence(RefreshKind kind) throws Exception {
        String logical = "spec_catalog.default.dt_original_interval";
        try (var storage=new IndependentStageStorage();var processes = new IndependentLocalProcesses()) {
            try {
                IndependentMaterializationFixture.start(processes, storage, SOURCE, "id");
                String partition = kind == RefreshKind.INCREMENTAL_PARTITION_REPLACE ? " PARTITIONED BY (id)" : "";
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)" + partition, FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (17), (19)", FLIGHT);
                processes.query("CREATE DYNAMIC TABLE " + logical
                        + " REFRESH_MODE = FULL AS SELECT id FROM " + SOURCE, FLIGHT);
                var initial=published(processes,logical);
                requireOriginalFull(processes,logical,initial);
                processes.query("ALTER DYNAMIC TABLE " + logical + " SET REFRESH_MODE = INCREMENTAL"
                        + " INCREMENTAL_STRATEGY = " + kind.strategyId().value(), FLIGHT);
                var base=published(processes,logical);
                assertThat(base.id()).isNotEqualTo(initial.id());
                var baseRetained=requireOriginalFull(processes,logical,base);
                var basePhysical=processes.materializationPhysical(logical,base.id());
                try(var c=processes.openJdbc();var q=c.createStatement();
                        var declaration=q.executeQuery("DESCRIBE DYNAMIC TABLE " + logical)){
                    assertThat(declaration.next()).isTrue();
                    assertThat(declaration.getString("requested_refresh_mode")).isEqualTo("INCREMENTAL");
                    assertThat(declaration.getString("requested_incremental_strategy")).isEqualTo(kind.strategyId().value());
                    assertThat(declaration.next()).isFalse();
                }
                processes.command("INSERT INTO " + SOURCE + " VALUES (17), (23)", FLIGHT);
                processes.query("ALTER DYNAMIC TABLE " + logical + " REFRESH", FLIGHT);
                var result=published(processes,logical);
                var retained=processes.materializationRetained(logical,result.id());
                assertThat(retained.kind()).isEqualTo(kind.name());
                assertThat(retained.baseGeneration()).contains(base.id());
                assertThat(rows(processes,logical)).containsExactly(17L,17L,19L,23L);
                requireOriginalInterval(retained,result,baseRetained,basePhysical);
                assertThat(ProcessMaterializationOracle.assertPublished(processes,logical,kind.name(),
                        base.id(),17L,17L,19L,23L)).isEqualTo(result.id());
                await("release of each original interval role owner").atMost(Duration.ofMinutes(2))
                        .untilAsserted(()->requireReleased(processes,logical,retained));
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Interval diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static ProcessPublication.Capture published(IndependentLocalProcesses processes,String logical)throws Exception {
        return processes.publication(logical).orElseThrow().active().orElseThrow();
    }

    private static void requireOriginalInterval(Retained retained,ProcessPublication.Capture result,
            Retained base,Physical basePhysical) {
        assertThat(retained.sources()).extracting(source->source.role()).containsExactlyInAnyOrder(TARGET,BEFORE,BASE_PHYSICAL);
        assertThat(retained.baseGeneration()).contains(base.generation());
        assertThat(base.attempt()).isEqualTo(basePhysical.generation().generation());
        var before=retained.selection(BEFORE);var target=retained.selection(TARGET);var baseTarget=base.selection(TARGET);
        assertThat(before.source()).isEqualTo(target.source());
        assertThat(before.tableUuid()).isEqualTo(target.tableUuid());
        assertThat(before.snapshot()).isEqualTo(baseTarget.snapshot());
        assertThat(before.metadata()).isEqualTo(baseTarget.metadata());
        assertThat(before.headSha256()).isEqualTo(baseTarget.headSha256());
        assertThat(target.snapshot()).isNotEqualTo(before.snapshot());
        requireTargetVector(result,retained);
        var physical=retained.selection(BASE_PHYSICAL);
        assertThat(physical.source().catalog()).isEqualTo(basePhysical.wire().getSelection().getCatalog());
        assertThat(physical.source().schema()).isEqualTo(InternalNamespace.SCHEMA_NAME);
        assertThat(physical.source().table()).isEqualTo(basePhysical.generation().physicalTable());
        assertThat(physical.tableUuid()).isEqualTo(basePhysical.generation().tableUuid());
        assertThat(physical.snapshot()).contains(basePhysical.generation().nativeSnapshot());
        assertThat(physical.metadata()).isEqualTo(basePhysical.generation().metadata());
    }

    private static void requireTargetVector(ProcessPublication.Capture generation,Retained retained) {
        var source=retained.selection(TARGET);
        assertThat(generation.sources()).containsExactly(new ProcessPublication.Source(source.source().catalog(),
                source.source().schema(),source.source().table(),source.tableUuid(),source.headRevision()));
        assertThat(source.snapshot()).isPresent();
    }

    private static Retained requireOriginalFull(IndependentLocalProcesses processes,String logical,
            ProcessPublication.Capture generation)throws Exception {
        var retained=processes.materializationRetained(logical,generation.id());
        assertThat(retained.kind()).isEqualTo("FULL");
        assertThat(retained.baseGeneration()).isEmpty();
        assertThat(retained.sources()).extracting(source->source.role()).containsExactly(TARGET);
        assertThat(retained.attempt()).isEqualTo(generation.id());
        requireTargetVector(generation,retained);
        var source=retained.selection(TARGET);
        // Real SDK warehouse readback of the pinned version, not HEAD/current data.
        var bytes=processes.readMaterializationObject(source.metadataUri(),source.metadata().revision(),source.metadata().contentSha256());
        assertThat(bytes).isNotEmpty();
        return retained;
    }

    private static void requireReleased(IndependentLocalProcesses processes,String logical,Retained original)throws Exception {
        var current=processes.materializationRetained(logical,original.generation());
        assertThat(current.attempt()).isEqualTo(original.attempt());
        assertThat(current.sources()).hasSameSizeAs(original.sources());
        assertThat(current.released()).isTrue();
        var terminal=current.sources().get(0).terminalEvent().orElseThrow();
        for(var source:current.sources()){
            var old=original.selection(source.role());
            assertThat(source.useSha256()).isEqualTo(old.useSha256());
            assertThat(source.metadata()).isEqualTo(old.metadata());
            assertThat(source.snapshot()).isEqualTo(old.snapshot());
            assertThat(source.terminalEvent()).contains(terminal);
            assertThat(source.terminalRevision()).isPresent();
            assertThat(source.releasedAt()).isPresent();
        }
    }

    private static List<Long> rows(IndependentLocalProcesses processes, String table) throws Exception {
        try (var c = processes.openJdbc(); var q = c.createStatement();
                var rows = q.executeQuery("SELECT id FROM " + table + " ORDER BY id")) {
            var result = new ArrayList<Long>();
            while (rows.next()) result.add(rows.getLong(1));
            return List.copyOf(result);
        }
    }
}
