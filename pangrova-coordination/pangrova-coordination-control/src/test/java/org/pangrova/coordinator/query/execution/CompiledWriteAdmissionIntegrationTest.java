package org.pangrova.coordinator.query.execution;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual protected SQL compilation and SDK evolution; stops at the real allocation boundary. */
class CompiledWriteAdmissionIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void valuesRetainsItsRealTargetDeclarationWithoutInventingSourceReadPermission() throws Exception {
        try (var fixture = new SchedulingWriteFixture(warehouse, false)) {
            var compiled = fixture.compileProtectedWrite(actor(),
                    "INSERT INTO catalog.schema.documents (id, title) VALUES (1, 'text')");
            assertThat(compiled.reads()).isEmpty();
            assertThat(compiled.declaration()).isEqualTo(fixture.declaration());
            fixture.installOrdinaryAuthority();
            fixture.engine.ensureWriteContextRegistered(actor(), context(compiled));
            assertThat(fixture.observations).singleElement().satisfies(request -> {
                assertThat(request.compiledDeclaration()).isEqualTo(compiled.declaration());
                assertThat(request.observedReadPermissions()).isEmpty();
            });
            assertThat(fixture.metadata.inserts).isEqualTo(1);
        }
    }

    @Test
    void schemaEvolutionAfterProtectedCompilationRejectsBeforeAuthorityOrSdkAllocation() throws Exception {
        try (var fixture = new SchedulingWriteFixture(warehouse, false)) {
            var compiled = fixture.compileProtectedInsert(actor());
            fixture.installOrdinaryAuthority();
            fixture.evolveActualSchema();
            rejectsBeforeAllocation(fixture, compiled);
        }
    }

    @Test
    void declarationAddedAfterProtectedCompilationRejectsBeforeAuthorityOrSdkAllocation() throws Exception {
        try (var fixture = new SchedulingWriteFixture(warehouse, false)) {
            var compiled = fixture.compileProtectedInsert(actor());
            fixture.installOrdinaryAuthority();
            fixture.evolveActualDeclaration();
            rejectsBeforeAllocation(fixture, compiled);
        }
    }

    private static void rejectsBeforeAllocation(SchedulingWriteFixture fixture, WritePolicyObservation compiled) {
        assertThatThrownBy(() -> fixture.engine.ensureWriteContextRegistered(actor(), context(compiled)))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("changed before admission");
        assertThat(fixture.observations).isEmpty();
        assertThat(fixture.metadata.inserts).isZero();
        assertThat(fixture.metadata.overwrites).isZero();
        assertThat(fixture.tracker.hasWriteContext(actor().queryId())).isFalse();
    }

    private static DmlWriteContext context(WritePolicyObservation compiled) {
        return new DmlWriteContext(SchedulingWriteFixture.TABLE, "INSERT", List.of(), Optional.of(compiled));
    }

    private static QuerySession actor() {
        return new QuerySession("compiled-write", Map.of(),
                new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH), "tenant-1", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }
}
