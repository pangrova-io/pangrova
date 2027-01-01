package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.planner.generation.VectorGenerationPlanBuilder;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Instant;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.generation.api.publication.GenerationManifest;
import java.util.Optional;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Resolver selection against a captured job, a winning sibling and current denied dispatch. */
class DeferredIndexAuthorityResolverTest {
    private static final Instant NOW = Instant.parse("2026-09-30T00:00:00Z");
    private static final String TENANT = "index-authority-tenant";
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "raw", "items");
    private final IndexDescriptor previous = descriptor(TABLE, "embedding");
    private DurableIndexBuildSubmission original;
    private DurableIndexBuildSubmission winner;
    private boolean revoked;
    private final GenerationJobStore builds = records(GenerationJobStore.class);
    private final IndexMetadataStore indexes = records(IndexMetadataStore.class);

    private <T> T records(Class<T> type) {
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> switch (method.getName()) {
                    case "findPublishedGeneration" -> Optional.ofNullable(winner).map(value -> {
                        var job = value.job();
                        return new GenerationManifest(job.tenantId(), job.jobId(), job.artifactId(), job.artifactType(),
                                job.stagingGeneration(), job.sourceId(), job.sourceSnapshot(), job.executionKind(),
                                job.dependencySet(), job.emptyPartitionPolicy(), job.formatId(), job.formatMajor(),
                                job.formatMinor(), job.schemaSha256(), job.writerBuildId(), job.stagingUri() + "/manifest",
                                "a".repeat(64), 0, 0, 0, NOW);
                    });
                    case "findIndexGenerationSubmissionAttempt" ->
                            Optional.of(NativeIndexArtifactLayout.LEGACY_ATTEMPT_ID);
                    case "findJob" -> legacyJobId().equals(args[1]) ? Optional.of(original.job()) : Optional.empty();
                    case "loadAuthorizedDispatchSpec" -> {
                        if (revoked) throw new AuthorizationDeniedException("Revoked");
                        var selected = winner != null ? winner : original;
                        assertThat(args).containsExactly(TENANT, selected.job().jobId());
                        yield selected.dispatch();
                    }
                    default -> throw new AssertionError("Unexpected authority read " + method);
                }));
    }

    @BeforeEach
    void setUp() {
        var plan = VectorGenerationPlanBuilder.build(List.of("lake", "raw", "items"), "embedding",
                BuiltInCapabilityCatalog.hnswArtifactBuildPlanRef(), BuiltInCapabilityCatalog.hnswArtifactFormat());
        original = NativeIndexSubmissionFixture.create(new DurableIndexBuildSubmission.Definition(
                TENANT, "alice", legacyJobId(), previous, TABLE, new NativeSourceIdentity("selected-source-fixture", "a".repeat(64)),
                plan, GenerationOutputTypeIds.VECTOR_INDEX, List.of(), List.of(), "0", "s3://warehouse/staging/index-1/0",
                "index-1-generation-0", new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000), NOW));
    }

    private String legacyJobId() {
        return NativeIndexArtifactLayout.attempt(
                TENANT, previous, NativeIndexArtifactLayout.LEGACY_ATTEMPT_ID).jobId();
    }

    @Test
    void replacementUsesPersistedRealSubjectAndResolvedScopeWithoutInventingGroups() {
        var replacement = previous.withGeneration(1, NOW.plusSeconds(1)).withBuildSnapshotId("42", NOW.plusSeconds(1));
        var resolved = DeferredIndexAuthorityResolver.resolve(builds, indexes, previous, replacement);
        assertThat(resolved.tenantId()).isEqualTo(TENANT);
        assertThat(resolved.table()).isEqualTo(TABLE);
        assertThat(resolved.session().getUser()).isEqualTo("alice");
        assertThat(resolved.session().getCatalog()).contains("lake");
        assertThat(resolved.session().getSchema()).contains("raw");
        assertThat(resolved.session().getProperties()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "user", "alice", "tenant_id", TENANT, "catalog", "lake", "schema", "raw"));
    }

    @Test
    void publishedAttemptSupersedesTerminalSiblingAuthority() throws Exception {
        String attempt = java.util.UUID.randomUUID().toString();
        String jobId = NativeIndexArtifactLayout.attempt(TENANT, previous, attempt).jobId();
        var plan = VectorGenerationPlanBuilder.build(List.of("lake", "raw", "items"), "embedding",
                BuiltInCapabilityCatalog.hnswArtifactBuildPlanRef(), BuiltInCapabilityCatalog.hnswArtifactFormat());
        winner = NativeIndexSubmissionFixture.create(new DurableIndexBuildSubmission.Definition(
                TENANT, "bob", jobId, previous, TABLE, new NativeSourceIdentity("selected-source-fixture", "a".repeat(64)), plan, GenerationOutputTypeIds.VECTOR_INDEX,
                List.of(), List.of(), "0", "s3://warehouse/staging/index-1/attempt-" + attempt,
                jobId, new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000), NOW));
        var replacement = previous.withGeneration(1, NOW.plusSeconds(1)).withBuildSnapshotId("42", NOW.plusSeconds(1));
        assertThat(DeferredIndexAuthorityResolver.resolve(builds, indexes, previous, replacement).session().getUser())
                .isEqualTo("bob");
    }

    @Test
    void revokedBuilderCannotAuthorizeBackgroundReplacementEvenThoughMetadataRemains() throws Exception {
        revoked = true;
        assertThat(original.dispatch().principal()).isEqualTo("alice");
        assertThatThrownBy(() -> DeferredIndexAuthorityResolver.resolve(builds, indexes, previous,
                previous.withGeneration(1, NOW.plusSeconds(1))))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void replacementCannotExpandThePriorExactTableOrColumns() {
        var differentColumn = descriptor(TABLE, "other_embedding").withGeneration(1, NOW.plusSeconds(1));
        var differentTable = descriptor(new QualifiedTableName("lake", "raw", "other_items"), "embedding")
                .withGeneration(1, NOW.plusSeconds(1));
        assertThatThrownBy(() -> DeferredIndexAuthorityResolver.resolve(builds, indexes, previous, differentColumn))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> DeferredIndexAuthorityResolver.resolve(builds, indexes, previous, differentTable))
                .isInstanceOf(AccessDeniedException.class);
    }

    private static IndexDescriptor descriptor(QualifiedTableName table, String column) {
        return new IndexDescriptor("index-1", "vector_idx", table.catalog(), table.schema(), table.table(),
                List.of(column), IndexType.VECTOR, Map.of("algorithm", "HNSW"), IndexState.READY,
                null, 0, "41", null, NOW, NOW, TENANT);
    }
}
