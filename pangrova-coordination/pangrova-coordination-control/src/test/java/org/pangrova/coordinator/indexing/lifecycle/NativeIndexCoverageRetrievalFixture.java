package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalGenerationResolver;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.execution.stage.binding.RetrievalGenerationIntent;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.planner.api.enums.RetrievalScoreDirection;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.TENANT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.INDEX;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.TABLE;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.SNAPSHOT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.canonicalSplit;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.snapshotMetadata;

/** Retrieval consumers of the actual PG publication fixture, not Native execution evidence. */
final class NativeIndexCoverageRetrievalFixture {
    private NativeIndexCoverageRetrievalFixture() {}

    static Map<String, ?> resolvePublishedVector(PostgresGenerationJobStore builds, boolean filtered) {
        return resolvePublishedVector(builds, filtered, 64);
    }

    static Map<String, ?> resolvePublishedVector(
            PostgresGenerationJobStore builds, boolean filtered, long budget) {
        return resolvePublishedVector(builds, filtered, budget, "DISK_ANN");
    }

    static Map<String, ?> resolvePublishedVector(
            PostgresGenerationJobStore builds, boolean filtered, long budget, String algorithm) {
        return resolvePublishedVector(builds, filtered, budget, algorithm, fixtureSelectedIdentity());
    }

    static Map<String, ?> resolvePublishedVector(PostgresGenerationJobStore builds,
            boolean filtered, long budget, String algorithm, String selectedSourceIdentity) {
        var resolver = new RetrievalGenerationResolver(new PublishedGenerationBindingResolver(builds));
        var source = "VECTOR:embedding";
        var fragment = new SerializedPlanFragment(new byte[0], List.of(new RetrievalTopKPlanHint(
                RetrievalKind.VECTOR, source, 0, 10, RetrievalScoreDirection.LOWER_IS_BETTER,
                List.of(1), new byte[0])));
        var intent = new RetrievalGenerationIntent(TENANT, source, INDEX, GenerationOutputTypeIds.VECTOR_INDEX,
                "0", TABLE.toString(), SNAPSHOT, new NativeSourceIdentity(
                        selectedSourceIdentity, NativeIndexCoverageReadMetadata.ownerIdentity()),
                filtered ? BuiltInCapabilityCatalog.filteredDiskAnnRetrievalPlanRef()
                        : BuiltInCapabilityCatalog.vectorRetrievalPlanRef(algorithm),
                List.of(org.pangrova.protocol.v2.NamedValue.newBuilder()
                        .setName(algorithm.equals("HNSW") ? "ef_search" : "search_list_size")
                        .setValue(org.pangrova.protocol.v2.TypedValue.newBuilder()
                                .setType(org.pangrova.protocol.v2.LogicalType.newBuilder().setCanonicalSql("BIGINT"))
                                .setInt64Value(budget)).build()), 10);
        return resolver.resolve(fragment, List.of(intent), Optional.empty(), List.of(
                new QuerySplit(canonicalSplit("data-object-1", SNAPSHOT), List.of()),
                new QuerySplit(canonicalSplit("data-object-2", SNAPSHOT), List.of())));
    }

    // Test-only selected connector declaration: new publication fixtures explicitly
    // capture it, while the historical singleton fixture below never acquires it.
    static String fixtureSelectedIdentity() {
        var metadata = new NativeIndexCoverageReadMetadata(TABLE, snapshotMetadata());
        return metadata.bindRead(null, metadata.getTableHandle(null,
                new org.pangrova.connector.api.metadata.table.SchemaTableName(TABLE.schema(), TABLE.table())))
                .sourceIdentity();
    }

    static GenerationDependencySet fixtureDependencies() {
        return GenerationDependencySet.nativeSourceSnapshot(TABLE.toString(), SNAPSHOT,
                new NativeSourceIdentity(fixtureSelectedIdentity(), NativeIndexCoverageReadMetadata.ownerIdentity()));
    }

}
