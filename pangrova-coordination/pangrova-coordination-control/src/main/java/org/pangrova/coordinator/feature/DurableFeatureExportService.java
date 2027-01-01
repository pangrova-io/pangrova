/*

 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.feature.CatalogExportBuildStore;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.FeatureCatalogStore.FeatureViewId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.FeatureViewVersion;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.AuthorizedRelation;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/** Submits Feature View snapshots through the shared Native tabular export planner. */
public final class DurableFeatureExportService {
    private static final java.time.Duration MODEL_BINDING_BUDGET = java.time.Duration.ofSeconds(30);

    private final CatalogExportBuildStore buildStore;
    private final DurableTabularExportPlanner planner;
    private final java.util.Optional<FeatureExportBindingResolver> modelBindings;
    private final java.time.Clock clock;

    public DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry) {
        this(buildStore, splitPlanner, baseArtifactUri, catalogRegistry, java.util.Optional.empty(),
                java.util.Optional.empty(), java.time.Clock.systemUTC());
    }

    /** Enables exact generated export only when the existing publication and Worker authorities are assembled. */
    public DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry,
            org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver generated,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers) {
        this(buildStore, splitPlanner, baseArtifactUri, catalogRegistry,
                java.util.Optional.of(new DurableTabularExportPlanner.GeneratedExportAdmission(generated, workers)),
                java.util.Optional.empty(), java.time.Clock.systemUTC());
    }

    /**
     * Enables model-backed export once the model registry owner is assembled next to the same
     * query placement authority that authorizes model usage for live SQL.
     */
    public DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities) {
        this(buildStore, splitPlanner, baseArtifactUri, catalogRegistry, workers, modelIdentities, null);
    }

    /** Exact published retrieval generations require their owner next to the model registry owner. */
    public DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities, FeatureExportRetrievalGenerations retrievals) {
        this(buildStore, splitPlanner, baseArtifactUri, catalogRegistry,
                java.util.Optional.empty(),
                java.util.Optional.of(new FeatureExportBindingResolver(
                        Objects.requireNonNull(workers), Objects.requireNonNull(modelIdentities), retrievals)),
                java.time.Clock.systemUTC());
    }

    /**
     * Enables model-backed export once the model registry owner is assembled next to the same
     * query placement authority that authorizes model usage for live SQL.
     */
    public DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry,
            org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver generated,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities) {
        this(buildStore, splitPlanner, baseArtifactUri, catalogRegistry, generated, workers, modelIdentities, null);
    }

    /** Exact published retrieval generations require their owner next to the model registry owner. */
    public DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry,
            org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver generated,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers,
            FeatureExportModelIdentity modelIdentities, FeatureExportRetrievalGenerations retrievals) {
        this(buildStore, splitPlanner, baseArtifactUri, catalogRegistry,
                java.util.Optional.of(new DurableTabularExportPlanner.GeneratedExportAdmission(
                        Objects.requireNonNull(generated), Objects.requireNonNull(workers))),
                java.util.Optional.of(new FeatureExportBindingResolver(
                        workers, Objects.requireNonNull(modelIdentities), retrievals)),
                java.time.Clock.systemUTC());
    }

    private DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry,
            java.util.Optional<DurableTabularExportPlanner.GeneratedExportAdmission> generated,
            java.util.Optional<FeatureExportBindingResolver> modelBindings, java.time.Clock clock) {
        this.buildStore = Objects.requireNonNull(buildStore, "buildStore must not be null");
        this.modelBindings = java.util.Objects.requireNonNull(modelBindings);
        this.clock = java.util.Objects.requireNonNull(clock);
        planner = new DurableTabularExportPlanner(splitPlanner, baseArtifactUri, catalogRegistry,
                name -> java.util.Optional.empty(), 0, generated);
    }

    boolean generatedExportsConfigured() {
        return planner.generatedExportsConfigured();
    }

    /** True once exact model identity can be frozen into the export stage template. */
    boolean modelBindingsConfigured() {
        return modelBindings.isPresent();
    }

    /** Exact owner-verified model and retrieval bindings for one compiled Feature View source. */
    FeatureExportBindingAdmission admission(String stagePrefix, org.pangrova.query.api.session.QuerySession session) {
        if (modelBindings.isEmpty() || session == null || session.userIdentity() == null) {
            return FeatureExportBindingAdmission.NONE;
        }
        var resolver = modelBindings.orElseThrow();
        var scope = new FeatureExportBindingResolver.Scope(session.tenantId(), session.userIdentity(),
                clock.instant().plus(MODEL_BINDING_BUDGET));
        return new FeatureExportBindingAdmission() {
            @Override public FeatureExportBindings resolve(AuthorizedRelation relation) {
                return resolve(relation, List.of());
            }

            @Override public FeatureExportBindings resolve(AuthorizedRelation relation,
                    List<org.pangrova.execution.stage.intent.RetrievalGenerationIntent> frozenRetrievals) {
                return resolver.resolve(relation.stageGraph(), scope, stagePrefix, frozenRetrievals);
            }
        };
    }

    static String stagePrefix(FeatureViewId id, long version) {
        return "feature-view/" + id.catalogName() + "/" + id.schemaName() + "/" + id.viewName() + "/v" + version;
    }

    /** Submits the exact authenticated feature version through the shared export job. */
    public CatalogExportRequest submit(FeatureViewVersion feature, String sourceSnapshot,
            ConnectorSession connectorSession, String requestedBy,
            Function<ConnectorReadSelection, AuthorizedRelation> compile,
            org.pangrova.query.api.session.QuerySession session) {
        return submitCompiled(feature, sourceSnapshot, connectorSession, requestedBy,
                read -> new FeatureSourceCompiler.CompiledSource(compile.apply(read), List.of()), session);
    }

    /** Submits the feature version with the exact retrieval intents frozen by its own compiler. */
    public CatalogExportRequest submitCompiled(FeatureViewVersion feature, String sourceSnapshot,
            ConnectorSession connectorSession, String requestedBy,
            Function<ConnectorReadSelection, FeatureSourceCompiler.CompiledSource> compile,
            org.pangrova.query.api.session.QuerySession session) {
        Objects.requireNonNull(feature, "feature must not be null");
        var id = feature.id();
        // Preserve previously published Feature View artifact IDs and generation digests.
        String artifactId = stagePrefix(id, feature.version());
        var definition = new DurableTabularExportPlanner.ExportDefinition(
                id.tenantId(), CatalogExportKind.FEATURE_VIEW, id.catalogName(), id.schemaName(), id.viewName(),
                feature.version(), feature.sourceTable(), feature.definitionSha256(), artifactId);
        var prepared = planner.prepareCompiled(definition, sourceSnapshot, connectorSession, requestedBy, compile,
                admission(artifactId, session));
        buildStore.createCatalogExportJob(prepared.request(), prepared.job(), prepared.dispatch(), prepared.pages());
        return prepared.request();
    }
}
