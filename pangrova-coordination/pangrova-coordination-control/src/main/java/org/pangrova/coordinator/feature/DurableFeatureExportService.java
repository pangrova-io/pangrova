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
import org.pangrova.ai.control.feature.FeatureCatalogStore.FeatureViewVersion;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.AuthorizedRelation;

import java.util.Objects;
import java.util.function.Function;

/** Submits Feature View snapshots through the shared Native tabular export planner. */
public final class DurableFeatureExportService {
    private final CatalogExportBuildStore buildStore;
    private final DurableTabularExportPlanner planner;

    public DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry) {
        this.buildStore = Objects.requireNonNull(buildStore, "buildStore must not be null");
        planner = new DurableTabularExportPlanner(splitPlanner, baseArtifactUri, catalogRegistry);
    }

    /** Enables exact generated export only when the existing publication and Worker authorities are assembled. */
    public DurableFeatureExportService(CatalogExportBuildStore buildStore,
            SnapshotGenerationSplitPlanner splitPlanner, String baseArtifactUri, CatalogRegistry catalogRegistry,
            org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver generated,
            org.pangrova.coordinator.scheduler.placement.WorkerSelector workers) {
        this.buildStore = Objects.requireNonNull(buildStore, "buildStore must not be null");
        planner = new DurableTabularExportPlanner(splitPlanner, baseArtifactUri, catalogRegistry,
                name -> java.util.Optional.empty(), 0,
                java.util.Optional.of(new DurableTabularExportPlanner.GeneratedExportAdmission(generated, workers)));
    }

    boolean generatedExportsConfigured() {
        return planner.generatedExportsConfigured();
    }

    /** Submits the exact authenticated feature version through the shared export job. */
    public CatalogExportRequest submit(FeatureViewVersion feature, String sourceSnapshot,
            ConnectorSession connectorSession, String requestedBy,
            Function<ConnectorReadSelection, AuthorizedRelation> compile) {
        Objects.requireNonNull(feature, "feature must not be null");
        var id = feature.id();
        // Preserve previously published Feature View artifact IDs and generation digests.
        String artifactId = "feature-view/" + id.catalogName() + "/" + id.schemaName() + "/"
                + id.viewName() + "/v" + feature.version();
        var definition = new DurableTabularExportPlanner.ExportDefinition(
                id.tenantId(), CatalogExportKind.FEATURE_VIEW, id.catalogName(), id.schemaName(), id.viewName(),
                feature.version(), feature.sourceTable(), feature.definitionSha256(), artifactId);
        var prepared = planner.prepare(definition, sourceSnapshot, connectorSession, requestedBy, compile);
        buildStore.createCatalogExportJob(prepared.request(), prepared.job(), prepared.dispatch(), prepared.pages());
        return prepared.request();
    }
}
