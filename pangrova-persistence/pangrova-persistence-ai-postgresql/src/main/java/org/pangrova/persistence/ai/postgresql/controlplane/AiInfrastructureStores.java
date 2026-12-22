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
package org.pangrova.persistence.ai.postgresql.controlplane;

import org.pangrova.ai.control.evaluation.EvaluationStore;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.ai.control.feature.CatalogExportBuildStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.persistence.ai.postgresql.evaluation.JdbcEvaluationStore;
import org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;

import javax.sql.DataSource;
import java.util.Objects;

/**
 * Legacy explicit persistence access, retained for historical callers and records.
 * The storage server assembles only DataCatalogStores; no evaluation service is installed.
 *
 * @deprecated Historical explicit access only. Data callers use {@link DataCatalogStores}.
 */
@Deprecated(forRemoval = false)
public record AiInfrastructureStores(
        EvaluationStore evaluations,
        FeatureCatalogStore features,
        CatalogExportBuildStore catalogExports) {

    public AiInfrastructureStores {
        Objects.requireNonNull(evaluations, "evaluations must not be null");
        Objects.requireNonNull(features, "features must not be null");
        Objects.requireNonNull(catalogExports, "catalogExports must not be null");
    }

    /** Retained legacy entry point; it is not part of the server's startup composition. */
    public static AiInfrastructureStores jdbc(
            DataSource dataSource, GenerationJobSubmissionTransactions jobSubmissions) {
        return compatibilityView(dataSource, DataCatalogStores.jdbc(dataSource, jobSubmissions));
    }

    /** Explicit legacy access reuses the already owned data stores instead of recreating them. */
    public static AiInfrastructureStores compatibilityView(DataSource dataSource, DataCatalogStores stores) {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        Objects.requireNonNull(stores, "stores must not be null");
        return new AiInfrastructureStores(new JdbcEvaluationStore(dataSource),
                stores.features(), stores.catalogExports());
    }

    /** Training publication/read operations require the same current transaction authority as artifact jobs. */
    public static TrainingDatasetLifecycleStore trainingDatasets(DataSource dataSource,
            GenerationJobSubmissionTransactions jobSubmissions, GenerationTransactionAuthority authority,
            org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence executionFence) {
        return DataCatalogStores.trainingDatasets(dataSource, jobSubmissions, authority, executionFence);
    }
}
