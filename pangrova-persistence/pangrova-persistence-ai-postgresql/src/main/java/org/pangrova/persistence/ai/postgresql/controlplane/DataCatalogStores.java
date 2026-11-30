package org.pangrova.persistence.ai.postgresql.controlplane;

import org.pangrova.ai.control.feature.CatalogExportBuildStore;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcCatalogExportBuildStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;

import javax.sql.DataSource;
import java.util.Objects;

/** Data catalog/derivative artifact composition used by the actual storage server. */
public record DataCatalogStores(FeatureCatalogStore features, CatalogExportBuildStore catalogExports) {
    public DataCatalogStores {
        Objects.requireNonNull(features, "features must not be null");
        Objects.requireNonNull(catalogExports, "catalogExports must not be null");
    }

    /** Assembles only data definitions and exported artifact ownership, not evaluation services. */
    public static DataCatalogStores jdbc(DataSource dataSource, GenerationJobSubmissionTransactions jobSubmissions) {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        Objects.requireNonNull(jobSubmissions, "jobSubmissions must not be null");
        return new DataCatalogStores(new JdbcFeatureCatalogStore(dataSource),
                new JdbcCatalogExportBuildStore(dataSource, jobSubmissions));
    }

    /** Training publication/read operations use the current data artifact transaction authority. */
    public static TrainingDatasetLifecycleStore trainingDatasets(DataSource dataSource,
            GenerationJobSubmissionTransactions jobSubmissions, GenerationTransactionAuthority authority,
            ExecutionTransactionFence executionFence) {
        return new JdbcTrainingDatasetLifecycleStore(dataSource, jobSubmissions, authority, executionFence);
    }
}
