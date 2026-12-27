package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions;
import org.pangrova.persistence.file.postgresql.copy.JdbcCopySourceReadAdmissions;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores;
import org.pangrova.security.api.authorization.StorageProfileAccessControl;

import javax.sql.DataSource;
import java.util.Objects;

/** Binds cross-domain transaction participants only after the metadata database is ready. */
final class CoordinatorJdbcStores {
    private final DataSource database;
    private final CurrentModelAuthority models;
    private final PostgresGenerationStores generations;

    CoordinatorJdbcStores(DataSource database) {
        this(database, new JdbcCurrentModelAuthority());
    }

    CoordinatorJdbcStores(DataSource database, CurrentModelAuthority models) {
        this.database = Objects.requireNonNull(database, "database");
        this.models = Objects.requireNonNull(models, "models");
        generations = new PostgresGenerationStores(models, CoordinatorTableWriteAuthority.create());
    }

    CurrentModelAuthority models() {
        return models;
    }

    PostgresGenerationStores generations() {
        return generations;
    }

    DataCatalogStores dataCatalog() {
        return DataCatalogStores.jdbc(database, generations.builds(database));
    }

    TrainingDatasetLifecycleStore trainingDatasets() {
        return DataCatalogStores.trainingDatasets(database, generations.builds(database), generations.authority(),
                new JdbcExecutionTransactionFence());
    }

    static CopySourceReadAdmissions copySourceReads(DataSource database, StorageProfileAccessControl access) {
        return new JdbcCopySourceReadAdmissions(database, access, new JdbcExecutionTransactionFence());
    }
}
