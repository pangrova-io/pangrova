package org.pangrova.persistence.ai.postgresql.controlplane;

import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

class DataCatalogStoresTest {
    @Test
    void ownerClasspathDoesNotContainMetadataRuntimeOrFixtures() {
        var loader = getClass().getClassLoader();
        for (String implementation : new String[]{
                "org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores",
                "org.pangrova.metadata.testinfra.GenerationAuthorityFixtures",
                "org.pangrova.persistence.ai.postgresql.controlplane.AiInfrastructureStores"}) {
            assertThatThrownBy(() -> loader.loadClass(implementation)).isInstanceOf(ClassNotFoundException.class);
        }
    }

    @Test
    void productionDataCatalogContainsOnlyTheSelectedDataStores() {
        var database = new PGSimpleDataSource();
        org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions jobs =
                (connection, job, dispatch, pages) -> {
                    throw new AssertionError("Store construction must not submit an artifact job");
                };
        var stores = DataCatalogStores.jdbc(database, jobs);
        assertThat(DataCatalogStores.class.getRecordComponents()).extracting(java.lang.reflect.RecordComponent::getName)
                .containsExactly("features", "catalogExports");

        assertThat(stores.features())
                .isInstanceOf(org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore.class);
        assertThat(stores.catalogExports())
                .isInstanceOf(org.pangrova.persistence.ai.postgresql.feature.JdbcCatalogExportBuildStore.class);
        // Evaluation is an explicit application owner; it is never created by the data-store composition.
        assertThat(new org.pangrova.persistence.ai.postgresql.evaluation.JdbcEvaluationStore(database))
                .isInstanceOf(org.pangrova.ai.control.evaluation.EvaluationStore.class);
    }

    @Test
    void compositionCannotInventMissingJobSubmissionProvider() {
        assertThatThrownBy(() -> DataCatalogStores.jdbc(new PGSimpleDataSource(), null))
                .isInstanceOf(NullPointerException.class).hasMessage("jobSubmissions must not be null");
    }
}
