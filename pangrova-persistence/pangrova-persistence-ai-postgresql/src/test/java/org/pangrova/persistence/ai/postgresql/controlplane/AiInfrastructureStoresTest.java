package org.pangrova.persistence.ai.postgresql.controlplane;

import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

class AiInfrastructureStoresTest {
    @Test
    void ownerClasspathDoesNotContainMetadataRuntimeOrFixtures() {
        var loader = getClass().getClassLoader();
        for (String implementation : new String[]{
                "org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores",
                "org.pangrova.metadata.testinfra.GenerationAuthorityFixtures"}) {
            assertThatThrownBy(() -> loader.loadClass(implementation)).isInstanceOf(ClassNotFoundException.class);
        }
    }

    @Test
    void productionDataCatalogAndExplicitLegacyViewKeepTheSameDataStores() {
        var database = new PGSimpleDataSource();
        org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions jobs =
                (connection, job, dispatch, pages) -> {
                    throw new AssertionError("Store construction must not submit an artifact job");
                };
        var stores = DataCatalogStores.jdbc(database, jobs);
        assertThat(DataCatalogStores.class.getRecordComponents()).extracting(java.lang.reflect.RecordComponent::getName)
                .containsExactly("features", "catalogExports");

        var legacy = AiInfrastructureStores.compatibilityView(database, stores);
        assertThat(legacy.features()).isSameAs(stores.features());
        assertThat(legacy.catalogExports()).isSameAs(stores.catalogExports());
        assertThat(legacy.evaluations())
                .isInstanceOf(org.pangrova.persistence.ai.postgresql.evaluation.JdbcEvaluationStore.class);
        assertThat(AiInfrastructureStores.jdbc(database, jobs).evaluations()).isNotNull();
    }

    @Test
    void compositionCannotInventMissingJobSubmissionProvider() {
        assertThatThrownBy(() -> AiInfrastructureStores.jdbc(new PGSimpleDataSource(), null))
                .isInstanceOf(NullPointerException.class).hasMessage("jobSubmissions must not be null");
    }
}
