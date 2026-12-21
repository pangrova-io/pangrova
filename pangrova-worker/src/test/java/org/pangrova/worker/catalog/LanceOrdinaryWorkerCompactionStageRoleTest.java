package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LanceOrdinaryWorkerCompactionStageRoleTest {
    @Test
    void installingTheArtifactDoesNotSelectTheLanceRole() {
        assertThat(WorkerCompactionStageRole.selected("lance-ordinary")).singleElement()
                .isInstanceOf(LanceOrdinaryWorkerCompactionStageRole.class);
        assertThat(WorkerCompactionStageRole.selected("iceberg-ordinary,paimon"))
                .noneMatch(LanceOrdinaryWorkerCompactionStageRole.class::isInstance);
    }
}
