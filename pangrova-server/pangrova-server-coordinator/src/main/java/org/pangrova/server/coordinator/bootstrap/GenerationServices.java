package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.ai.embedding.GeneratedWriteAuthorization;
import org.pangrova.persistence.generation.api.exchange.GenerationStageExchangeStore;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildMetadataStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmissionStore;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;

import org.pangrova.metadata.catalog.registry.CatalogRegistry;

import java.util.Objects;
import java.util.Optional;

/** Single installation shared by write admission, dispatch, Worker reports and published reads. */
record GenerationServices(GenerationJobStore jobs, GenerationStageExecutionStore stages,
        GenerationStageExchangeStore exchanges, GenerationMultipartJournal multipart,
        GeneratedValueBuildSubmissionStore submissions, GeneratedValueBuildMetadataStore publications,
        GeneratedWriteAuthorization authorization, CatalogRegistry catalogs,
        Optional<CoordinatorDataCatalog.Stores> dataCatalog, Optional<IndexingBootstrap.Stores> indexes) {
    GenerationServices {
        Objects.requireNonNull(jobs, "jobs");
        Objects.requireNonNull(stages, "stages");
        Objects.requireNonNull(exchanges, "exchanges");
        Objects.requireNonNull(multipart, "multipart");
        Objects.requireNonNull(submissions, "submissions");
        Objects.requireNonNull(publications, "publications");
        Objects.requireNonNull(authorization, "authorization");
        Objects.requireNonNull(catalogs, "catalogs");
        Objects.requireNonNull(dataCatalog, "dataCatalog");
        Objects.requireNonNull(indexes, "indexes");
    }
}
