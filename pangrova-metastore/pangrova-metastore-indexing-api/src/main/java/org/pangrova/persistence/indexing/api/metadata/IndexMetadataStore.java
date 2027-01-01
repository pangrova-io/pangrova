package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents;

/** Complete repository used to assemble indexing operations backed by the same database. */
@Experimental
public interface IndexMetadataStore extends IndexQueryMetadata, IndexDescriptors, IndexBuildGenerations,
        IndexPublications, IndexFileMappings, IndexGenerationCoverage, IndexCleanup, IndexCommitLog, IndexCacheEvents,
        IndexFileStatistics, IndexSchemaEvolutionStore, ScalarSnapshotPins, ScalarArtifactIntents {}
