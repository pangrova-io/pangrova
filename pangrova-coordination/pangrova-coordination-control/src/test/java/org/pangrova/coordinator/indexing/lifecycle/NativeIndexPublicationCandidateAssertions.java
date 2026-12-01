package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Assertions over the actual published Native generation and unqualified metadata. */
final class NativeIndexPublicationCandidateAssertions {

    private NativeIndexPublicationCandidateAssertions() {}

    static void verify(JdbcIndexMetadataStore indexes, IndexDescriptor descriptor,
                       QualifiedTableName table, Instant start, String snapshot) {
        // Metadata READY alone cannot stand for the actual immutable publication.
        var actual = indexes.findPublishedIndexCandidates(
                descriptor.tenantId(), table.catalog(), table.schema(), table.table(), snapshot, List.of("embedding"));
        assertThat(actual).singleElement().satisfies(candidate -> {
            assertThat(candidate.descriptor().indexId()).isEqualTo(descriptor.indexId());
            assertThat(candidate.sourceId()).isEqualTo(table.toString());
            assertThat(candidate.sourceSnapshot()).isEqualTo(snapshot);
            assertThat(candidate.artifactType()).isEqualTo(GenerationOutputTypeIds.VECTOR_INDEX);
            assertThat(candidate.format().writerBuildId()).isEqualTo(
                    BuiltInCapabilityCatalog.diskAnnArtifactFormat().getWriterBuildId());
        });
        indexes.registerIndex(new IndexDescriptor("ready-without-publication", "unproven",
                table.catalog(), table.schema(), table.table(), List.of("embedding"), IndexType.VECTOR,
                descriptor.properties(), IndexState.READY,
                null, 9, snapshot, snapshot, start, start, descriptor.tenantId()));
        assertThat(indexes.findPublishedIndexCandidates(
                descriptor.tenantId(), table.catalog(), table.schema(), table.table(), snapshot, List.of("embedding")))
                .containsExactlyElementsOf(actual);
        assertThat(indexes.findPublishedIndexCandidates(
                descriptor.tenantId(), table.catalog(), table.schema(), table.table(), "another-snapshot", List.of("embedding")))
                .isEmpty();
        assertThat(indexes.findPublishedIndexCandidates(
                "another-tenant", table.catalog(), table.schema(), table.table(), snapshot, List.of("embedding")))
                .isEmpty();
        indexes.dropIndex("ready-without-publication", start.plusSeconds(12));
    }
}
