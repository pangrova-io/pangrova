package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.SourceVersion;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.VersionDescription;
import org.pangrova.generation.api.publication.GenerationManifest;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Maps actual PostgreSQL publication lifecycle observations through the existing public REST wire codec. */
public final class DatasetPublicationMetadataOracle {
    private DatasetPublicationMetadataOracle() {}

    public static void verify(Version version, GenerationManifest manifest) throws Exception {
        var source = version.definition().source();
        var metadata = TrainingDatasetsResource.metadata(new VersionDescription(version,
                List.of(new SourceVersion(source.id(), source.format(), source.snapshot()))));
        var wire = JsonMapperFactory.create().readTree(JsonMapperFactory.writer().writeValueAsBytes(metadata));
        assertThat(wire.path("state").asText()).isEqualTo(version.state().name());
        assertThat(wire.path("readStrategy").asText()).isEqualTo("MATERIALIZED");
        assertThat(wire.path("readCapability").asText()).isEqualTo("MATERIALIZED_RANGE");
        assertThat(wire.path("jobId").asText()).isEqualTo(manifest.jobId());
        assertThat(wire.path("schemaSha256").asText()).isEqualTo(version.definition().outputSchemaSha256());
        assertThat(wire.path("sourceVersions").get(0).path("snapshot").asText()).isEqualTo(manifest.sourceSnapshot());
        if (version.state() == TrainingDatasetState.PUBLISHING) {
            assertThat(wire.path("manifestSha256").isNull()).isTrue();
            assertThat(wire.path("splitRowCounts").isNull()).isTrue();
        } else {
            assertThat(version.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
            assertThat(wire.path("manifestSha256").asText()).isEqualTo(manifest.manifestSha256());
            assertThat(wire.path("splitRowCounts").path("all").longValue()).isEqualTo(manifest.rowCount());
        }
        assertThat(wire.toString()).doesNotContain(source.location(), version.definition().pinOwner());
    }
}
