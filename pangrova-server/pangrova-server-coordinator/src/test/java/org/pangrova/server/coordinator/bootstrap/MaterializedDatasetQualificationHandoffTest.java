package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.security.api.identity.UserIdentity;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Pure fixture handoff checks, separate from the required independent Native acceptance. */
class MaterializedDatasetQualificationHandoffTest {
    @TempDir Path directory;

    @Test
    void reopensIndependentOssDestinationAndPublishedVersionReceipt() throws Exception {
        var actor = new UserIdentity("fixture-actor", Set.of("fixture"), Map.of(), Instant.EPOCH);
        var input = new MaterializedDatasetQualificationMain.Input(actor, "fixture-tenant", 19, 20,
                MaterializedDatasetQualificationMain.OSS_DESTINATION);
        Path request = directory.resolve("input.json");
        MaterializedDatasetQualificationMain.write(request, input);
        assertThat(JsonMapperFactory.shared().readValue(request.toFile(),
                MaterializedDatasetQualificationMain.Input.class)).isEqualTo(input);
        var publication = new MaterializedDatasetQualificationMain.MixedPublication("b".repeat(64), 4, "job", "generation");
        Path receipt = directory.resolve("published.json");
        MaterializedDatasetQualificationMain.write(receipt, publication);
        assertThat(JsonMapperFactory.shared().readValue(receipt.toFile(),
                MaterializedDatasetQualificationMain.MixedPublication.class)).isEqualTo(publication);
    }

    @Test
    void reopensExactActorAndFrozenRangeReceiptWithoutPartialFiles() throws Exception {
        var actor = new UserIdentity("fixture-actor", Set.of("fixture"), Map.of("directory", "ldap"),
                Instant.parse("2026-01-01T00:00:00Z"));
        var input = new MaterializedDatasetQualificationMain.Input(actor, "fixture-tenant", 19, 20);
        var inputFile = directory.resolve("input.json");
        MaterializedDatasetQualificationMain.write(inputFile, input);
        assertThat(JsonMapperFactory.shared().readValue(inputFile.toFile(),
                MaterializedDatasetQualificationMain.Input.class)).isEqualTo(input);

        var range = new TrainingDatasetReadService.Range("spec_catalog", "default", "materialized_qualification",
                1, "a".repeat(64), "all", 0, TrainingDatasetLifecycleStore.ORDER_VERSION, 1, 3, List.of("id"));
        var receipt = new TrainingDatasetReadService.OpenedRange(range, "fixture-read",
                new ResultEndpoint("localhost", 8815, "fixture-result", ResultProtocol.GRPC_TLS.value()),
                Instant.parse("2026-01-01T00:01:00Z").toEpochMilli());
        var receiptFile = directory.resolve("range.json");
        MaterializedDatasetQualificationMain.write(receiptFile, receipt);
        assertThat(JsonMapperFactory.shared().readValue(receiptFile.toFile(),
                TrainingDatasetReadService.OpenedRange.class)).isEqualTo(receipt);
        try (var files = Files.list(directory)) {
            assertThat(files.toList()).containsExactlyInAnyOrder(inputFile, receiptFile);
        }
    }
}
