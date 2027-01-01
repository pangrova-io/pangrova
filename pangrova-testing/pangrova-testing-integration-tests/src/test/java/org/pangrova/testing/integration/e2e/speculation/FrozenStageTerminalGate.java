package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.enums.StageImportState;
import org.pangrova.file.api.importing.StageImportRows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** Private process fault window between the original Native commit and this one Stage parent acknowledgment. */
final class FrozenStageTerminalGate implements AutoCloseable {
    private final Path root;
    private final IndependentLocalProcesses processes;
    private final StageImportRequest request;
    private final String catalog;
    private final String table;

    private FrozenStageTerminalGate(Path root, IndependentLocalProcesses processes, StageImportRequest request,
            String catalog, String table) {
        this.root = root;
        this.processes = processes;
        this.request = request;
        this.catalog = catalog;
        this.table = table;
    }

    static FrozenStageTerminalGate install(Path root, IndependentLocalProcesses processes, StageImportRequest request,
            String catalog, String table) throws IOException {
        var path = root.toRealPath();
        Files.writeString(path.resolve("hold-stage-publish"), request.importId().toString(), StandardOpenOption.CREATE_NEW);
        return new FrozenStageTerminalGate(path, processes, request, catalog, table);
    }

    record Snapshot(long version, String manifestSha256, String fingerprint) {}

    Snapshot awaitCommittedBeforeTerminal(Duration timeout) throws Exception {
        var marker = root.resolve("held-publish-" + request.importId());
        Awaitility.await("the packaged Coordinator reached the exact unsent Meta terminal command")
                .atMost(timeout).until(() -> Files.isRegularFile(marker));
        var command = Files.readAllLines(marker);
        assertThat(command).hasSize(3);
        assertThat(Long.parseLong(command.get(0))).isEqualTo(processes.coordinatorPid());
        var original = OriginalBlobAdmissionEvidence.read(processes, StageImportRows.childExecutionId(request.importId()));
        var receipt = original.receipt();
        assertThat(receipt.fingerprint()).isEqualTo(command.get(1));
        assertThat(receipt.table()).isEqualTo(request.destinationTableId());
        var source = processes.lance(catalog, "default", table);
        assertThat(source.table()).isEqualTo(receipt.table());
        assertThat(source.reference().membershipId()).isEqualTo(receipt.fingerprint());
        assertThat(source.manifest().sha256()).isEqualTo(command.get(2));
        assertThat(source.reference().version()).isEqualTo(Math.addExact(original.base(), 1));
        try (var client = processes.coordinatorClientBuilder().build()) {
            assertThat(client.stageImports().statusFor(request).state()).isEqualTo(StageImportState.WRITING);
        }
        return new Snapshot(source.reference().version(), source.manifest().sha256(), receipt.fingerprint());
    }

    void release() throws IOException {
        var armed = root.resolve("hold-stage-publish");
        if (Files.isRegularFile(armed) && Files.readString(armed).equals(request.importId().toString())) {
            Files.delete(armed);
        }
    }

    @Override public void close() throws IOException {
        release();
    }
}
