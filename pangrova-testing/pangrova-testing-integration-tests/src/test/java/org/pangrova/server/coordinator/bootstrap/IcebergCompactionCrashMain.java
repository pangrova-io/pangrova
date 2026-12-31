package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.testing.integration.e2e.speculation.IcebergCompactionCoordinatorCrash;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;

/**
 * Isolated real Coordinator process with a read-only pause at the original compaction boundary.
 * The observer is injected through this process bootstrap; no production default observes anything.
 */
public final class IcebergCompactionCrashMain {
    public static final String DIRECTORY_PROPERTY = "pangrova.test.iceberg-compaction-crash";

    private IcebergCompactionCrashMain() {}

    public static void main(String[] args) {
        Path directory;
        try {
            directory = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        } catch (IOException invalid) {
            throw new UncheckedIOException(invalid);
        }
        PangrovaCoordinatorMain.launch(args, host -> { }, host -> host.configureIcebergCompactionObservation(
                IcebergCompactionObservation.of((point, table, run, epoch, ordinal, evidence) ->
                        IcebergCompactionCoordinatorCrash.observe(directory, point, table, run, epoch, ordinal,
                                evidence))));
    }
}
