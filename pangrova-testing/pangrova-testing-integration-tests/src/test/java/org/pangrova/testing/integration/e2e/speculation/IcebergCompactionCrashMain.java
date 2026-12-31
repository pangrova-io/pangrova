package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.server.coordinator.bootstrap.IcebergCompactionObservation;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;

/** Isolated real Coordinator process with a read-only pause at the original compaction boundary. */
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
        IcebergCompactionObservation.observe((point, table, run, epoch, ordinal, evidence) ->
                IcebergCompactionCoordinatorCrash.observe(directory, point, table, run, epoch, ordinal, evidence));
        PangrovaCoordinatorMain.main(args);
    }
}
