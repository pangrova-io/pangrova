package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;
import java.io.IOException;
import java.nio.file.Path;

/** Test-only original journal fault, never part of the released host. */
public final class OriginalWriteTerminalFixtureMain {
    static final String DIRECTORY_PROPERTY = "pangrova.test.original-write-terminal.directory";
    private OriginalWriteTerminalFixtureMain() {}
    public static void main(String[] args) throws IOException {
        var directory = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        ProcessMutationFaults.install(new OriginalWriteTerminalHold(directory));
        PangrovaCoordinatorMain.main(args);
    }
}
