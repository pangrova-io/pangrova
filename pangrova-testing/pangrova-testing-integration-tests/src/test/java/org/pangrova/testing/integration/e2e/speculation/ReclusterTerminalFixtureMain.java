package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;
import java.io.IOException;
import java.nio.file.Path;

/** Isolated test entry, never an option of the released Coordinator. */
public final class ReclusterTerminalFixtureMain {
    static final String DIRECTORY_PROPERTY = "pangrova.test.recluster-terminal.directory";
    private ReclusterTerminalFixtureMain() {}
    public static void main(String[] args) throws IOException {
        var root = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        ProcessMutationFaults.install(new ReclusterTerminalGate(root));
        PangrovaCoordinatorMain.main(args);
    }
}
