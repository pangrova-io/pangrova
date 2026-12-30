package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;

import java.io.IOException;
import java.nio.file.Path;

/** Test artifact only. Forwards all real mTLS traffic except the explicitly armed, not-yet-sent terminal mutation. */
public final class FrozenStageTerminalFixtureMain {
    private FrozenStageTerminalFixtureMain() {}

    public static void main(String[] args) throws IOException {
        var root = Path.of(System.getProperty(FrozenStageCoordinatorFixtureMain.DIRECTORY_PROPERTY)).toRealPath();
        ProcessMutationFaults.install(new StageTerminalHold(root));
        PangrovaCoordinatorMain.main(args);
    }
}
