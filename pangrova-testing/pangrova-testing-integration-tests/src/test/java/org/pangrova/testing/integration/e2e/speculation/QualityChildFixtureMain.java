package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;
import java.io.IOException;
import java.nio.file.Path;

/** Isolated test bootstrap; the release path never installs this fault. */
public final class QualityChildFixtureMain {
    static final String DIRECTORY_PROPERTY = "pangrova.test.quality-child.directory";
    private QualityChildFixtureMain() {}
    public static void main(String[] args) throws IOException {
        var root = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        ProcessMutationFaults.install(new QualityChildHold(root));
        PangrovaCoordinatorMain.main(args);
    }
}
