package org.pangrova.metastore.client;

import org.pangrova.server.coordinator.bootstrap.LiveMaintenanceLeader;

import java.nio.file.Path;

/** Start two genuinely admitted Coordinator sessions against the isolated Rust fixture. */
public final class LiveMaintenanceElection {
    private LiveMaintenanceElection() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Expected an empty working directory");
        var scenario = LiveMaintenanceLeader.install();
        RustMetaServerWorkerRegistryWatchInteropTest.qualifyElection(Path.of(args[0]), scenario::verify);
    }
}
