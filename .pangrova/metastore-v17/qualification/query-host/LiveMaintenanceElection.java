package org.pangrova.metastore.client;

import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.server.coordinator.bootstrap.LiveMaintenanceCutover;
import org.pangrova.server.coordinator.bootstrap.LiveMaintenanceLeader;

import java.nio.file.Path;

/** Start two genuinely admitted Coordinator sessions against the isolated Rust fixture. */
public final class LiveMaintenanceElection {
    private LiveMaintenanceElection() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Expected an empty working directory");
        var turnover = new LiveMaintenanceCutover();
        var scenario = LiveMaintenanceLeader.install(turnover);
        try (var bucket = VersionedTestBucket.start("scheduled-journal")) {
            var location = bucket.location();
            var election = new RustMetaServerWorkerRegistryWatchInteropTest.Election(
                    location.revisionScopeSha256(), location.baseKey(), scenario::verify,
                    (registry, source, execution, coordinator, taskWindow, first, peer, second, issuer, provider,
                            next) -> turnover.verify(bucket, registry, source, execution, coordinator, taskWindow,
                                    first, peer, second, issuer, provider, next)::verify);
            RustMetaServerWorkerRegistryWatchInteropTest.qualifyElection(Path.of(args[0]), election);
        }
    }
}
