package org.pangrova.metastore.client;

import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.server.coordinator.bootstrap.LiveLineageDelivery;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost;

import java.nio.file.Path;
import java.util.Optional;
import java.util.UUID;

/** Exercise the real HTTP emitter and Raft-backed delivery queue without a JDBC classpath. */
public final class LiveLineageHost {
    private LiveLineageHost() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Expected isolated fixture directory");
        // A source retains stream identities after acknowledgement. Use independent authorities to
        // exercise 1,024 genuine publications within the existing 512-record limit per authority.
        for (int scope = 0; scope < 8; scope++) {
            run(java.nio.file.Files.createDirectory(Path.of(args[0], "scope-" + scope)), scope == 0);
        }
    }

    private static void run(Path directory, boolean failures) throws Exception {
        try (var bucket = VersionedTestBucket.start("query-journal")) {
            var location = bucket.location();
            var routes = new LiveMetaQueryHost.Routes(location, bucket::newProvider, VersionedTestBucket::unusedProvider,
                    Optional.empty(), Optional.empty(), false, LiveMetaQueryHost.QualityWrite.NONE);
            var lifecycle = new LiveQueryHostScenario.Lifecycle<Void>("lineage-worker", (deployment, worker) -> {
                var setup = WorkerLifecycleQualification.configuration(deployment, routes);
                LiveMetaQueryHost.verifyWorkerLifecycle("lineage-owner", setup, UUID.randomUUID().toString(),
                        host -> LiveLineageDelivery.verify(host, failures,
                                RustMetaServerWorkerRegistryWatchInteropTest.LINEAGE_PAGE_COUNT,
                                RustMetaServerWorkerRegistryWatchInteropTest.LINEAGE_PAGE_PAIRS));
            });
            var scenario = new LiveQueryHostScenario<>(LiveMetaQueryHost.FRAMES.revisionScopeSha256(),
                    LiveMetaQueryHost.CATALOG.revisionScopeSha256(), location.revisionScopeSha256(),
                    location.baseKey(), false, false, false, Optional.empty(), lifecycle);
            RustMetaServerWorkerRegistryWatchInteropTest.qualify(directory, Optional.of(scenario));
        }
    }
}
