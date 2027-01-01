package org.pangrova.server.worker.bootstrap;

import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;

/** Trusted test process installs only the existing private ordered artifact role. */
public final class OssMaterializedQualificationWorkerMain {
    private OssMaterializedQualificationWorkerMain() {}

    public static void main(String[] args) throws Exception {
        var properties = ServerConfigurationLoader.load(args, "worker.yml");
        var config = PangrovaWorkerMain.buildBootstrapConfig(properties);
        PangrovaWorkerMain.validateProductionConfig(config);
        var bootstrap = new WorkerBootstrap(config, new LoggingAuditEventWriter());
        try {
            PangrovaWorkerMain.installMembership(properties, bootstrap);
            bootstrap.setCatalogResourceResolver(WorkerCatalogRuntime.discoverTrainingArtifactQualification(
                    config.coordinatorUrl(), config.internalAuthSecret(),
                    Thread.currentThread().getContextClassLoader(), config.pluginDirectory(),
                    PangrovaWorkerMain.readIcebergWriter(args,
                            org.pangrova.server.bootstrap.VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class))));
            WorkerCompactionRuntimeBootstrap.install(properties, bootstrap);
            CdcWorkerRuntimeBootstrap.install(properties, bootstrap);
            Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdownForProcessExit, "worker-shutdown"));
            bootstrap.start();
            bootstrap.awaitShutdown();
        } finally {
            bootstrap.shutdown();
        }
    }
}
