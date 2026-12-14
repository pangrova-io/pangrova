package org.pangrova.server.worker.bootstrap;

import org.pangrova.protocol.catalog.LanceOssBlobReadQualification;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.worker.bootstrap.WorkerBootstrap;

/** Test-only composition: run the normal Worker with the one explicitly enrolled OSS read role. */
public final class OssRetainedMediaQualificationWorkerMain {
    public static final String EVIDENCE_PROPERTY = "pangrova.test.oss-retained-media-fixture-evidence";
    public static final String INVENTORY_PROPERTY = "pangrova.test.oss-retained-media-fixture-inventory";

    private OssRetainedMediaQualificationWorkerMain() {}

    public static void main(String[] args) throws Exception {
        var properties = ServerConfigurationLoader.load(args, "worker.yml");
        var config = PangrovaWorkerMain.buildBootstrapConfig(properties);
        PangrovaWorkerMain.validateProductionConfig(config);
        var bootstrap = new WorkerBootstrap(config, new LoggingAuditEventWriter());
        try {
            PangrovaWorkerMain.installConfiguredRoles(properties, bootstrap, java.util.Optional.empty());
            bootstrap.installQualifiedOriginalOssBlobRead(config.workerId(), new LanceOssBlobReadQualification(
                    System.getProperty(EVIDENCE_PROPERTY), System.getProperty(INVENTORY_PROPERTY)));
            Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdownForProcessExit, "worker-shutdown"));
            bootstrap.start();
            bootstrap.awaitShutdown();
        } finally {
            bootstrap.shutdown();
        }
    }
}
