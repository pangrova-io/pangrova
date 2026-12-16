package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.protocol.catalog.IcebergCompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.server.coordinator.bootstrap.IcebergStageDeploymentTestSupport;
import org.pangrova.server.coordinator.bootstrap.CoordinatorCompactionDeployment;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.transport.CompactionStageChannel;
import org.pangrova.worker.catalog.IcebergStageControlClient;

import javax.sql.DataSource;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/** An independently provisioned single-host peer on the ordinary shared Worker stage channel. */
record IcebergOriginalStageTransportFixture(TestTlsAuthority ca,
        AtomicReference<CoordinatorCompactionDeployment.StageControlLifetime> host,
        IcebergWorkerStageOperations operations, CompactionStageChannel channel, int port,
        Path directory, Path credential, TestTlsAuthority.Identity server, CompactionPlanningRequest request,
        ConnectorPluginInventory inventory, ConnectorServiceLease<IcebergCompactionCatalogFormat> workerFormat)
        implements AutoCloseable {
    static IcebergOriginalStageTransportFixture start(DataSource db,
            IcebergRetainedCompactionPlanningFixture.PlanningContext context,
            IcebergRetainedCompactionWorkerFixture.FinalizationCall finalization) throws Exception {
        var directory = Files.createTempDirectory("iceberg-original-stage-tls-");
        var ca = new TestTlsAuthority(directory);
        var operations = finalization.catalogs().operations(new IssuedCompactionStages(
                new JdbcCompactionWorkerAuthority(db)));
        ConnectorPluginInventory inventory = null;
        ConnectorServiceLease<IcebergCompactionCatalogFormat> workerFormat = null;
        try {
            var identity = ca.issue("coordinator", "localhost", false);
            int port;
            try (var socket = new ServerSocket(0, 1, InetAddress.getByName("localhost"))) {
                port = socket.getLocalPort();
            }
            var credential = UUID.randomUUID().toString();
            var credentialFile = Files.writeString(directory.resolve("worker-credential"), credential);
            inventory = ConnectorPluginInventory.open(IcebergOriginalStageTransportFixture.class.getClassLoader(),
                    ConnectorRole.WORKER, Optional.empty(), ConnectorServiceContracts.INSTANCE);
            workerFormat = inventory.acquireService(context.source().declaration().provider(),
                    IcebergCompactionCatalogFormat.class).orElseThrow();
            var channel = new CompactionStageChannel(URI.create("https://localhost:" + port),
                    credential, 1, TestHttpsEndpoint.trustContext(ca.root()));
            return new IcebergOriginalStageTransportFixture(ca, new AtomicReference<>(), operations, channel, port,
                    directory, credentialFile, identity, context.source().request(), inventory, workerFormat);
        } catch (Exception | Error failure) {
            try {
                if (workerFormat != null) workerFormat.close();
                if (inventory != null) inventory.close();
            } finally {
                operations.close();
                ca.close();
            }
            throw failure;
        }
    }

    CompactionWorkerResources resources(SourceCatalogDeclaration declaration, String tenant,
            java.util.Map<String, String> resolved, java.nio.file.Path drafts, long fileLimit, long spoolLimit,
            Optional<CompactionWorkerResources.NativeSortBudget> nativeSort, boolean deleteAware) {
        var authority = new IcebergStageControlClient(channel).access(declaration);
        return workerFormat.call(format -> {
            var role = deleteAware ? format.withDeleteAware() : nativeSort.map(format::withNativeSort).orElse(format);
            return role.workerCompactionResources(declaration, tenant, resolved,
                    authority, drafts, fileLimit, spoolLimit);
        });
    }

    synchronized void register(String worker, WorkerExecutionIdentity identity,
            Optional<CompactionWorkerResources.NativeSortBudget> nativeSort, boolean deleteAware) {
        if (host.get() != null) throw new IllegalStateException("Original Worker was already registered");
        host.set(IcebergStageDeploymentTestSupport.start(directory, port, ca.root(), server, credential,
                worker, identity, request, operations, nativeSort, deleteAware));
    }

    @Override
    public void close() throws Exception {
        var listener = host.get();
        try (ca; operations; listener; channel; inventory; workerFormat) {
            // Join the real configured listener before closing the borrowed host operations.
        }
    }
}
