package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.protocol.catalog.IcebergCompactionCatalogFormat;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority;
import org.pangrova.protocol.catalog.IcebergStageExchange;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.server.coordinator.bootstrap.CompactionStageControlTransport;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.catalog.CompactionStageChannel;
import org.pangrova.worker.catalog.IcebergStageControlClient;

import javax.sql.DataSource;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/** An independently provisioned single-host peer on the ordinary shared Worker stage channel. */
record IcebergOriginalStageTransportFixture(TestTlsAuthority ca, CompactionStageControlTransport host,
        IcebergWorkerStageOperations operations, CompactionStageChannel channel,
        AtomicReference<IssuedCompactionStages.Peer> peer, AtomicReference<Throwable> hostFailure,
        ConnectorPluginInventory inventory, ConnectorServiceLease<IcebergCompactionCatalogFormat> workerFormat)
        implements AutoCloseable {
    static IcebergOriginalStageTransportFixture start(DataSource db,
            IcebergRetainedCompactionPlanningFixture.PlanningContext context,
            IcebergRetainedCompactionWorkerFixture.FinalizationCall finalization) throws Exception {
        var ca = new TestTlsAuthority(Files.createTempDirectory("iceberg-original-stage-tls-"));
        var operations = new IcebergWorkerStageOperations(new IssuedCompactionStages(
                new JdbcCompactionWorkerAuthority(db)), (deployment, tenant) -> {
                    if (!context.source().declaration().deployment().equals(deployment)
                            || !context.source().request().tenant().equals(tenant)) {
                        throw new IllegalArgumentException("Iceberg original deployment differs");
                    }
                    return context.host()::openIcebergCompactionStage;
                }, finalization.stageInputs()::open);
        CompactionStageControlTransport host = null;
        ConnectorPluginInventory inventory = null;
        ConnectorServiceLease<IcebergCompactionCatalogFormat> workerFormat = null;
        try {
            var identity = ca.issue("coordinator", "localhost", false);
            var settings = new CompactionStageControlTransport.Settings(new InetSocketAddress("localhost", 0),
                    TestHttpsEndpoint.serverContext(ca.root(), identity), 4, 2, 4, Duration.ofSeconds(8));
            var credential = UUID.randomUUID().toString();
            var peer = new AtomicReference<IssuedCompactionStages.Peer>();
            var hostFailure = new AtomicReference<Throwable>();
            var route = new CompactionStageControlTransport.Endpoint<>(IcebergStageExchange.PATH,
                    IcebergStageExchange.Call.class, (authenticated, call) -> {
                        try {
                            return operations.execute(authenticated, call);
                        } catch (java.io.IOException | RuntimeException failure) {
                            hostFailure.compareAndSet(null, failure);
                            throw failure;
                        }
                    });
            host = CompactionStageControlTransport.start(settings, (tls, authorization) ->
                    ("Bearer " + credential).equals(authorization) ? Optional.ofNullable(peer.get()) : Optional.empty(),
                    List.of(route));
            inventory = ConnectorPluginInventory.open(IcebergOriginalStageTransportFixture.class.getClassLoader(),
                    ConnectorRole.WORKER, Optional.empty());
            workerFormat = inventory.acquireService(context.source().declaration().provider(),
                    IcebergCompactionCatalogFormat.class).orElseThrow();
            var channel = new CompactionStageChannel(URI.create("https://localhost:" + host.address().getPort()),
                    credential, 1, TestHttpsEndpoint.trustContext(ca.root()));
            return new IcebergOriginalStageTransportFixture(ca, host, operations, channel, peer, hostFailure,
                    inventory, workerFormat);
        } catch (Exception | Error failure) {
            try {
                if (workerFormat != null) workerFormat.close();
                if (inventory != null) inventory.close();
                if (host != null) host.close();
            } finally {
                operations.close();
                ca.close();
            }
            throw failure;
        }
    }

    CompactionWorkerResources resources(SourceCatalogDeclaration declaration, String tenant,
            java.util.Map<String, String> resolved, java.nio.file.Path drafts, long fileLimit, long spoolLimit) {
        var authority = new IcebergStageControlClient(channel).access(declaration);
        return workerFormat.call(format -> format.workerCompactionResources(declaration, tenant, resolved,
                authority, drafts, fileLimit, spoolLimit));
    }

    void register(String worker, WorkerExecutionIdentity identity) {
        if (!peer.compareAndSet(null, new IssuedCompactionStages.Peer(worker, identity))) {
            throw new IllegalStateException("Original Worker was already registered");
        }
    }

    @Override
    public void close() throws Exception {
        try (ca; operations; host; channel; inventory; workerFormat) {
            // Closing resources in reverse order joins client requests and host callbacks before format cleanup.
        }
    }
}
