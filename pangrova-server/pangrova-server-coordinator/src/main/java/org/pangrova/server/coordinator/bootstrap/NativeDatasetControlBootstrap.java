package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;

import java.util.Optional;
import java.util.function.Supplier;

/** Owns the shared authenticated metadata client and late-bound process control services. */
final class NativeDatasetControlBootstrap implements AutoCloseable {

    private final NativeDatasetControlClient client;
    private final WorkerNativeDatasetControl.Dependencies dependencies;
    private final javax.sql.DataSource metadataDataSource;
    private final CurrentModelAuthority modelAuthority;
    private final org.pangrova.security.api.secret.SecretResolver secrets;
    private boolean closed;
    private org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher realtimeEvents;

    NativeDatasetControlBootstrap(String secret, Supplier<QueryBootstrap> queries,
                                 Supplier<HighAvailabilityCoordinationService> coordination,
                                 javax.sql.DataSource metadataDataSource, CurrentModelAuthority modelAuthority,
                                 org.pangrova.security.api.secret.SecretResolver secrets) {
        this.metadataDataSource = java.util.Objects.requireNonNull(metadataDataSource);
        this.modelAuthority = java.util.Objects.requireNonNull(modelAuthority, "modelAuthority");
        this.secrets = java.util.Objects.requireNonNull(secrets, "secrets");
        client = new NativeDatasetControlClient(secret);
        dependencies = new WorkerNativeDatasetControl.Dependencies(
                () -> requireStarted(requireStarted(queries.get()).workerManager()).getActiveWorkers(),
                () -> requireStarted(requireStarted(queries.get()).writeCommitJournal()),
                () -> WriteCommitComponentFactory.createFencer(requireStarted(coordination.get())),
                () -> requireStarted(coordination.get()).getCurrentEpoch());
    }

    synchronized Optional<NativeDatasetControlPlane> forCatalog(CatalogDescriptor catalog) {
        if (closed) {
            throw new IllegalStateException("Native metadata control bootstrap is closed");
        }
        return Optional.of(new WorkerNativeDatasetControl(
                catalog, dependencies, client, sourceCatalog(catalog), secrets, Optional.ofNullable(realtimeEvents)));
    }

    /** The private release owner may enroll only an independently proved running artifact and Native cohort. */
    synchronized void installRealtimeEventPublication(String runningArtifact,
            org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher.Qualification proof) {
        if (closed || realtimeEvents != null) {
            throw new IllegalStateException("Original realtime event release cannot be replaced");
        }
        var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcRealtimeEventPublicationAuthority(
                metadataDataSource, modelAuthority, CoordinatorTableWriteAuthority.create());
        realtimeEvents = new org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher(
                runningArtifact, proof, dependencies, client, authority);
    }

    /** No trusted release is enrolled by ordinary Native metadata startup. */
    org.pangrova.protocol.v2.RuntimeCommand requireRealtimeEventProof(String workerId,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            org.pangrova.protocol.v2.RuntimeCommand command) throws com.google.protobuf.InvalidProtocolBufferException {
        org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher role;
        synchronized (this) {
            if (closed || realtimeEvents == null) {
                throw new IllegalStateException("Original realtime event release has not been enrolled");
            }
            role = realtimeEvents;
        }
        return role.requireProof(workerId, peer, command);
    }

    synchronized Optional<org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort> receiptPortForCatalog(
            CatalogDescriptor catalog) {
        if (closed) {
            throw new IllegalStateException("Native metadata control bootstrap is closed");
        }
        return Optional.of(new WorkerNativeDatasetControl(
                catalog, dependencies, client, sourceCatalog(catalog), secrets));
    }

    synchronized Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog> sourceForCatalog(
            CatalogDescriptor catalog) {
        if (closed) throw new IllegalStateException("Native metadata control bootstrap is closed");
        return Optional.of(sourceCatalog(catalog));
    }

    private org.pangrova.connector.api.metadata.ManagedSourceCatalog sourceCatalog(CatalogDescriptor catalog) {
        return catalogAuthority(new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                catalog.name(), catalog.incarnationId(), catalog.revision()));
    }

    synchronized org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog catalogAuthority(
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment) {
        if (closed) throw new IllegalStateException("Native metadata control bootstrap is closed");
        return new org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog(metadataDataSource,
                deployment,
                executionId -> requireStarted(dependencies.fencer().get()).currentAnchor(executionId),
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(),
                        modelAuthority,
                CoordinatorTableWriteAuthority.create()::requireCurrent);
    }

    /** Separate original-task authority. Ordinary source catalog handles retain their disabled verifier. */
    synchronized org.pangrova.protocol.catalog.IcebergCompactionAdmission.Provider qualifiedIcebergAuthority(
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
            org.pangrova.protocol.catalog.IcebergCompactionAdmission.FinalPublicationVerifier verifier) {
        if (closed) throw new IllegalStateException("Native metadata control bootstrap is closed");
        return new org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog(metadataDataSource,
                deployment, executionId -> requireStarted(dependencies.fencer().get()).currentAnchor(executionId),
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(),
                modelAuthority, CoordinatorTableWriteAuthority.create()::requireCurrent, verifier);
    }

    private static <T> T requireStarted(T service) {
        if (service == null) {
            throw new IllegalStateException("Native metadata control dependencies are not started");
        }
        return service;
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
        }
        client.close();
    }
}
