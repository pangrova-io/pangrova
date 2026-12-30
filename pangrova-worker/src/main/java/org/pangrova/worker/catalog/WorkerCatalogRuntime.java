package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head;
import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;
import org.pangrova.connector.api.plugin.ManagedInsertFactory;

import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.OriginalSdkWriteQualification;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.protocol.source.RealtimeEventOutputCodec;
import org.pangrova.worker.catalog.WorkerCatalogRegistry.CatalogEntry;
import org.pangrova.worker.catalog.WorkerCatalogRegistry.CatalogRuntime;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.worker.connector.session.TaskConnectorSession;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.catalog.MaterializationTaskContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.QualifiedMaterializationRead;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import java.nio.file.Path;
import java.util.Optional;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;

import java.security.MessageDigest;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Production Worker-local connector runtime. Catalog revisions are fetched from the authenticated
 * Coordinator endpoint, secret references are resolved locally, and exact Coordinator output
 * handles are leased per task.
 */
@ThreadSafe
public final class WorkerCatalogRuntime implements CatalogResourceResolver, AutoCloseable {

    private final WorkerCatalogRegistry catalogs;
    private final ConnectorPluginInventory plugins;
    private volatile Optional<PaimonIssuedTaskRuntime> issuedPaimon;
    private final Optional<ConfiguredPaimonRole> configuredPaimon;
    private final Optional<ConfiguredIcebergRole> configuredIceberg;
    private volatile Optional<IcebergIssuedTaskRuntime> issuedIceberg = Optional.empty();
    private final boolean trainingArtifactQualification;
    private volatile Optional<TypedOssTargetRole> typedOssTarget = Optional.empty();
    private final boolean ordinaryFileTransport;
    private volatile RealtimeStageFactory realtimeStageFactory;
    private org.pangrova.worker.file.ObjectStoreAccessorFactory realtimeStores;
    private final ConcurrentHashMap<String, TaskCatalogResources> taskBindings = new ConcurrentHashMap<>();

    /** Creates a runtime from trusted deployment and plugin inventories. */
    private WorkerCatalogRuntime(
            CatalogDeploymentClient deployments,
            ConnectorPluginInventory plugins,
            SecretResolver secrets, Optional<PaimonIssuedTaskRuntime> issuedPaimon,
            boolean trainingArtifactQualification, boolean ordinaryFileTransport,
            Optional<ConfiguredPaimonRole> configuredPaimon, Optional<ConfiguredIcebergRole> configuredIceberg) {
        this.configuredPaimon = java.util.Objects.requireNonNull(configuredPaimon);
        this.configuredIceberg = java.util.Objects.requireNonNull(configuredIceberg);
        this.plugins = plugins;
        this.issuedPaimon = issuedPaimon;
        this.trainingArtifactQualification = trainingArtifactQualification;
        this.ordinaryFileTransport = ordinaryFileTransport;
        catalogs = new WorkerCatalogRegistry(deployments, plugins, secrets);
    }

    /** Discovers connector and secret-provider plugins from the Worker class loader. */
    public static WorkerCatalogRuntime discover(
            String coordinatorUrl, String internalAuthSecret, ClassLoader classLoader) {
        return discover(coordinatorUrl, internalAuthSecret, classLoader, Optional.empty());
    }

    /** Opens a role-scoped inventory with separately deployed connector plugin JARs. */
    public static WorkerCatalogRuntime discover(String coordinatorUrl, String internalAuthSecret,
            ClassLoader classLoader, Optional<Path> pluginDirectory) {
        return discover(coordinatorUrl, internalAuthSecret, classLoader, pluginDirectory, false);
    }

    /** Enables task-local initial OSS CREATE only in the explicitly enrolled mTLS deployment. */
    public static WorkerCatalogRuntime discover(String coordinatorUrl, String internalAuthSecret,
            ClassLoader classLoader, Optional<Path> pluginDirectory, boolean ordinaryFileTransport) {
        return open(coordinatorUrl, internalAuthSecret, classLoader, pluginDirectory,
                plugins -> Optional.empty(), false, ordinaryFileTransport);
    }

    /** Explicit independent plugin role; no role is inferred from ordinary file transport. */
    @Internal
    public record OriginalPaimonRole(Path drafts, long spoolLimit, OriginalSdkWriteQualification qualification,
            Optional<org.pangrova.protocol.catalog.PrivatePaimonWriterSource> privateSource) {
        public OriginalPaimonRole(Path drafts, long spoolLimit, OriginalSdkWriteQualification qualification) {
            this(drafts, spoolLimit, qualification, Optional.empty());
        }
        public OriginalPaimonRole {
            privateSource = java.util.Objects.requireNonNull(privateSource);
            privateSource.ifPresent(source -> source.requireSigned(qualification));
            if (qualification.writer() != OriginalSdkWriter.PAIMON_211) {
                throw new IllegalArgumentException("Expected Paimon write qualification");
            }
            if (drafts == null || !drafts.isAbsolute() || spoolLimit <= 0) {
                throw new IllegalArgumentException("Expected owned original Paimon draft bounds");
            }
        }
    }

    private record ConfiguredPaimonRole(ClassLoader host, OriginalPaimonRole role) {}

    @Internal
    public record OriginalIcebergRole(Path drafts, long spoolLimit, OriginalSdkWriteQualification qualification) {
        public OriginalIcebergRole {
            if (qualification.writer() != OriginalSdkWriter.ICEBERG_112) {
                throw new IllegalArgumentException("Expected Iceberg write qualification");
            }
            if (drafts == null || !drafts.isAbsolute() || spoolLimit <= 0) {
                throw new IllegalArgumentException("Expected owned original Iceberg draft bounds");
            }
        }
    }

    private record ConfiguredIcebergRole(ClassLoader host, OriginalIcebergRole role) {}

    /** Independently qualified roles coexist without sharing format authority. */
    @Internal
    public static WorkerCatalogRuntime discoverQualifiedSdkRoles(String coordinatorUrl, String internalAuthSecret,
            ClassLoader loader, Path pluginDirectory, Optional<OriginalPaimonRole> paimon,
            Optional<OriginalIcebergRole> iceberg) {
        if (paimon.isEmpty() && iceberg.isEmpty()) {
            throw new IllegalArgumentException("No declared original SDK Worker roles");
        }
        return open(coordinatorUrl, internalAuthSecret, loader, Optional.of(pluginDirectory),
                plugins -> Optional.empty(), false, true,
                paimon.map(role -> new ConfiguredPaimonRole(loader, role)),
                iceberg.map(role -> new ConfiguredIcebergRole(loader, role)));
    }

    /** Install the independent original Iceberg role before any task admission. */
    @Internal
    public synchronized void installOriginalIcebergRead(
            Optional<org.pangrova.protocol.catalog.IcebergTaskReadAccess> authority) {
        if (configuredIceberg.isEmpty()) return;
        if (issuedIceberg.isPresent() || !taskBindings.isEmpty()) {
            throw new IllegalStateException("Original Iceberg role must precede task admission");
        }
        var configured = configuredIceberg.orElseThrow();
        var access = authority.orElseThrow(() -> new IllegalStateException("No registered original Iceberg transport"));
        issuedIceberg = Optional.of(IcebergIssuedTaskRuntime.qualifyScoped(plugins, configured.host(), access,
                configured.role().drafts(), configured.role().spoolLimit(), false));
    }



    /** Only this explicit independent deployment expects the existing registered mTLS task read owner. */
    @Internal
    public static WorkerCatalogRuntime discoverQualifiedPaimon(String coordinatorUrl, String internalAuthSecret,
            ClassLoader classLoader, Path pluginDirectory, OriginalPaimonRole role) {
        return open(coordinatorUrl, internalAuthSecret, classLoader, Optional.of(pluginDirectory),
                plugins -> Optional.empty(), false, true, Optional.of(new ConfiguredPaimonRole(classLoader, role)));
    }

    /** The established reporter lends its task-scoped read port before any native task can bind. */
    @Internal
    public synchronized void installOriginalPaimonRead(Optional<PaimonTaskReadAccess> authority) {
        if (configuredPaimon.isEmpty()) return;
        if (issuedPaimon.isPresent() || !taskBindings.isEmpty()) {
            throw new IllegalStateException("Original Paimon role must be installed before task admission");
        }
        var configured = configuredPaimon.orElseThrow();
        var access = authority.orElseThrow(() -> new IllegalStateException("No registered original Paimon transport"));
        issuedPaimon = Optional.of(PaimonIssuedTaskRuntime.qualifyScoped(plugins, configured.host(), access,
                configured.role().drafts(), configured.role().spoolLimit()));
    }

    /** Explicitly trusted in-process qualification only; ordinary Worker bootstrap never installs this authority. */
    @Internal
    public static WorkerCatalogRuntime discoverIssuedPaimon(String coordinatorUrl, String internalAuthSecret,
            ClassLoader classLoader, PaimonTaskReadAccess authority,
            Path drafts, long spoolLimit) {
        return open(coordinatorUrl, internalAuthSecret, classLoader, Optional.empty(),
                plugins -> Optional.of(PaimonIssuedTaskRuntime.discover(plugins, authority, drafts, spoolLimit)),
                false, false);
    }

    /** Package-local qualification seam; the bundled admission and ordinary bootstrap stay unchanged. */
    static WorkerCatalogRuntime qualifyScopedIssuedPaimon(String coordinatorUrl, String internalAuthSecret,
            ClassLoader classLoader, Path pluginDirectory, PaimonTaskReadAccess authority, Path drafts,
            long spoolLimit) {
        return open(coordinatorUrl, internalAuthSecret, classLoader, Optional.of(pluginDirectory),
                plugins -> Optional.of(PaimonIssuedTaskRuntime.qualifyScoped(
                        plugins, classLoader, authority, drafts, spoolLimit)), false, false);
    }

    /** Trusted, in-process qualification only. Normal Worker bootstrap never installs this owner. */
    @Internal
    public static WorkerCatalogRuntime discoverTrainingArtifactQualification(String coordinatorUrl,
            String internalAuthSecret, ClassLoader classLoader, Optional<Path> pluginDirectory) {
        return discoverTrainingArtifactQualification(coordinatorUrl, internalAuthSecret, classLoader, pluginDirectory,
                Optional.empty());
    }

    /** Separate source authority from the private output observer; never infer writer rights from that observer. */
    @Internal
    public static WorkerCatalogRuntime discoverTrainingArtifactQualification(String coordinatorUrl,
            String internalAuthSecret, ClassLoader classLoader, Optional<Path> pluginDirectory,
            Optional<OriginalIcebergRole> originalIceberg) {
        if (originalIceberg.isPresent() && pluginDirectory.isEmpty()) {
            throw new IllegalArgumentException("Verified Iceberg writer requires its original SDK plugin");
        }
        return open(coordinatorUrl, internalAuthSecret, classLoader, pluginDirectory,
                plugins -> Optional.empty(), true, originalIceberg.isPresent(), Optional.empty(),
                originalIceberg.map(role -> new ConfiguredIcebergRole(classLoader, role)));
    }

    /** Installed from the existing verified Dataset release before any task can be admitted. */
    @Internal
    public synchronized void installTypedOssTarget(TypedOssTargetRole role) {
        if (trainingArtifactQualification || typedOssTarget.isPresent() || !taskBindings.isEmpty()) {
            throw new IllegalStateException(
                    "Typed OSS target cannot borrow private qualification or change a live role");
        }
        typedOssTarget = Optional.of(java.util.Objects.requireNonNull(role));
    }

    @Internal
    public void requireTypedOssTargetInventory(String workerId, String inventory) {
        typedOssTarget.ifPresent(role -> role.requireInventory(workerId, inventory));
    }

    Optional<TypedOssTargetRole> typedOssTarget() { return typedOssTarget; }

    private volatile IcebergOssGeneratedSourceQualification icebergOssGeneratedSource;

    /** Install only the independently verified original source role before admitting any task. */
    @Internal
    public synchronized void installIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification qualification) {
        if (trainingArtifactQualification || icebergOssGeneratedSource != null || !taskBindings.isEmpty()) {
            throw new IllegalStateException("Original generated source must be installed at authenticated startup");
        }
        icebergOssGeneratedSource = java.util.Objects.requireNonNull(qualification);
    }

    @Internal
    public void requireIcebergOssGeneratedSourceInventory(String workerId, String inventory) {
        if (icebergOssGeneratedSource != null) icebergOssGeneratedSource.requireInventory(workerId, inventory);
    }

    IcebergOssGeneratedSourceQualification requireIcebergOssGeneratedSource() {
        if (icebergOssGeneratedSource == null) {
            throw new SecurityException("No independently qualified original Iceberg OSS generated source");
        }
        return icebergOssGeneratedSource;
    }

    boolean trainingArtifactQualification() {
        return trainingArtifactQualification;
    }

    private static WorkerCatalogRuntime open(String coordinatorUrl, String internalAuthSecret,
            ClassLoader classLoader, Optional<Path> pluginDirectory,
            Function<ConnectorPluginInventory, Optional<PaimonIssuedTaskRuntime>> issuedPaimon,
            boolean trainingArtifactQualification, boolean ordinaryFileTransport) {
        return open(coordinatorUrl, internalAuthSecret, classLoader, pluginDirectory, issuedPaimon,
                trainingArtifactQualification, ordinaryFileTransport, Optional.empty());
    }

    private static WorkerCatalogRuntime open(String coordinatorUrl, String internalAuthSecret,
            ClassLoader classLoader, Optional<Path> pluginDirectory,
            Function<ConnectorPluginInventory, Optional<PaimonIssuedTaskRuntime>> issuedPaimon,
            boolean trainingArtifactQualification, boolean ordinaryFileTransport,
            Optional<ConfiguredPaimonRole> configuredPaimon) {
        return open(coordinatorUrl, internalAuthSecret, classLoader, pluginDirectory, issuedPaimon,
                trainingArtifactQualification, ordinaryFileTransport, configuredPaimon, Optional.empty());
    }

    private static WorkerCatalogRuntime open(String coordinatorUrl, String internalAuthSecret,
            ClassLoader classLoader, Optional<Path> pluginDirectory,
            Function<ConnectorPluginInventory, Optional<PaimonIssuedTaskRuntime>> issuedPaimon,
            boolean trainingArtifactQualification, boolean ordinaryFileTransport,
            Optional<ConfiguredPaimonRole> configuredPaimon, Optional<ConfiguredIcebergRole> configuredIceberg) {
        var client = new CatalogDeploymentClient(coordinatorUrl, internalAuthSecret);
        var secrets = SecretResolverRegistry.discover(classLoader);
        var plugins = ConnectorPluginInventory.open(classLoader, ConnectorRole.WORKER, pluginDirectory,
                ConnectorServiceContracts.INSTANCE);
        Optional<PaimonIssuedTaskRuntime> issued = Optional.empty();
        try {
            issued = issuedPaimon.apply(plugins);
            return new WorkerCatalogRuntime(client, plugins, secrets, issued, trainingArtifactQualification,
                    ordinaryFileTransport, configuredPaimon, configuredIceberg);
        } catch (RuntimeException | Error failure) {
            var admitted = issued;
            org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure,
                    () -> admitted.ifPresent(PaimonIssuedTaskRuntime::close), plugins::close);
            throw failure;
        }
    }

    /** Installed only by the existing trusted Worker composition root before admitting event tasks. */
    @Internal
    public synchronized void installRealtimeStageFactory(RealtimeStageFactory factory) {
        if (realtimeStageFactory != null || !taskBindings.isEmpty()) {
            throw new IllegalStateException("Realtime stage owner already installed or tasks already admitted");
        }
        realtimeStageFactory = java.util.Objects.requireNonNull(factory);
    }

    /** Installs the original task resources on an already enrolled Worker custody and memory owner. */
    @Internal
    public synchronized void installRealtimeEventStage(
            RealtimeEventCustodyTransport transport,
            org.pangrova.worker.file.ObjectStoreAccessorFactory stores,
            org.pangrova.worker.resource.memory.NodeMemoryPool node,
            org.pangrova.worker.resource.memory.MemoryArbitrator arbitrator) {
        installRealtimeStageFactory((request, handle, storage) ->
                WorkerRealtimeEventResources.open(request, handle, storage, transport, stores, node, arbitrator));
        realtimeStores = stores;
    }

    @FunctionalInterface
    @Internal
    public interface RealtimeStageFactory {
        RealtimeResources open(TaskRequest original, RealtimeCdcOutputHandle handle,
                org.pangrova.protocol.v2.ObjectStoreExecutionBinding storage);
    }

    @Override
    public void bindTask(String taskId, TaskRequest request) {
        requireTaskIdentity(taskId, request);
        if (configuredPaimon.isPresent() && issuedPaimon.isEmpty()) {
            throw new IllegalStateException("Original Paimon role is not initialized for task admission");
        }
        if (configuredIceberg.isPresent() && issuedIceberg.isEmpty()) {
            throw new IllegalStateException("Original Iceberg role is not initialized for task admission");
        }
        boolean cdc = request.getTaskKind() == TaskKind.TASK_KIND_CDC_INGEST;
        WriteOutputBinding output = cdc
                ? request.getCdcIngest().getWrite()
                : request.getExecutionOptions().getWrite().getOutputBinding();
        if (output.getBindingCase() == WriteOutputBinding.BindingCase.BINDING_NOT_SET) {
            throw new IllegalArgumentException(
                    "Write task requires a connector-owned output binding");
        }
        boolean nativeSink = output.hasLance() || output.hasPhysical();
        if (cdc && nativeSink) {
            throw new IllegalArgumentException("CDC write task requires a connector PageSink output binding");
        }
        CatalogExecutionBinding catalogBinding = WorkerWriteOutputs.catalog(output);
        String tenantId = request.getSecurity().getTenantId();
        if (!cdc && !nativeSink && issuedPaimon.isPresent()
                && issuedPaimon.orElseThrow().recognizes(request)) {
            bindIssuedPaimon(taskId, request, catalogBinding, tenantId, null);
            return;
        }
        if (!nativeSink && issuedIceberg.isPresent() && issuedIceberg.orElseThrow().recognizes(request)) {
            bindIssuedIceberg(taskId, request, catalogBinding, tenantId);
            return;
        }
        if (output.hasLance() && output.getLance().hasOrdinaryFile()) {
            bindOrdinaryFile(taskId, request, catalogBinding, tenantId);
            return;
        }
        if (OriginalOssBlobInputTaskLease.isOriginal(request)) {
            bindOriginalOssBlobInput(taskId, request, catalogBinding, tenantId);
            return;
        }
        // Connector instances hold locally resolved credentials. A deployment
        // shared by tenants must never share the first tenant's connector.
        CatalogEntry entry = catalogs.acquireCatalog(catalogBinding, tenantId);
        boolean bound = false;
        try {
            CatalogRuntime runtime = WorkerCatalogRegistry.awaitCatalog(entry);
            TaskConnectorSession session =
                    TaskConnectorSession.from(
                            request.getSecurity(),
                            request.getAttempt(),
                            catalogBinding.getCatalogName(),
                            request.getExecutionOptions().getSessionPropertiesMap());
            SerializedConnectorOutputHandle serialized = WorkerWriteOutputs.outputHandle(output);
            var codec = runtime.connector().getOutputHandleCodec();
            ConnectorOutputTableHandle outputHandle = decodeHandle(codec, serialized);
            if (outputHandle.requiresOriginalSdkPublication()) {
                throw new IllegalStateException("Original SDK publication requires its installed Worker role");
            }
            if (!codec
                    .writeColumnNames(outputHandle)
                    .equals(requireWriteColumns(serialized))) {
                throw new IllegalArgumentException(
                        "Output handle columns differ from pinned columns");
            }
            boolean event = outputHandle instanceof RealtimeCdcOutputHandle;
            if (event || cdc && request.getCdcIngest().hasRealtimeOutput()) {
                if (!cdc || !event || !request.getCdcIngest().hasRealtimeOutput()) {
                    throw new IllegalArgumentException("Event handle requires the original distinct CDC task binding");
                }
                var selected = (RealtimeCdcOutputHandle) outputHandle;
                RealtimeEventOutputCodec.requireOriginalHandle(request.getCdcIngest(), selected.eventAllocation());
                var target = selected.targetTable().orElseThrow();
                if (!(catalogBinding.getCatalogName() + "." + target.schema() + "." + target.table())
                        .equals(request.getCdcIngest().getRealtimeOutput().getQualifiedTarget())) {
                    throw new IllegalArgumentException("Event staging target differs from the original handle");
                }
                var factory = java.util.Objects.requireNonNull(realtimeStageFactory,
                        "Original Worker realtime staging role is not installed");
                var resources = factory.open(request, selected, runtime.storage());
                try {
                    publish(taskId, new TaskCatalogResources(() ->
                            org.pangrova.common.lifecycle.ResourceCloser.closeAll(
                                    null, resources::close, () -> catalogs.releaseCatalog(entry)),
                            null, null, resources));
                    bound = true;
                } catch (RuntimeException | Error failure) {
                    org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure, resources::close);
                    throw failure;
                }
                return;
            }
            validateNativeOutput(runtime, session, request, outputHandle);
            CatalogResources resources =
                    taskResources(runtime, session, outputHandle, serialized, nativeSink);
            publish(taskId, resources, () -> catalogs.releaseCatalog(entry));
            bound = true;
        } finally {
            if (!bound) {
                catalogs.releaseCatalog(entry);
            }
        }
    }

    private void bindOriginalOssBlobInput(String taskId, TaskRequest original,
            CatalogExecutionBinding catalog, String tenant) {
        var issued = OriginalOssBlobInputTaskLease.requireOriginal(original);
        // The installed connector instance is used only to decode its own private output handle.
        // Its ordinary local policy is not consumed or included in the Blob task.
        var entry = catalogs.acquireCatalog(catalog, tenant, true);
        boolean bound = false;
        try {
            var runtime = WorkerCatalogRegistry.awaitCatalog(entry);
            var write = original.getExecutionOptions().getWrite();
            var output = write.getOutputBinding().getLance();
            var handle = decodeOutput(runtime, output.getOutputHandle());
            var declaration = catalogs.acquirePrivateDeclaration(catalog, tenant);
            boolean retained = false;
            try {
                var actual = declaration.declaration();
                var storage = NativeStorageScopeResolver.originalOssBlobWrite(catalog, tenant,
                        output.getDatasetUri(), ProtocolChecksums.sha256(issued.toByteArray()).getDigest(),
                        org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite.OwnerRole.ORIGINAL_INPUT,
                        actual.declaration().properties(), actual.resolved());
                var lease = OriginalOssBlobInputTaskLease.bind(original, handle, storage);
                publish(taskId, new TaskCatalogResources(() -> org.pangrova.common.lifecycle.ResourceCloser.closeAll(
                        null, declaration::close, () -> catalogs.releaseCatalog(entry)), null, null, null, lease));
                retained = true;
                bound = true;
            } finally {
                if (!retained) declaration.close();
            }
        } finally {
            if (!bound) catalogs.releaseCatalog(entry);
        }
    }

    TaskRequest prepareOriginalOssBlobInput(TaskRequest original) {
        var task = taskBindings.get(original.getAttempt().getTaskId());
        if (task == null || task.originalOssBlob() == null) {
            throw new IllegalStateException("No bound original OSS Blob input task");
        }
        return task.originalOssBlob().prepare(original);
    }

    private void bindOrdinaryFile(String taskId, TaskRequest original, CatalogExecutionBinding catalog, String tenant) {
        if (!ordinaryFileTransport) throw new IllegalStateException("No enrolled ordinary-file Worker transport");
        OrdinaryFileTaskLease.requireOriginal(original);
        var entry = catalogs.acquireCatalog(catalog, tenant, true);
        boolean bound = false;
        try {
            var runtime = WorkerCatalogRegistry.awaitCatalog(entry);
            var serialized = original.getExecutionOptions().getWrite().getOutputBinding().getLance().getOutputHandle();
            var handle = decodeOutput(runtime, serialized);
            var lease = OrdinaryFileTaskLease.bind(original, handle, runtime.ordinaryFile());
            var task = new TaskCatalogResources(() -> catalogs.releaseCatalog(entry), null, lease, null);
            publish(taskId, task);
            bound = true;
        } finally {
            if (!bound) catalogs.releaseCatalog(entry);
        }
    }

    TaskRequest prepareOrdinaryFile(TaskRequest original) {
        var task = taskBindings.get(original.getAttempt().getTaskId());
        if (task == null || task.ordinaryFile() == null) throw new IllegalStateException("No bound original CREATE");
        return task.ordinaryFile().prepare(original);
    }

    private volatile Path managedInsertSpool;

    /** The registered Worker owns the local disk route, independently of any submitted task. */
    public synchronized void installManagedInsertSpool(Path directory) {
        if (!directory.isAbsolute() || managedInsertSpool != null) {
            throw new IllegalStateException("Managed INSERT requires one Worker-local spool");
        }
        managedInsertSpool = directory;
    }

    @Override
    public void bindManagedInsert(String taskId, TaskRequest request, Head head) {
        if (request.hasCdcIngest() || MaterializationTaskContract.isPrivateOutput(request)) {
            throw new SecurityException("A private or CDC write cannot borrow an ordinary INSERT");
        }
        bindManagedSink(taskId, request, head, Optional.empty());
    }

    @Override
    public void bindManagedCdc(String taskId, TaskRequest request, Head head) {
        var stream = request.getCdcIngest();
        if (request.getTaskKind() != TaskKind.TASK_KIND_CDC_INGEST || stream.hasRealtimeOutput()
                || !stream.getWrite().hasConnector() || stream.getRangesCount() != 1
                || stream.getAllowedOperationsCount() != 1 || stream.getAllowedOperations(0)
                        != org.pangrova.protocol.v2.CdcWriteOperation.CDC_WRITE_OPERATION_INSERT
                || !stream.getTenantId().equals(request.getSecurity().getTenantId())) {
            throw new SecurityException("Managed CDC requires its exact single-range append");
        }
        bindManagedSink(taskId, request, head, Optional.empty());
    }

    @Override
    public void bindMaterialization(String taskId, SubmitTaskRequest submission, Head head) {
        var marker = MaterializationReadMarker.create(submission, head);
        bindManagedSink(taskId, submission.taskRequest(), head, Optional.of(marker));
    }

    private void bindManagedSink(String taskId, TaskRequest request, Head head,
            Optional<QualifiedMaterializationRead> materialization) {
        var output = request.getTaskKind() == TaskKind.TASK_KIND_CDC_INGEST
                ? request.getCdcIngest().getWrite().getConnector()
                : request.getExecutionOptions().getWrite().getOutputBinding().getConnector();
        var catalog = output.getCatalog();
        var tenant = request.getSecurity().getTenantId();
        if (!taskId.equals(request.getAttempt().getTaskId())) {
            throw new IllegalArgumentException("Managed INSERT differs from the admitted task");
        }
        var lease = catalogs.acquirePrivateDeclaration(catalog, tenant, declaration -> {
            var raw = declaration.properties();
            if (!"iceberg".equals(declaration.provider()) || !"meta".equals(raw.get("type"))
                    || raw.containsKey("catalog-impl")) {
                throw new SecurityException("Managed INSERT requires an explicit Meta Iceberg catalog");
            }
            var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(head.tableLocation());
            if (head.metadata().provider() != provider) {
                throw new SecurityException("Managed write metadata differs from its original provider");
            }
            if (provider == org.pangrova.common.enums.StorageType.S3) {
                org.pangrova.protocol.catalog.CatalogStorageRoutingContract.requireS3Routing(raw);
            } else {
                if (request.hasCdcIngest() || materialization.isPresent()) {
                    throw new SecurityException("Private and CDC write storage requires its own qualification");
                }
                org.pangrova.protocol.catalog.CatalogStorageRoutingContract.ordinaryOssWriteOptions(raw);
            }
            org.pangrova.common.file.StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT),
                    raw.get("warehouse"), head.tableLocation());
        });
        try {
            var deployment = lease.declaration();
            if (!(deployment.factory() instanceof ManagedInsertFactory factory)) {
                throw new IllegalStateException("Managed INSERT requires the selected connector capability");
            }
            var session = TaskConnectorSession.from(request.getSecurity(), request.getAttempt(),
                    catalog.getCatalogName(), request.getExecutionOptions().getSessionPropertiesMap());
            var codec = factory.managedOutputCodec();
            var handle = decodeHandle(codec, output.getOutputHandle());
            var columns = requireWriteColumns(output.getOutputHandle());
            if (!codec.writeColumnNames(handle).equals(columns)) {
                throw new IllegalArgumentException("Managed INSERT changed its output columns");
            }
            var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request);
            var grant = request.getResourceGrant();
            var source = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                    catalog.getCatalogName(), catalog.getCatalogIncarnationId(), catalog.getCatalogRevision());
            var digest = java.util.HexFormat.of().formatHex(
                    output.getOutputHandle().getPayloadChecksum().getDigest().toByteArray());
            long spill = grant.getSpillBytes();
            Path drafts = managedInsertSpool;
            byte[] ordinaryIdentityRoster=new byte[0];
            if (configuredIceberg.isPresent()) {
                var role = configuredIceberg.orElseThrow().role();
                if (!role.qualification().supports(catalog, tenant)) {
                    throw new SecurityException("Original Iceberg deployment is not qualified for this Worker");
                }
                var table = handle.targetTable().orElseThrow();
                var identity = handle.tableIdentity().orElseThrow();
                var allocation = new org.pangrova.protocol.catalog.IcebergIssuedWrite(seal, source,
                        tenant, table.schema(), table.table(), java.util.UUID.fromString(identity.formatTableUuid()),
                        handle.writeBaseSnapshotId().orElseThrow(), head.metadata().provider(),
                        new org.pangrova.protocol.catalog.CatalogObjectMembership.Scope(
                                head.metadata().scopeSha256(), head.tableLocation()), digest);
                var runtime=issuedIceberg.orElseThrow();
                if(!request.hasCdcIngest() && materialization.isEmpty()) {
                    var partitions=runtime.managedIdentityAppend(request);
                    if(partitions.isPresent()) {
                        allocation=allocation.withIdentityPartitions(partitions.orElseThrow());
                        ordinaryIdentityRoster=partitions.orElseThrow().encode();
                    }
                }
                runtime.requireManagedParent(allocation, head);
                spill = Math.min(spill, role.spoolLimit());
                drafts = role.drafts();
            }
            var issuance = new ManagedInsertFactory.Issuance(seal.toByteArray(), source, tenant, digest,
                    spill, grant.getObjectStoreReadBytes(), grant.getObjectStoreWriteBytes(),
                    java.util.Objects.requireNonNull(drafts, "Worker INSERT spool unavailable"),ordinaryIdentityRoster);
            var metadata = new ManagedInsertFactory.Metadata(head.tableLocation(), head.metadataLocation(),
                    head.formatVersion(), head.metadata(), head.metadataSha256(), issuance);
            var sink = factory.bindManagedInsert(deployment.resolved(), metadata, session,
                    handle, request.getDeadlineEpochMs());
            try {
                publish(taskId, new CatalogResources(sink, session, handle, columns, materialization),
                        () -> org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, sink::close, lease::close));
            } catch (RuntimeException | Error failure) {
                org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, sink);
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, lease);
            throw failure;
        }
    }

    private void bindIssuedIceberg(String taskId, TaskRequest request, CatalogExecutionBinding catalog, String tenant) {
        if (!configuredIceberg.orElseThrow().role().qualification().supports(catalog, tenant)) {
            throw new IllegalArgumentException("Iceberg issued task is outside its accepted catalog and tenant");
        }
        var lease = catalogs.acquirePrivateDeclaration(catalog, tenant);
        boolean bound = false;
        try {
            var session = TaskConnectorSession.from(request.getSecurity(), request.getAttempt(),
                    catalog.getCatalogName(), request.getExecutionOptions().getSessionPropertiesMap());
            var resources = issuedIceberg.orElseThrow().resources(request, lease.declaration(), session);
            publish(taskId, resources, lease::close);
            bound = true;
        } finally {
            if (!bound) lease.close();
        }
    }

    /** Check the actual Worker before registration, independently of the offline release inventory. */
    public void requireSdkWriteInventory(String inventory) {
        configuredIceberg.ifPresent(configured -> configured.role().qualification().requireInventory(inventory));
        configuredPaimon.ifPresent(configured -> configured.role().qualification().requireInventory(inventory));
    }

    @Override
    public void bindPaimonInsert(String taskId, TaskRequest request, PaimonWriteTaskContract.Target target) {
        requireTaskIdentity(taskId, request);
        if (configuredPaimon.isEmpty() || issuedPaimon.isEmpty()
                || !issuedPaimon.orElseThrow().recognizes(request)) {
            throw new IllegalStateException("Initial Paimon INSERT requires a registered original SDK role");
        }
        var catalog = request.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
        bindIssuedPaimon(taskId, request, catalog, request.getSecurity().getTenantId(),
                java.util.Objects.requireNonNull(target));
    }

    private void bindIssuedPaimon(String taskId, TaskRequest request, CatalogExecutionBinding catalog, String tenant,
            PaimonWriteTaskContract.Target target) {
        if (configuredPaimon.isPresent()
                && !configuredPaimon.orElseThrow().role().qualification().supports(catalog, tenant)) {
            throw new IllegalArgumentException("Paimon issued task is outside its accepted catalog and tenant");
        }
        var privateSource = configuredPaimon.flatMap(configured -> configured.role().privateSource())
                .filter(input -> input.binding().equals(catalog));
        var lease = privateSource.isPresent()
                ? catalogs.acquirePrivatePaimon(privateSource.orElseThrow(), configuredPaimon.orElseThrow().role().qualification(),
                        request, target, declaration -> issuedPaimon.orElseThrow().requirePrivateOriginal(request, declaration, target))
                : catalogs.acquirePrivateDeclaration(catalog, tenant);
        boolean bound = false;
        try {
            var session = TaskConnectorSession.from(request.getSecurity(), request.getAttempt(),
                    catalog.getCatalogName(), request.getExecutionOptions().getSessionPropertiesMap());
            var holder=issuedPaimon.orElseThrow();
            boolean fixedOss=target!=null && org.pangrova.protocol.catalog.PaimonMutationTaskContract.candidate(request)
                    && org.pangrova.protocol.catalog.PaimonOssLogicalReadContract.containsCandidate(request);
            if (fixedOss) {
                if(privateSource.isPresent() || configuredPaimon.isEmpty()) throw new SecurityException("Private first writer cannot lend a fixed-key source");
                // Independently reopen the real SDK allocation and elected Worker before admitting its Native input.
                holder.requirePrivateOriginal(request,lease.declaration().declaration(),target);
            }
            var resources = holder.resources(request, lease.declaration(), session, target);
            if (fixedOss) {
                var original=org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request);
                publish(taskId,new TaskCatalogResources(lease::close,resources,null,null,null,original));
            } else publish(taskId, resources, lease::close);
            bound = true;
        } finally {
            if (!bound) lease.close();
        }
    }

    void requireOriginalFixedOssWriter(TaskRequest request) {
        var active=taskBindings.get(request.getAttempt().getTaskId());
        if(active==null || active.originalFixedOssWriter()==null || !active.originalFixedOssWriter().equals(
                org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request))) {
            throw new SecurityException("Original fixed-PK SDK writer is not active on this Worker");
        }
    }

    private void publish(String taskId, CatalogResources resources, Runnable release) {
        publish(taskId, new TaskCatalogResources(release, resources, null, null));
    }

    private void publish(String taskId, TaskCatalogResources task) {
        catalogs.publish(() -> {
            if (taskBindings.putIfAbsent(taskId, task) != null) {
                throw new IllegalStateException("Task connector binding already exists: " + taskId);
            }
        });
    }

    private static void validateNativeOutput(
            CatalogRuntime runtime,
            TaskConnectorSession session,
            TaskRequest request,
            ConnectorOutputTableHandle handle) {
        var binding = request.getExecutionOptions().getWrite().getOutputBinding();
        if (binding.hasLance() || binding.hasPhysical()) {
            NativeOutputAllocationValidation.validateTask(request, handle);
        }
        if (binding.hasPhysical()) {
            runtime.connector()
                    .getNativePhysicalWriteProvider()
                    .orElseThrow(
                            () ->
                                    new IllegalArgumentException(
                                            "Connector has no Native physical write metadata provider"))
                    .validateAllocation(
                            session, handle, handle.nativePhysicalWriteAllocation().orElseThrow());
        }
    }

    private static CatalogResources taskResources(
            CatalogRuntime runtime,
            TaskConnectorSession session,
            ConnectorOutputTableHandle handle,
            SerializedConnectorOutputHandle serialized,
            boolean nativeSink) {
        if (nativeSink) {
            return null;
        }
        return new CatalogResources(
                runtime.connector().getPageSinkProvider(),
                session,
                handle,
                requireWriteColumns(serialized));
    }

    @Override
    public CatalogResources resolve(String taskId) {
        TaskCatalogResources binding = taskBindings.get(taskId);
        if (binding == null) {
            throw new IllegalStateException("Task connector binding not found: " + taskId);
        }
        if (binding.resources() == null) {
            throw new IllegalStateException(
                    "Native dataset task cannot resolve a connector PageSink");
        }
        return binding.resources();
    }

    @Override
    public Optional<RealtimeResources> realtimeResources(String taskId) {
        var binding = taskBindings.get(taskId);
        if (binding == null) throw new IllegalStateException("Task connector binding not found: " + taskId);
        return Optional.ofNullable(binding.realtime());
    }

    @Override
    public void releaseTask(String taskId) {
        TaskCatalogResources binding = taskBindings.remove(taskId);
        if (binding != null) {
            binding.release().run();
        }
    }

    @Override
    public void close() {
        // A failed drain remains retryable. Active leases still need their plugin classes.
        catalogs.close();
        if (realtimeStores != null) realtimeStores.close();
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null,
                () -> issuedPaimon.ifPresent(PaimonIssuedTaskRuntime::close),
                () -> issuedIceberg.ifPresent(IcebergIssuedTaskRuntime::close), plugins::close);
    }

    /** Compose only an explicitly qualified host's stage factory; ordinary discovery never grants write access. */
    @Internal
    public <A, S extends org.pangrova.protocol.maintenance.CompactionCatalogFormat<A>>
            CatalogCompactionResources<A, S> compactionResources(Class<S> service,
                    java.util.function.BiFunction<org.pangrova.connector.api.metadata.SourceCatalogDeclaration,
                            String, A> authorities, Path drafts, long fileLimit, long spoolLimit) {
        return new CatalogCompactionResources<>(catalogs, plugins, service, authorities, drafts, fileLimit, spoolLimit);
    }

    /** Constructs an independently authorized original planning route without enabling it by default. */
    @Internal
    public CatalogLanceRecordedPlanningOwner lanceRecordedPlanningOwner(
            org.pangrova.worker.resource.memory.NodeMemoryPool memory,
            org.pangrova.worker.resource.memory.MemoryArbitrator arbitrator,
            org.pangrova.worker.task.admission.LanceMaintenanceTaskPort tasks,
            CatalogLanceRecordedPlanningOwner.OriginalResolver resolver) {
        return new CatalogLanceRecordedPlanningOwner(new CatalogLancePlanningResources(catalogs, plugins),
                memory, arbitrator, tasks, resolver);
    }

    /** The indexed producer gets only the dedicated volume installed with its signed release. */
    @Internal
    public CatalogLanceFinalizationOwner lanceFinalizationOwner(
            org.pangrova.worker.resource.memory.NodeMemoryPool memory,
            org.pangrova.worker.resource.memory.MemoryArbitrator arbitrator, String workerId,
            org.pangrova.worker.task.admission.LanceMaintenanceTaskPort tasks,
            CatalogLanceFinalizationOwner.OriginalResolver resolver,
            Optional<LanceFinalizationSpillSettings> indexedSpill) {
        var spill = indexedSpill.map(settings -> {
            try {
                return new LanceFinalizationSpill(settings.directory(), settings.capacityBytes());
            } catch (java.io.IOException failure) {
                throw new java.io.UncheckedIOException("Cannot open the original indexed finalizer volume", failure);
            }
        });
        return new CatalogLanceFinalizationOwner(new CatalogLanceFinalizationResources(catalogs, plugins),
                memory, arbitrator, workerId, tasks, resolver, spill);
    }

    /** Resolves the Worker-local provider for the authenticated Coordinator's fixed source. */
    @Internal
    public LanceFinalizationTaskClient.LocalCatalog lanceFinalizationLocalCatalog(
            org.pangrova.worker.file.ObjectStoreAccessorFactory accessors) {
        java.util.Objects.requireNonNull(accessors);
        return (certificate, expected) -> {
            var request = expected.request();
            java.util.function.Consumer<org.pangrova.connector.api.metadata.SourceCatalogDeclaration> verify = raw -> {
                if (!request.matchesDeployment(raw)) {
                    throw new IllegalStateException("Original Lance Worker catalog declaration changed");
                }
            };
            long deadline = expected.role().assignment().deadlineEpochMs();
            Runnable current = () -> {
                if (System.currentTimeMillis() >= deadline) {
                    throw new IllegalStateException("Original Lance Worker role expired");
                }
                verify.accept(catalogs.inspectDeclaration(request.catalog(), request.tenant()));
            };
            current.run();
            try (var lease = catalogs.acquirePrivateDeclaration(request.catalog(), request.tenant(), verify)) {
                var exposed = lease.declaration();
                var source = expected.source();
                var storage = NativeStorageScopeResolver.ordinaryMaintenance(request.catalog(), request.tenant(),
                        source.datasetUri(), exposed);
                var accepted = org.pangrova.protocol.source.SourceSnapshotCodec.encode(source, request.catalog());
                var location = WorkerStorageRevisionScope.ordinaryMaintenanceLocation(accepted, storage);
                var accessor = accessors.accessor(location.profile());
                current.run();
                return LanceFinalizationTaskClient.OriginalSource.from(accessor, location, current);
            }
        };
    }

    public int cachedCatalogRevisionCount() {
        return catalogs.size();
    }

    /** Resolves and stages the exact table revision in the trusted tenant-local catalog. */
    public List<String> stageRecluster(org.pangrova.protocol.rest.maintenance.ReclusterStageRequest work)
            throws com.google.protobuf.InvalidProtocolBufferException {
        java.util.Objects.requireNonNull(work.runId(), "runId");
        java.util.Objects.requireNonNull(work.attemptId(), "attemptId");
        long now = System.currentTimeMillis();
        long deadline = Math.min(work.deadlineEpochMs(),
                now + org.pangrova.protocol.rest.maintenance.ReclusterStageRequest.TIMEOUT_MS);
        if (deadline <= now) {
            throw new IllegalArgumentException("Expired RECLUSTER staging deadline");
        }
        var catalog = CatalogExecutionBinding.parseFrom(java.util.Base64.getDecoder().decode(work.catalogBinding()));
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder()
                .setQueryOrJobId(work.runId().toString()).setTaskId(work.attemptId().toString()).build();
        var session = new TaskConnectorSession(work.tenant(), work.principal(), java.util.Set.of(), attempt,
                catalog.getCatalogName(), java.util.Map.of());
        var name = new org.pangrova.connector.api.metadata.table.SchemaTableName(work.schema(), work.table());
        var entry = catalogs.acquireCatalog(catalog, work.tenant());
        try {
            var metadata = WorkerCatalogRegistry.awaitCatalog(entry).connector().getMetadata(session);
            var table = metadata.getTableHandle(session, name);
            if (table == null) {
                throw new IllegalArgumentException("RECLUSTER table is no longer available");
            }
            return metadata.clusteringMaintenance(session, table).orElseThrow(
                    () -> new UnsupportedOperationException("Connector does not stage RECLUSTER"))
                    .stage(work.revision(), work.attemptId(), () -> {
                        if (Thread.currentThread().isInterrupted()
                                || System.currentTimeMillis() >= deadline) {
                            throw new IllegalStateException("RECLUSTER staging deadline exceeded");
                        }
                    });
        } finally {
            catalogs.releaseCatalog(entry);
        }
    }

    /** Authenticates a schema-only command against the installed deployment and retains it until JNI returns. */
    public CatalogControlLease leaseSchema(CatalogExecutionBinding binding, SecurityContext security) {
        if (security.getTenantId().isBlank() || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Native schema control requires tenant and principal");
        }
        return catalogs.leaseSchema(binding, security.getTenantId());
    }

    /** Resolve the issued scalar request after the original control and signed Worker role were checked. */
    @Internal
    public CatalogControlLease leaseScalarIndex(
            org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest request) {
        var source = request.getAcceptedSource();
        var security = request.getSecurity();
        String tenant = security.getTenantId();
        if (tenant.isBlank() || security.getPrincipal().isBlank() || !tenant.equals(source.getTenantId())
                || !source.hasCatalog() || !source.getCatalog().equals(request.getCatalog())
                || source.getExactRevisionScopeSha256().size() != 32) {
            throw new IllegalArgumentException("Scalar index requires its exact original tenant and deployment");
        }
        var lease = catalogs.acquirePrivateDeclaration(request.getCatalog(), tenant);
        try {
            var storage = NativeStorageScopeResolver.ordinaryMaintenance(request.getCatalog(), tenant,
                    source.getDatasetUri(), lease.declaration());
            WorkerStorageRevisionScope.ordinaryMaintenanceLocation(source, storage);
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    /** Leases an exact tenant deployment for metadata control, without acquiring a PageSink. */
    public CatalogControlLease leaseControl(
            CatalogExecutionBinding binding,
            org.pangrova.protocol.v2.SecurityContext security,
            java.util.Optional<org.pangrova.protocol.v2.WriteOutputBinding> output) {
        output.ifPresent(value -> {
            if (!WorkerWriteOutputs.catalog(value).equals(binding)) {
                throw new IllegalArgumentException("Output belongs to a different catalog deployment");
            }
        });
        String tenant = security.getTenantId();
        if (tenant.isBlank() || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException(
                    "Native dataset control requires tenant and principal");
        }
        CatalogEntry entry = catalogs.acquireCatalog(binding, tenant);
        boolean leased = false;
        try {
            CatalogRuntime runtime = WorkerCatalogRegistry.awaitCatalog(entry);
            output.ifPresent(value -> validateControlOutput(runtime, value));
            CatalogControlLease lease =
                    new CatalogControlLease(() -> catalogs.releaseCatalog(entry), runtime.storage());
            leased = true;
            return lease;
        } finally {
            if (!leased) {
                catalogs.releaseCatalog(entry);
            }
        }
    }

    /**
     * Separate lease for the metadata publisher. The invocation and winner set are looked up by the
     * original publication authority; they must never be decoded from the incoming control request.
     */
    @Internal
    public CatalogControlLease leaseConfirmedOrdinaryPublication(java.net.URI registeredLocalEndpoint,
            org.pangrova.connector.api.metadata.SourcePrepareInvocation issued,
            org.pangrova.protocol.catalog.LanceOrdinaryPublication confirmed,
            org.pangrova.protocol.v2.PrepareDistributedWriteRequest request) {
        if (!ordinaryFileTransport) throw new IllegalStateException("No enrolled ordinary publication transport");
        return OrdinaryPublicationLease.acquire(catalogs, registeredLocalEndpoint, issued, confirmed, request);
    }

    /**
     * Internal role after the original registered realtime initialization proof exchange.
     * Only the exact original v1 provider scope is materialized; no PageSink or ordinary control is installed.
     */
    @Internal
    public CatalogControlLease leaseConfirmedRealtimeInitialization(
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef accepted,
            org.pangrova.protocol.v2.SecurityContext security) {
        if (!ordinaryFileTransport || !accepted.hasCatalog() || accepted.getVersion() != 1
                || !accepted.getTenantId().equals(security.getTenantId())
                || security.getPrincipal().isBlank() || accepted.getExactRevisionScopeSha256().size() != 32) {
            throw new IllegalArgumentException("Realtime initialization requires its original exact empty CREATE");
        }
        var binding = accepted.getCatalog();
        var tenant = security.getTenantId();
        var entry = catalogs.acquireCatalog(binding, tenant, true);
        boolean leased = false;
        try {
            var runtime = WorkerCatalogRegistry.awaitCatalog(entry);
            var storage = runtime.ordinaryFile().apply(accepted.getDatasetUri());
            if (!WorkerStorageRevisionScope.ordinaryScope(accepted.getDatasetUri(), storage)
                    .equals(accepted.getExactRevisionScopeSha256())) {
                throw new SecurityException("Realtime initialization differs from its original provider scope");
            }
            NativeStorageScopeResolver.requireLocation(storage,
                    accepted.getDatasetUri() + "/" + accepted.getManifestRelativePath());
            var lease = new CatalogControlLease(() -> catalogs.releaseCatalog(entry), storage);
            leased = true;
            return lease;
        } finally {
            if (!leased) catalogs.releaseCatalog(entry);
        }
    }

    /**
     * Private read-only declaration lease after the enrolled original Blob control verifies its
     * current admitted owner and exact accepted selection. It never opens a writer or PageSink.
     */
    @Internal
    public CatalogControlLease leaseQualifiedOssBlobRead(
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef accepted, SecurityContext security,
            com.google.protobuf.ByteString originalRequestSha256) {
        if (!accepted.hasCatalog() || !accepted.getDatasetUri().startsWith("oss://")
                || !accepted.getTenantId().equals(security.getTenantId()) || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Original accepted OSS Blob read authority is incomplete");
        }
        var lease = catalogs.acquirePrivateDeclaration(accepted.getCatalog(), security.getTenantId());
        try {
            var declaration = lease.declaration();
            var storage = NativeStorageScopeResolver.originalOssBlobRead(accepted.getCatalog(),
                    security.getTenantId(), accepted.getDatasetUri(), accepted.getExactRevisionScopeSha256(),
                    originalRequestSha256, declaration.declaration().properties(), declaration.resolved());
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    CatalogControlLease leaseManagedOssRead(TaskRequest original) {
        return ManagedOssParquetRead.acquire(original, catalogs);
    }

    CatalogControlLease leaseExternalOssRead(org.pangrova.protocol.v2.TaskRequest original,
            org.pangrova.protocol.v2.DataSplit selected, Runnable requireOriginalOwner) {
        return leaseExternalOssRead(original, selected, requireOriginalOwner, () -> requireOriginalOwner);
    }

    /** Select a fresh read authority after the exact catalog route, immediately before secret resolution. */
    CatalogControlLease leaseExternalOssRead(org.pangrova.protocol.v2.TaskRequest original,
            org.pangrova.protocol.v2.DataSplit selected, Runnable requireOriginalOwner,
            java.util.function.Supplier<Runnable> selectRead) {
        return catalogs.leaseExternalOssRead(original, selected, requireOriginalOwner, selectRead);
    }

    /** Lease the original catalog for a public retained result after its read owner confirms admission. */
    @Internal
    public CatalogControlLease leaseQualifiedRetainedOssBlobResult(
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef accepted, SecurityContext security,
            org.pangrova.protocol.v2.QualifiedLanceRetainedBlobResult proof, String enrolledWorkerId) {
        if (!accepted.hasCatalog() || !accepted.getDatasetUri().startsWith("oss://")
                || !accepted.getTenantId().equals(security.getTenantId()) || security.getPrincipal().isBlank()
                || !accepted.getExactRevisionScopeSha256().equals(proof.getExactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Original retained OSS Blob result differs from its accepted scope");
        }
        var lease = catalogs.acquirePrivateDeclaration(accepted.getCatalog(), security.getTenantId());
        try {
            var declaration = lease.declaration();
            var storage = NativeStorageScopeResolver.retainedOssBlobResult(accepted.getCatalog(),
                    security.getTenantId(), accepted.getDatasetUri(), proof, enrolledWorkerId,
                    declaration.declaration().properties(), declaration.resolved());
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    /** Private read-only lease; the independently qualified control supplies the original admission digest. */
    @Internal
    public CatalogControlLease leaseQualifiedOssSelectedMetadata(
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef accepted, SecurityContext security,
            com.google.protobuf.ByteString metadataRequestSha256) {
        return leaseQualifiedOssSelected(accepted, security, metadataRequestSha256, true);
    }

    CatalogControlLease leaseQualifiedOssSelectedTask(
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef accepted, SecurityContext security,
            com.google.protobuf.ByteString taskSha256) {
        return leaseQualifiedOssSelected(accepted, security, taskSha256, false);
    }

    /** Separate OSS read-only route for the independently signed scalar planner and task. */
    @Internal
    public CatalogControlLease leaseQualifiedOssScalar(
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef accepted, SecurityContext security,
            org.pangrova.protocol.v2.QualifiedLanceScalarRead proof) {
        if (!accepted.hasCatalog() || !accepted.getDatasetUri().startsWith("oss://")
                || !accepted.getTenantId().equals(security.getTenantId()) || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Original OSS scalar read differs from its accepted principal");
        }
        var lease = catalogs.acquirePrivateDeclaration(accepted.getCatalog(), security.getTenantId());
        boolean transferred = false;
        try {
            var declaration = lease.declaration();
            var storage = NativeStorageScopeResolver.originalOssScalarRead(accepted, proof,
                    declaration.declaration().properties(), declaration.resolved());
            var result = new CatalogControlLease(lease::close, storage);
            transferred = true;
            return result;
        } finally {
            if (!transferred) lease.close();
        }
    }

    private CatalogControlLease leaseQualifiedOssSelected(
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef accepted, SecurityContext security,
            com.google.protobuf.ByteString admissionSha256, boolean metadataRequest) {
        if (!accepted.hasCatalog() || !accepted.getDatasetUri().startsWith("oss://")
                || !accepted.getTenantId().equals(security.getTenantId()) || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Original accepted OSS selected read authority is incomplete");
        }
        var lease = catalogs.acquirePrivateDeclaration(accepted.getCatalog(), security.getTenantId());
        try {
            var declaration = lease.declaration();
            var storage = NativeStorageScopeResolver.originalOssSelectedRead(accepted.getCatalog(),
                    security.getTenantId(), accepted.getDatasetUri(), accepted.getExactRevisionScopeSha256(),
                    admissionSha256, metadataRequest, declaration.declaration().properties(), declaration.resolved());
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    /** Original private Blob lifecycle projection after the existing Worker control verifies its owner. */
    @Internal
    public CatalogControlLease leaseOriginalOssBlobStage(
            org.pangrova.protocol.v2.LanceBlobStageControlRequest stage,
            org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite.OwnerRole role,
            com.google.protobuf.ByteString ownerSha256) {
        if (!stage.getDatasetUri().startsWith("oss://") || !stage.hasCatalog() || !stage.hasSecurity()
                || stage.getSecurity().getTenantId().isBlank() || stage.getSecurity().getPrincipal().isBlank()
                || stage.getExactRevisionScopeSha256().size() != 32
                || role == org.pangrova.protocol.v2.QualifiedLanceOssBlobWrite.OwnerRole.ORIGINAL_INPUT) {
            throw new IllegalArgumentException("Original OSS Blob stage requires its private original owner");
        }
        requireOriginalOssBlobStageParent(stage);
        var lease = catalogs.acquirePrivateDeclaration(stage.getCatalog(), stage.getSecurity().getTenantId());
        try {
            var actual = lease.declaration();
            var storage = NativeStorageScopeResolver.originalOssBlobWrite(stage.getCatalog(),
                    stage.getSecurity().getTenantId(), stage.getDatasetUri(), ownerSha256, role,
                    actual.declaration().properties(), actual.resolved());
            if (!MessageDigest.isEqual(stage.getExactRevisionScopeSha256().toByteArray(),
                    storage.getQualifiedLanceOssBlobWrite().getScopeSha256().toByteArray())) {
                throw new IllegalArgumentException("Original OSS Blob stage differs from its authorized target scope");
            }
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    /** Preserve the original parent verification before the same private provider declaration is acquired. */
    static void requireOriginalOssBlobStageParent(org.pangrova.protocol.v2.LanceBlobStageControlRequest stage) {
        if (stage.getClosureProfileValue() == 2) {
            if (stage.hasInput()) {
                org.pangrova.protocol.catalog.LanceBlobStageControlCodec.requireRequest(
                        org.pangrova.protocol.v2.RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                        stage);
            }
            return;
        }
        if (stage.getClosureProfileValue() != 0) {
            throw new IllegalArgumentException("Unknown original OSS Blob closure profile");
        }
        if (stage.getInput().hasAppendBase()) {
            var parent = org.pangrova.protocol.catalog.LanceBlobAppendParent.decode(stage.getInput().getAppendBase(),
                    stage.getCatalog(), stage.getDatasetUri(),
                    java.util.HexFormat.of().formatHex(stage.getExactRevisionScopeSha256().toByteArray()));
            if (!parent.snapshot().tenant().equals(stage.getSecurity().getTenantId())) {
                throw new IllegalArgumentException("Original OSS Blob stage differs from its accepted parent");
            }
            if (stage.getInput().getAllocation().hasRetainedMedia()) {
                org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalStageInput(stage.getInput(),
                        stage.getCatalog(), stage.getExecutionId(), parent);
            }
        } else if (stage.getInput().getAllocation().hasRetainedMedia()) {
            throw new IllegalArgumentException("Original retained OSS media requires its exact APPEND parent");
        }
    }

    /** Resolve only the original route already admitted by the independently installed index writer. */
    CatalogControlLease leaseNativeIndexOutput(ArtifactStorageAuthority authority, SecurityContext security) {
        return leaseVersionedArtifactOutput(authority, security);
    }

    /** Resolve only the route authorized by the independently installed generated value writer. */
    CatalogControlLease leaseGeneratedValueOutput(ArtifactStorageAuthority authority, SecurityContext security) {
        return leaseVersionedArtifactOutput(authority, security);
    }

    private CatalogControlLease leaseVersionedArtifactOutput(ArtifactStorageAuthority authority,
            SecurityContext security) {
        var tenant = security.getTenantId();
        var provider = ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority)
                .orElseThrow(() -> new IllegalArgumentException("Artifact output needs its versioned object store"));
        if (tenant.isBlank() || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Artifact output requires the original authenticated tenant");
        }
        var lease = catalogs.acquirePrivateDeclaration(authority.getCatalog(), tenant);
        try {
            var resolved = lease.declaration().resolved();
            var storage = provider == org.pangrova.common.enums.StorageType.OSS
                    ? NativeStorageScopeResolver.createOssCandidate(authority.getCatalog(), tenant, resolved)
                    : NativeStorageScopeResolver.create(authority.getCatalog(), tenant, resolved);
            WorkerStorageRevisionScope.requireVersionedArtifactOutput(tenant, authority, storage);
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    CatalogControlLease leaseManagedIceberg(org.pangrova.protocol.v2.DataSplit split, String tenant) {
        var binding = split.getCatalog();
        var lease = catalogs.acquirePrivateDeclaration(binding, tenant, declaration -> {
            var raw = declaration.properties();
            if (!"iceberg".equals(declaration.provider()) || !"meta".equals(raw.get("type"))
                    || raw.containsKey("catalog-impl")) {
                throw new SecurityException("Managed read requires an explicit Meta Iceberg catalog");
            }
            org.pangrova.protocol.catalog.CatalogStorageRoutingContract.requireS3Routing(raw);
            org.pangrova.common.file.StorageObjectScope.directory(
                    "s3", raw.get("warehouse"), split.getIcebergExactTableRoot());
        });
        try {
            var storage = NativeStorageScopeResolver.create(binding, tenant, lease.declaration().resolved());
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    /** Materialized local output and range reads borrow only the original catalog's artifact warehouse. */
    CatalogControlLease leaseLocalArtifact(ArtifactStorageAuthority authority, SecurityContext security) {
        ArtifactStorageAuthorityContract.validate(authority);
        if (authority.getRequireS3Version() || security.getTenantId().isBlank() || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Local artifact requires tenant, principal and a local generation root");
        }
        var lease = catalogs.acquirePrivateDeclaration(authority.getCatalog(), security.getTenantId());
        try {
            var storage = NativeStorageScopeResolver.create(authority.getCatalog(), security.getTenantId(),
                    lease.declaration().resolved());
            NativeStorageScopeResolver.requireLocation(storage, authority.getRootUri());
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    /** Artifact-only lease, not an ordinary source, connector write or storage capability grant. */
    CatalogControlLease leaseQualifiedTrainingArtifact(ArtifactStorageAuthority authority, SecurityContext security) {
        if ((!trainingArtifactQualification && typedOssTarget.isEmpty())
                || !ArtifactStorageAuthorityContract.isOssCandidate(authority)
                || security.getTenantId().isBlank() || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Private materialized artifact qualification is not installed");
        }
        ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(authority);
        var lease = catalogs.acquirePrivateDeclaration(authority.getCatalog(), security.getTenantId());
        try {
            var storage = NativeStorageScopeResolver.createOssCandidate(
                    authority.getCatalog(), security.getTenantId(), lease.declaration().resolved());
            NativeStorageScopeResolver.requireLocation(storage, authority.getRootUri());
            WorkerStorageRevisionScope.requireQualifiedTrainingArtifact(authority, storage);
            return new CatalogControlLease(lease::close, storage);
        } catch (RuntimeException | Error failure) {
            lease.close();
            throw failure;
        }
    }

    private static void validateControlOutput(
            CatalogRuntime runtime, org.pangrova.protocol.v2.WriteOutputBinding binding) {
        if (!binding.hasLance() && !binding.hasPhysical()) {
            throw new IllegalArgumentException("Publication requires a Native output binding");
        }
        var handle = decodeOutput(runtime, WorkerWriteOutputs.outputHandle(binding));
        if (binding.hasPhysical()) {
            NativeOutputAllocationValidation.validate(binding.getPhysical(), handle);
        } else {
            NativeOutputAllocationValidation.validate(binding.getLance(), handle);
        }
    }

    static ConnectorOutputTableHandle decodeOutput(CatalogRuntime runtime, SerializedConnectorOutputHandle serialized) {
        var codec = runtime.connector().getOutputHandleCodec();
        var handle = decodeHandle(codec, serialized);
        if (!codec.writeColumnNames(handle).equals(requireWriteColumns(serialized))) {
            throw new IllegalArgumentException("Output handle columns differ from pinned columns");
        }
        return handle;
    }

    private static ConnectorOutputTableHandle decodeHandle(
            ConnectorOutputHandleCodec codec, SerializedConnectorOutputHandle serialized) {
        if (!codec.typeUrl().equals(serialized.getTypeUrl())
                || !codec.supportsDecodeVersion(serialized.getCodecVersion())
                || !checksumMatches(serialized)) {
            throw new IllegalArgumentException("Connector output handle envelope mismatch");
        }
        return codec.deserialize(
                serialized.getCodecVersion(), serialized.getPayload().toByteArray());
    }

    private static boolean checksumMatches(SerializedConnectorOutputHandle serialized) {
        var checksum = serialized.getPayloadChecksum();
        return checksum.getAlgorithm()
                        == org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256
                && checksum.getDigest().size() == 32
                && MessageDigest.isEqual(
                        checksum.getDigest().toByteArray(),
                        ProtocolChecksums.sha256(serialized.getPayload().toByteArray())
                                .getDigest()
                                .toByteArray());
    }

    private static List<String> requireWriteColumns(SerializedConnectorOutputHandle handle) {
        List<String> names = List.copyOf(handle.getWriteColumnNamesList());
        if (names.isEmpty()
                || names.stream().anyMatch(name -> name == null || name.isBlank())
                || names.stream().distinct().count() != names.size()) {
            throw new IllegalArgumentException(
                    "Connector output handle requires unique write columns");
        }
        return names;
    }

    private static void requireTaskIdentity(String taskId, TaskRequest request) {
        if (taskId == null
                || taskId.isBlank()
                || !taskId.equals(request.getAttempt().getTaskId())
                || request.getAttempt().getQueryOrJobId().isBlank()
                || request.getSecurity().getTenantId().isBlank()
                || request.getSecurity().getPrincipal().isBlank()) {
            throw new IllegalArgumentException(
                    "Connector write requires exact task and security identity");
        }
    }

    private record TaskCatalogResources(Runnable release, CatalogResources resources,
            OrdinaryFileTaskLease ordinaryFile, RealtimeResources realtime,
            OriginalOssBlobInputTaskLease originalOssBlob,org.pangrova.protocol.v2.TaskAdmissionSealRequest originalFixedOssWriter) {
        TaskCatalogResources(Runnable release,CatalogResources resources,OrdinaryFileTaskLease ordinaryFile,
                RealtimeResources realtime,OriginalOssBlobInputTaskLease originalOssBlob) {
            this(release,resources,ordinaryFile,realtime,originalOssBlob,null);
        }
        TaskCatalogResources(Runnable release, CatalogResources resources,
                OrdinaryFileTaskLease ordinaryFile, RealtimeResources realtime) {
            this(release, resources, ordinaryFile, realtime, null);
        }
    }
}
