package org.pangrova.coordinator.ai.embedding;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.planner.constants.GeneratedColumnSourceEncoding;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.generation.submission.GenerationStageGraphFactory;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.query.task.observation.SynchronousInsertObservation;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.AiInvocationOperatorBinder;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.scheduler.placement.WorkerCapabilityMatcher;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildDescriptor;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmissionStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmission;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.planner.generation.GenerationPlan;
import org.pangrova.planner.generation.GeneratedValueGenerationPlan;
import org.pangrova.planner.generation.GeneratedValueGenerationPlanBuilder;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.NamedValue;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.TypedValue;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Compiles generated-column definitions into durable, Native Worker work.
 *
 * <p>The Coordinator resolves identities, persists leases and publishes
 * immutable metadata only.  Source scanning, provider batching and sidecar
 * serialization remain in the Native Worker data plane.</p>
 */
public final class DurableGeneratedValueBuildService {
    private static final org.slf4j.Logger LOG =
            org.slf4j.LoggerFactory.getLogger(DurableGeneratedValueBuildService.class);
    private static final int MAX_CLEANUP_PINS = 100;
    private static final Duration TERMINAL_PIN_GRACE = Duration.ofHours(1);

    private final ExecutionTraceContextFactory traceContexts;

    private static final int DEFAULT_MAX_ATTEMPTS = 5;
    private static final long DEFAULT_MEMORY_BYTES = 1024L * 1024 * 1024;
    private static final long DEFAULT_SPILL_BYTES = 1024L * 1024 * 1024;
    private static final long DEFAULT_TIMEOUT_MILLIS = Duration.ofMinutes(2).toMillis();

    private final GenerationJobStore store;
    private final GeneratedValueBuildSubmissionStore submissions;
    private final SnapshotGenerationSplitPlanner splitPlanner;
    private final WorkerSelector workerSelector;
    private final String baseArtifactUri;
    private final org.pangrova.metadata.catalog.registry.CatalogRegistry catalogs;
    private volatile GeneratedSourceCompiler sourceCompiler;
    private volatile org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement.Enrollment
            versionedOutput;

    /** Only the trusted Coordinator host installs an independently signed original output before submission. */
    public synchronized void installVersionedOutput(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement.Enrollment output) {
        if (sourceCompiler != null || versionedOutput != null) {
            throw new IllegalStateException("Generated output must be installed once before source compilation");
        }
        versionedOutput = Objects.requireNonNull(output);
    }


    /** Binds the process-owned SQL compiler after QueryDispatcher initialization. */
    public synchronized void bindSourceCompiler(GeneratedSourceCompiler compiler) {
        if (sourceCompiler != null) {
            throw new IllegalStateException("Generated source compiler is already bound");
        }
        sourceCompiler = Objects.requireNonNull(compiler, "compiler");
    }

    GeneratedSourceReads.ObservedRead compileSource(QualifiedTableName table, List<String> columns,
                                                   ConnectorSession session) {
        return GeneratedSourceReads.compile(sourceCompiler, table, columns, session, traceContexts);
    }

    /** Uses the sole durable artifact store and the same metadata database outbox. */
    public DurableGeneratedValueBuildService(
            GenerationJobStore store,
            GeneratedValueBuildSubmissionStore submissions,
            SnapshotGenerationSplitPlanner splitPlanner,
            WorkerSelector workerSelector,
            String baseArtifactUri,
            org.pangrova.metadata.catalog.registry.CatalogRegistry catalogs,
                    ExecutionTraceContextFactory traceContexts) {
        this.traceContexts = java.util.Objects.requireNonNull(traceContexts, "traceContexts");
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.submissions = Objects.requireNonNull(
                submissions, "submissions must not be null");
        this.splitPlanner = Objects.requireNonNull(
                splitPlanner, "splitPlanner must not be null");
        this.workerSelector = Objects.requireNonNull(
                workerSelector, "workerSelector must not be null");
        if (baseArtifactUri == null || baseArtifactUri.isBlank()) {
            throw new IllegalArgumentException("baseArtifactUri must not be blank");
        }
        this.baseArtifactUri = stripTrailingSlash(baseArtifactUri);
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
    }

    /**
     * Persists one independently retryable generation for each definition.
     * Replaying the same snapshot/model/definition is idempotent.
     */
    public List<String> submitCommitted(
            WriteCommitEntry write,
            GeneratedColumnSet definitions,
            QualifiedTableName table,
            String sourceSnapshot,
            ConnectorSession connectorSession) {
        GeneratedColumnMetadataCodec.validate(definitions);
        Objects.requireNonNull(table, "table must not be null");
        Objects.requireNonNull(connectorSession, "connectorSession must not be null");
        requireText(sourceSnapshot, "sourceSnapshot");
        if (write.state() != WriteCommitState.COMMITTED || definitions.getDefinitionsCount() == 0
                || !write.authorizationReceipt().declaration().table().equals(table)
                || !write.principal().equals(connectorSession.getUser())
                || !write.tenantId().equals(connectorSession.getProperties().get("tenant_id"))
                || !write.authorizationReceipt().declaration().generatedColumnsSha256().equals(
                        org.pangrova.connector.api.commit.WriteDeclarationSnapshot.generatedColumnsDigest(
                                definitions.toByteArray()))) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                    "Generated maintenance must preserve its exact committed writer, tenant and declaration");
        }
        var user = new UserIdentity(write.principal(), java.util.Set.of(),
                java.util.Map.of("tenant_id", write.tenantId()), Instant.EPOCH);
        var authorizationScope = DeferredAuthorizationScopeCodec.decode(
                write.authorizationReceipt().authorizationScope());
        List<GeneratedValueBuildSubmission> builds;
        try (var compilation = new org.pangrova.coordinator.task.ConnectorMetadataCompilation()) {
            builds = compilation.execute(connectorSession, scoped -> prepareCommitted(
                    write, definitions, table, sourceSnapshot, scoped, user, authorizationScope));
        }
        submissions.submitCommittedBuilds(write, builds);
        return builds.stream().map(build -> build.job().jobId()).toList();
    }

    private List<GeneratedValueBuildSubmission> prepareCommitted(WriteCommitEntry write,
            GeneratedColumnSet definitions, QualifiedTableName table, String sourceSnapshot,
            ConnectorSession scoped, UserIdentity user, DeferredAuthorizationScope authorizationScope) {
        var deployment = RetainedCatalogDeployment.open(catalogs, table.catalog(), write.tenantId());
        var metadata = deployment.queryCatalog(scoped).metadata();
        var selected = GeneratedValueSourceEvidence.select(table, sourceSnapshot, scoped, metadata);
        var declaration = org.pangrova.connector.api.commit.WriteDeclarationSnapshot.capture(table,
                selected.read().declaration().requireExactDeclaration(), definitions.toByteArray(), true);
        if (!declaration.equals(write.authorizationReceipt().declaration())) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                    "Generated fixed declaration differs from its original committed write");
        }
        var source = GeneratedValueRetainedSource.source(write, deployment, selected);
        boolean empty = GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT.equals(sourceSnapshot);
        var prepared = new ArrayList<PreparedDefinition>(definitions.getDefinitionsCount());
        for (var definition : definitions.getDefinitionsList()) {
            var item = prepareDefinition(definition, table, sourceSnapshot, scoped, selected.read(),
                    source, user, authorizationScope);
            if (!empty) {
                var reserved = submissions.reserveSnapshotPin(write, item.snapshot());
                if (reserved.state() == SnapshotPinState.INTENDED) {
                    GeneratedValueRetainedSource.acquire(table, scoped, metadata, item.snapshot(), deployment);
                    submissions.markSnapshotPinPinned(write, item.snapshot(), Instant.now());
                } else {
                    GeneratedValueSourceEvidence.validate(table, scoped, metadata, item.snapshot(), deployment);
                }
            }
            prepared.add(item);
        }
        var confirmed = GeneratedValueSourceEvidence.select(table, sourceSnapshot, scoped, metadata);
        if (!GeneratedValueSourceEvidence.matches(source, deployment, confirmed)) {
            throw new IllegalStateException("Generated source changed during original held compilation");
        }
        metadata.validateReadBinding(scoped, selected.read());
        List<GenerationSplit> splits = empty ? List.of()
                : splitPlanner.enumerateSelected(table, sourceSnapshot, scoped, selected.read(), deployment);
        deployment.verifyCurrent();
        return prepared.stream().map(item -> finishDefinition(item, splits, user, authorizationScope)).toList();
    }

    /**
     * Fails closed unless every definition can be resolved to one exact model
     * and one Native Worker jointly supports model invocation, generated-value
     * construction, and the immutable sidecar format.
     */
    public void requireExecutable(GeneratedColumnSet definitions, UserIdentity user) {
        requireExecutable(definitions, user, false);
    }

    /** The current tenant-visible source format is checked before committing writes with generated maintenance. */
    public void requireExecutableForTable(QualifiedTableName table, GeneratedColumnSet definitions, UserIdentity user) {
        var descriptor = catalogs.getCatalog(table.catalog()).getDescriptor();
        var oss = descriptor.properties().getOrDefault("warehouse", "").startsWith("oss://");
        if (oss) {
            var deployment = RetainedCatalogDeployment.open(catalogs, table.catalog(), tenantId(user));
            if (!"iceberg".equals(deployment.descriptor().provider())
                    || icebergOssGeneratedSource == null) {
                throw new IllegalArgumentException("No independently qualified local generated Iceberg OSS source");
            }
        }
        requireExecutable(definitions, user, oss);
    }

    private void requireExecutable(GeneratedColumnSet definitions, UserIdentity user, boolean oss) {
        GeneratedColumnMetadataCodec.validate(definitions);
        for (GeneratedColumnDefinition definition : definitions.getDefinitionsList()) {
            var pair = materializer(definition, workerSelector, user);
            if (oss) {
                requireOriginalOssWorker(pair.model(), pair.sink(), tenantId(user));
            } else {
                ensureExecutableTogether(pair.model(), pair.sink(), tenantId(user));
            }
        }
    }

    /** The Meta commit atomically owns the ASYNC work. Check the same Native pair before allocation. */
    public static void requireManagedExecutable(GeneratedColumnSet definitions, UserIdentity principal,
            WorkerSelector workers,
            List<org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot> selected) {
        GeneratedColumnMetadataCodec.validate(definitions);
        var models = selected.stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                item -> item.logicalName(), java.util.function.Function.identity()));
        if (models.isEmpty() || !models.keySet().equals(definitions.getDefinitionsList().stream()
                .map(GeneratedColumnDefinition::getLogicalModelName).collect(java.util.stream.Collectors.toSet()))) {
            throw new SecurityException("Incomplete generated model selection");
        }
        for (var definition : definitions.getDefinitionsList()) {
            if (definition.getExecutionMode() != org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC) {
                throw new IllegalArgumentException("Expected a managed ASYNC declaration");
            }
            var pair = materializer(definition, workers, principal);
            var original = models.get(definition.getLogicalModelName());
            var actual = pair.model().getModel().getModel();
            if (!original.logicalName().equals(actual.getId())
                    || !original.deploymentVersion().equals(actual.getVersion())
                    || !original.signature().equals(java.util.HexFormat.of().formatHex(
                            actual.getSignatureSha256().toByteArray()))) {
                throw new SecurityException("Native deployment differs from the selected model revision");
            }
            var bindings = List.of(pair.model(), pair.sink());
            requireJointWorker(workers.selectForBindings(tenantId(principal), List.of(), bindings), bindings);
        }
    }

    private record Materializer(OperatorBinding model, OperatorBinding sink) {}

    private static Materializer materializer(GeneratedColumnDefinition definition,
            WorkerSelector workerSelector, UserIdentity user) {
        validateDefinitionCapability(definition);
        OperatorBinding model = AiInvocationOperatorBinder.bindTemplate(
                new org.pangrova.planner.api.invocation.AiInvocationPlanHint(
                        GeneratedValueGenerationPlanBuilder.MODEL_INVOCATION_ID, "AI_EMBED",
                        definition.getLogicalModelName(),
                        org.pangrova.planner.api.enums.AiInvocationOperation.EMBEDDING, false),
                workerSelector, user);
        requireModelDimension(definition, model);
        OperatorBinding sink = OperatorBinding.newBuilder()
                .setPlanNodeId(GeneratedValueGenerationPlanBuilder.ARTIFACT_PLAN_NODE_ID)
                .setCapability(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef())
                .setOutputArtifact(ArtifactWriteBinding.newBuilder()
                        .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat()))
                .build();
        return new Materializer(model, sink);
    }

    /** All synchronous target models must be executable together on the accepted Native release inventory. */
    void requireSynchronousExecutable(GeneratedColumnSet definitions, UserIdentity user, String inventorySha256) {
        GeneratedColumnMetadataCodec.validate(definitions);
        List<OperatorBinding> bindings = new ArrayList<>();
        for (var definition : definitions.getDefinitionsList()) {
            validateDefinitionCapability(definition);
            var hint = new org.pangrova.planner.api.invocation.AiInvocationPlanHint(
                    "sync-generated-" + bindings.size(), "AI_EMBED", definition.getLogicalModelName(),
                    org.pangrova.planner.api.enums.AiInvocationOperation.EMBEDDING, false);
            var model = AiInvocationOperatorBinder.bindTemplate(hint, workerSelector, user);
            requireModelDimension(definition, model);
            bindings.add(model);
        }
        workerSelector.selectMatching(tenantId(user), candidate -> SynchronousInsertObservation.supportsInventory(
                candidate.capabilityInventory(), inventorySha256, bindings));
    }

    /** Reads only the exact authenticated subject's already-existing generated jobs. */
    List<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildStatus> ownedBuildStatus(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target) {
        return store.listOwnedGeneratedValueBuilds(target);
    }

    int resumeOwnedBuild(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String column, Instant now) {
        var table = new QualifiedTableName(target.catalogName(), target.schemaName(), target.tableName());
        return store.resumeOwnedGeneratedValueBuild(target, artifactId(sourceId(table), column), now);
    }

    /** Uses the original generated artifact identity; never starts or synthesizes a job. */
    int cancelOwnedBuilds(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String column, Instant now) {
        var table = new QualifiedTableName(target.catalogName(), target.schemaName(), target.tableName());
        return store.cancelOwnedGeneratedValueBuilds(target, artifactId(sourceId(table), column), now);
    }

    /** Cancels all unfinished generations of one generated target. */
    public int cancel(
            QualifiedTableName table, String targetColumn, UserIdentity user, Instant now) {
        return store.cancelArtifactBuilds(
                tenantId(user),
                artifactId(sourceId(table), targetColumn),
                Objects.requireNonNull(now, "now must not be null"));
    }

    /** Existing leader maintenance owns only failed/cancelled and actually drained sources. */
    public void cleanupDrainedSnapshotPins(java.util.function.BooleanSupplier stillLeader) {
        Objects.requireNonNull(stillLeader);
        Instant now = Instant.now();
        Instant cutoff = now.minus(TERMINAL_PIN_GRACE);
        for (var observed : store.listGeneratedValueSnapshotPinCleanup(MAX_CLEANUP_PINS, cutoff, now)) {
            if (!stillLeader.getAsBoolean()) return;
            var original = observed.reservation();
            try {
                var claim = store.claimGeneratedValueSnapshotPinCleanup(original.tenantId(),
                        original.pinOwner(), cutoff, Instant.now());
                if (claim.isEmpty()) continue;
                // The durable RELEASING claim blocks future references; a claimed connector
                // effect is allowed to drain even if the maintenance term stops.
                GeneratedValueRetainedSource.release(claim.orElseThrow().reservation(), catalogs);
                if (!store.markGeneratedValueSnapshotPinReleased(original.tenantId(),
                        original.pinOwner(), Instant.now())) {
                    throw new IllegalStateException("Generated retained release lost its original claim");
                }
            } catch (RuntimeException failure) {
                LOG.warn("event=generated_snapshot_pin_release_deferred owner={} error={}",
                        original.pinOwner(), failure.getMessage());
            }
        }
    }

    private volatile IcebergOssGeneratedSourceQualification icebergOssGeneratedSource;

    private long icebergOssSourceLogicalReadAllowance;

    /** Frozen logical source grant is independently configured before any original generation is admitted. */
    public synchronized void installIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification installed,
            long logicalReadAllowance) {
        if (icebergOssGeneratedSource != null) throw new IllegalStateException("Original generated source already set");
        IcebergOssGeneratedSourceQualification.requireLogicalReadAllowance(logicalReadAllowance);
        icebergOssSourceLogicalReadAllowance = logicalReadAllowance;
        icebergOssGeneratedSource = Objects.requireNonNull(installed);
    }

    private long originalOssReadBytes(List<GenerationSplit> splits, OperatorBinding model, OperatorBinding sink,
            String tenant) {
        long maximum = 0;
        int exact = 0;
        for (var member : splits) {
            try {
                var split = org.pangrova.protocol.v2.DataSplit.parseFrom(member.canonicalSplitBytes());
                if (org.pangrova.protocol.source.ExactSourceReadContract.isManagedOssParquetRead(split)) {
                    maximum = Math.max(maximum, IcebergOssGeneratedSourceQualification.originalBytes(split));
                    exact++;
                }
            } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
                throw new IllegalArgumentException("Malformed original generated source split", invalid);
            }
        }
        if (maximum == 0) return 0;
        if (exact != splits.size() || sink.getOutputArtifact().hasStorageAuthority()) {
            throw new IllegalArgumentException("Generated OSS source cannot mix other source/output owners");
        }
        requireOriginalOssWorker(model, sink, tenant);
        return IcebergOssGeneratedSourceQualification.admittedReadAllowance(
                maximum, icebergOssSourceLogicalReadAllowance);
    }

    private void requireOriginalOssWorker(OperatorBinding model, OperatorBinding sink, String tenant) {
        var role = icebergOssGeneratedSource;
        if (role == null || workerSelector.selectMatching(tenant, candidate ->
                        candidate.workerExecutionIdentity() != null
                        && role.matches(candidate.workerId(), candidate.capabilityInventory().toByteArray())
                        && WorkerCapabilityMatcher.supports(candidate.capabilityInventory(), List.of(model, sink)))
                        == null) {
            throw new IllegalArgumentException("No signed Worker for original local Iceberg OSS generation");
        }
    }

    private PreparedDefinition prepareDefinition(
            GeneratedColumnDefinition definition,
            QualifiedTableName table,
            String sourceSnapshot, ConnectorSession session, ConnectorReadSelection selection,
            GeneratedValueSnapshotPin.Source source,
            UserIdentity user,
            DeferredAuthorizationScope authorizationScope) {
        validateDefinitionCapability(definition);
        String tenantId = tenantId(user);
        int dimension = vectorDimension(definition);
        var generated = preparePlan(definition, table, session, selection, authorizationScope, dimension);
        GenerationPlan plan = generated.artifact();
        OperatorBinding model = AiInvocationOperatorBinder.bindTemplate(
                generated.modelInvocation(), workerSelector, user);
        requireModelDimension(definition, model);

        String sourceId = sourceId(table);
        String artifactId = artifactId(sourceId, definition.getTargetColumn());
        String generation = generation(
                definition, sourceSnapshot, model.getModel().getModel().toByteArray(),
                principal(user), authorizationScope);
        boolean originalOssSource = source.location().startsWith("oss://");
        if (originalOssSource) {
            if (!"iceberg".equalsIgnoreCase(source.format()) || icebergOssGeneratedSource == null) {
                throw new IllegalArgumentException(
                        "Only original qualified managed Iceberg OSS generation is supported");
            }
            generation = icebergOssGeneratedSource.generationIdentity(generation, icebergOssSourceLogicalReadAllowance);
        }
        String tenantScope = Sha256Digests.sha256Hex(tenantId).substring(0, 32);
        String jobId = "generated-values-build:tenant-" + tenantScope + ":" + artifactId
                + ":generation:" + generation;
        String stagingUri = originalOssSource
                ? icebergOssGeneratedSource.stagingRoot(tenantId, artifactId, generation)
                : baseArtifactUri + "/v2/tenants/" + tenantScope + "/artifacts/" + artifactId
                        + "/generation-" + generation;
        var identity = new GeneratedValueBuildRequests.Identity(tenantId, sourceId, artifactId, generation,
                jobId, stagingUri, sourceSnapshot);
        var dependencies = GenerationDependencySet.nativeSourceSnapshot(sourceId, sourceSnapshot, source.proof());
        var output = GeneratedValueBuildRequests.output(
                plan, identity, artifactProperties(definition, dimension), dependencies);
        var enrolled = versionedOutput;
        boolean remote = GeneratedValueOutputStorageContract.requiresVersionedStorageLocation(stagingUri);
        if (remote && enrolled == null) {
            throw new IllegalStateException("Remote generated values require independent signed output storage");
        }
        long writeBytes = DEFAULT_SPILL_BYTES;
        if (remote) {
            output = GeneratedValueOutputStorageContract.freezeOriginalTemplate(
                    tenantId, enrolled.requireAuthority(tenantId, output), output);
            writeBytes = enrolled.writeBytes();
        }
        var sink = GeneratedValueBuildRequests.sink(plan, output, writeBytes);
        if (originalOssSource) {
            requireOriginalOssWorker(model, sink, tenantId);
        } else {
            ensureExecutableTogether(model, sink, tenantId);
        }
        Instant now = Instant.now();
        var snapshot = new GeneratedValueSnapshotPin.Reservation(tenantId, artifactId, generation, sourceId,
                sourceSnapshot, source, new GenerationSubmissionAuthority(tenantId, principal(user),
                        authorizationScope), now);
        var descriptor = new GeneratedValueBuildDescriptor(
                tenantId, artifactId, sourceId, table.catalog(), table.schema(), table.table(),
                definition.getTargetColumn(), Sha256Digests.sha256Hex(definition.toByteArray()),
                generation, sourceSnapshot, now);
        return new PreparedDefinition(plan, model, sink, identity, snapshot, descriptor, dependencies, now);
    }

    private GeneratedValueBuildSubmission finishDefinition(PreparedDefinition prepared,
            List<GenerationSplit> splits, UserIdentity user, DeferredAuthorizationScope authorizationScope) {
        GenerationPlan plan = prepared.plan();
        var identity = prepared.identity();
        List<GenerationPage> pages = pages(identity.jobId(), splits);
        GenerationJob job = GeneratedValueBuildRequests.job(plan, identity, pages.size(), prepared.now(),
                prepared.dependencies());
        OperatorBindingSet bindingSet = OperatorBindingSet.newBuilder()
                .addBindings(prepared.model())
                .addBindings(prepared.sink())
                .build();
        long originalReadBytes = originalOssReadBytes(splits, prepared.model(), prepared.sink(), identity.tenant());
        boolean originalOss = !splits.isEmpty() && prepared.snapshot().source().location().startsWith("oss://");
        if ((originalReadBytes > 0) != originalOss) {
            throw new IllegalArgumentException("Original generated source differs from its frozen provider");
        }
        GenerationDispatchSpec dispatch = dispatch(identity, plan, bindingSet, pages, user, authorizationScope,
                originalReadBytes);
        return new GeneratedValueBuildSubmission(job, dispatch, pages, prepared.descriptor(), prepared.snapshot());
    }

    private record PreparedDefinition(GenerationPlan plan, OperatorBinding model, OperatorBinding sink,
            GeneratedValueBuildRequests.Identity identity, GeneratedValueSnapshotPin.Reservation snapshot,
            GeneratedValueBuildDescriptor descriptor, GenerationDependencySet dependencies, Instant now) {}

    private static GenerationDispatchSpec dispatch(GeneratedValueBuildRequests.Identity identity,
            GenerationPlan plan, OperatorBindingSet bindings, List<GenerationPage> pages,
            UserIdentity user, DeferredAuthorizationScope authorizationScope, long originalReadBytes) {
        var models = authorizationScope.definitionSnapshot().map(DeferredAuthorizationScope.DefinitionSnapshot::models)
                .orElseThrow(() -> new IllegalArgumentException(
                            "Generated durable stage requires observed model authority"));
        var template = GenerationStageTemplateCodec.freeze(
                new BoundExecutionPlan(plan.planBytes(), bindings.getBindingsList()), models);
        var graph = GenerationStageGraphFactory.forArtifactPages(plan.planBytes(), template.bindingBytes(), pages,
                models);
        if (originalReadBytes > 0) {
            graph = new org.pangrova.generation.api.graph.GenerationStageGraph(graph.formatVersion(),
                    graph.purpose(), graph.stages().stream().map(stage ->
                            stage.withExactSourceReadBytesPerTask(originalReadBytes)).toList(),
                    graph.exchanges(), graph.modelSnapshots());
        }
        return GenerationDispatchSpecFactory.create(
                identity.jobId(), graph,
                identity.tenant(),
                principal(user),
                authorizationScope,
                new GenerationDispatchSpec.ResourceGrant(
                        DEFAULT_MEMORY_BYTES,
                        1,
                        DEFAULT_SPILL_BYTES,
                        DEFAULT_TIMEOUT_MILLIS));
    }

    private GeneratedValueGenerationPlan preparePlan(GeneratedColumnDefinition definition,
            QualifiedTableName table, ConnectorSession connectorSession, ConnectorReadSelection selection,
            DeferredAuthorizationScope authorizationScope, int dimension) {
        var source = GeneratedSourceReads.compileSelected(sourceCompiler, table, definition.getSourceColumnsList(),
                connectorSession, selection, traceContexts);
        org.pangrova.coordinator.generation.ProtectedSourceSchemaVerifier.verifySelected(
                table, selection, source.relation());
        var declaredReads = authorizationScope.permissions().stream().filter(permission ->
                permission.table().equals(table)
                        && permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT)
                .toList();
        // The admitted write carries the union of its actual read observations. Every generated
        // definition may compile a narrower projection, but may not change any recorded observation.
        if (declaredReads.stream().noneMatch(complete -> GeneratedWriteReadPermissions.containsProjection(
                complete, source.permission()))) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                    "Generated source policies changed since admission; securely resubmit the write intent");
        }
        return GeneratedValueGenerationPlanBuilder.build(
                        org.pangrova.planner.generation.PhysicalRowLocatorPlanAugmenter.prepend(
                                source.relation().planBytes(), List.of(table.catalog(), table.schema(), table.table())),
                        definition.getTargetColumn(),
                        definition.getSourceColumnsList(),
                        definition.getLogicalModelName(),
                        dimension);
    }

    private void ensureExecutableTogether(
            OperatorBinding model, OperatorBinding sink, String tenantId) {
        List<OperatorBinding> bindings = List.of(model, sink);
        var enrolled = versionedOutput;
        boolean remote = GeneratedValueOutputStorageContract.requiresVersionedStorageLocation(baseArtifactUri);
        if (remote && enrolled == null) {
            throw new IllegalStateException("Remote generated values require independent signed output storage");
        }
        var selected = remote ? workerSelector.selectMatching(tenantId, worker ->
                enrolled.matchesCandidate(tenantId, worker)
                        && WorkerCapabilityMatcher.supports(worker.capabilityInventory(), bindings))
                : workerSelector.selectForBindings(tenantId, List.of(), bindings);
        requireJointWorker(selected, bindings);
    }

    private static void requireJointWorker(org.pangrova.coordinator.worker.WorkerInfo selected,
            List<OperatorBinding> bindings) {
        if (selected == null || !WorkerCapabilityMatcher.supports(selected.capabilityInventory(), bindings)) {
            throw new PangrovaException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "No active Native Worker jointly advertises the exact generated-value "
                            + "materializer, artifact format, and model deployment");
        }
    }

    private static List<GenerationPage> pages(
            String jobId, List<GenerationSplit> splits) {
        List<GenerationPage> pages = new ArrayList<>(splits.size());
        for (int ordinal = 0; ordinal < splits.size(); ordinal++) {
            pages.add(new GenerationPage(
                    jobId,
                    jobId + ":map:" + ordinal,
                    0,
                    ordinal,
                    ordinal,
                    GenerationPageKind.SOURCE_MAP,
                    List.of(splits.get(ordinal)),
                    List.of(),
                    DEFAULT_MAX_ATTEMPTS));
        }
        return List.copyOf(pages);
    }

    private static List<NamedValue> artifactProperties(
            GeneratedColumnDefinition definition, int dimension) {
        List<NamedValue> properties = new ArrayList<>();
        properties.add(stringProperty("target_column", definition.getTargetColumn()));
        properties.add(stringProperty(
                "output_type", definition.getOutputType().getCanonicalSql()));
        properties.add(intProperty("vector_dimension", dimension));
        properties.add(stringProperty(
                "source_encoding",
                GeneratedColumnSourceEncoding.NAME));
        properties.add(stringProperty(
                "execution_mode", definition.getExecutionMode().name()));
        for (int index = 0; index < definition.getSourceColumnsCount(); index++) {
            properties.add(stringProperty(
                    "source_column." + index,
                    definition.getSourceColumns(index)));
        }
        definition.getOptionsList().stream()
                .sorted(Comparator.comparing(
                        option -> option.getName().toLowerCase(Locale.ROOT)))
                .map(option -> NamedValue.newBuilder()
                        .setName("definition_option." + option.getName())
                        .setValue(option.getValue())
                        .build())
                .forEach(properties::add);
        return List.copyOf(properties);
    }

    private static void validateDefinitionCapability(
            GeneratedColumnDefinition definition) {
        if (!org.pangrova.protocol.capability.CapabilityIdentities.matches(
                definition.getCapability(),
                BuiltInCapabilityCatalog.aiEmbeddingPlanRef())) {
            throw new PangrovaException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Generated VECTOR materialization requires the canonical AI embedding "
                            + "capability: " + definition.getTargetColumn());
        }
        requireText(definition.getLogicalModelName(), "logicalModelName");
    }

    private static int vectorDimension(GeneratedColumnDefinition definition) {
        try {
            return VectorLogicalType.requireDimension(definition.getOutputType());
        } catch (IllegalArgumentException failure) {
            throw new PangrovaException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Generated embedding output must have the complete canonical FLOAT32 VECTOR contract",
                    failure);
        }
    }

    private static void requireModelDimension(
            GeneratedColumnDefinition definition, OperatorBinding modelBinding) {
        int declared = vectorDimension(definition);
        int model = VectorLogicalType.requireDimension(
                modelBinding.getModel().getOutputType());
        if (declared != model) {
            throw new PangrovaException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Generated VECTOR dimension " + declared
                            + " differs from exact model output dimension " + model
                            + ": " + definition.getLogicalModelName());
        }
    }

    private static String sourceId(QualifiedTableName table) {
        Objects.requireNonNull(table, "table must not be null");
        return String.join(".", table.catalog(), table.schema(), table.table());
    }

    private static String artifactId(String sourceId, String targetColumn) {
        requireText(targetColumn, "targetColumn");
        return "generated-values-" + Sha256Digests.sha256Hex(
                (sourceId + "\u0000" + targetColumn.toLowerCase(Locale.ROOT))
                        .getBytes(StandardCharsets.UTF_8));
    }

    private static String generation(
            GeneratedColumnDefinition definition,
            String sourceSnapshot,
            byte[] exactModelIdentity, String principal, DeferredAuthorizationScope authorizationScope) {
        MessageDigest digest = Sha256Digests.sha256();
        digest.update(definition.toByteArray());
        digest.update((byte) 0);
        digest.update(sourceSnapshot.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) 0);
        digest.update(exactModelIdentity);
        digest.update((byte) 0);
        digest.update(principal.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) 0);
        digest.update(DeferredAuthorizationScopeCodec.sha256(authorizationScope).getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(digest.digest());
    }

    private static NamedValue intProperty(String name, long value) {
        return NamedValue.newBuilder()
                .setName(name)
                .setValue(TypedValue.newBuilder()
                        .setType(LogicalType.newBuilder().setCanonicalSql("BIGINT"))
                        .setInt64Value(value))
                .build();
    }

    private static NamedValue stringProperty(String name, String value) {
        return NamedValue.newBuilder()
                .setName(name)
                .setValue(TypedValue.newBuilder()
                        .setType(LogicalType.newBuilder().setCanonicalSql("VARCHAR"))
                        .setStringValue(value))
                .build();
    }

    private static String tenantId(UserIdentity user) {
        String tenantId = user == null ? "" : user.attributes().getOrDefault(
                "tenant_id", user.attributes().getOrDefault("tenantId", ""));
        requireText(tenantId, "tenantId");
        return tenantId;
    }

    private static String principal(UserIdentity user) {
        return user == null || user.principal() == null ? "" : user.principal();
    }

    private static String stripTrailingSlash(String value) {
        String result = value;
        while (result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        if (result.isBlank()) {
            throw new IllegalArgumentException(
                    "baseArtifactUri must not be a filesystem root");
        }
        return result;
    }
}
