package org.pangrova.coordinator.ai.embedding;

import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.coordinator.generation.port.GeneratedValueOperations;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;

import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.jdbc.api.security.policy.AuthorizationPublicationLock;
import org.pangrova.persistence.security.api.tenant.DeferredTenantAuthority;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.query.api.write.WriteAuthorityRequest;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import javax.sql.DataSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Control-plane bridge from table writes to durable generated-value builds.
 *
 * <p>SYNC definitions and writes require explicit same-release Native qualification
 * and the original atomic generated write contract. ASYNC writes
 * are admitted only after exact model/materializer/format capability checks;
 * the connector's exact commit snapshot is then compiled into the shared
 * durable artifact state machine. No source row enters this component.</p>
 */
public final class GeneratedValueMaterializationCoordinator implements CommitListener, GeneratedValueOperations {

    private final CatalogRegistry catalogRegistry;
    private final DurableGeneratedValueBuildService buildService;
    private final WriteCommitJournal writeJournal;
    private final GeneratedWriteAuthorityResolver writeAuthorityResolver;
    private final SynchronousGeneratedWritePolicy synchronousPolicy;
    private volatile Set<String> registeredCatalogs = Set.of();

    /** Binds the original journal, catalog and model authority database to generated maintenance. */
    public GeneratedValueMaterializationCoordinator(
            CatalogRegistry catalogRegistry,
            DurableGeneratedValueBuildService buildService,
            DataSource dataSource, WriteCommitJournal writeJournal, CurrentModelAuthority modelAuthority,
            DeferredTenantAuthority tenantAuthority, AuthorizationPublicationLock publicationLock,
                    TableControlWriteAuthority tableAuthority) {
        this(catalogRegistry, buildService, dataSource, writeJournal, modelAuthority, tenantAuthority,
                publicationLock, tableAuthority, SynchronousGeneratedWritePolicy.unavailable());
    }

    /** An explicitly qualified release may supply its independent same-version evidence. */
    public GeneratedValueMaterializationCoordinator(
            CatalogRegistry catalogRegistry, DurableGeneratedValueBuildService buildService,
            DataSource dataSource, WriteCommitJournal writeJournal, CurrentModelAuthority modelAuthority,
            DeferredTenantAuthority tenantAuthority, AuthorizationPublicationLock publicationLock,
            TableControlWriteAuthority tableAuthority, SynchronousGeneratedWritePolicy synchronousPolicy) {
        this.synchronousPolicy = Objects.requireNonNull(synchronousPolicy, "synchronousPolicy");
        this.catalogRegistry = Objects.requireNonNull(
                catalogRegistry, "catalogRegistry must not be null");
        this.buildService = Objects.requireNonNull(
                buildService, "buildService must not be null");
        this.writeJournal = Objects.requireNonNull(writeJournal, "writeJournal");
        this.writeAuthorityResolver = new GeneratedWriteAuthorityResolver(
                catalogRegistry, dataSource, this, modelAuthority, tenantAuthority, publicationLock, tableAuthority);
    }

    /** Captures current INVOKER permissions and the exact connector declaration before allocation. */
    public WriteAuthorizationReceipt writeAuthority(
            org.pangrova.query.api.write.WriteAuthorityRequest request) {
        return writeAuthorityResolver.resolve(request);
    }

    /** Keeps plain-table write authority active on query-only coordinators. */
    public static org.pangrova.query.api.write.WriteAuthorityResolver writeAuthoritySupplier(
            CatalogRegistry catalogs, DataSource dataSource, GeneratedValueMaterializationCoordinator owner,
            CurrentModelAuthority modelAuthority, DeferredTenantAuthority tenantAuthority,
            AuthorizationPublicationLock publicationLock, TableControlWriteAuthority tableAuthority) {
        return new GeneratedWriteAuthorityResolver(catalogs, dataSource, owner, modelAuthority,
                tenantAuthority, publicationLock, tableAuthority)::resolve;
    }

    public void bindSourceCompiler(GeneratedSourceCompiler compiler) {
        buildService.bindSourceCompiler(compiler);
    }

    GeneratedSourceReads.ObservedRead compileSource(QualifiedTableName table, java.util.List<String> columns,
                                                   ConnectorSession session) {
        return buildService.compileSource(table, columns, session);
    }

    /** Reports the original user's own currently authorized generated job progress. */
    @Override
    public List<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildStatus> ownedBuildStatus(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target) {
        return buildService.ownedBuildStatus(target);
    }

    /** Resumes only the caller's current cancelled target while its original read is still retained. */
    @Override
    public int resumeOwnedBuild(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String column, Instant now) {
        return buildService.resumeOwnedBuild(target, column, now);
    }

    /** Cancels only the original subject's already-existing unfinished generated jobs. */
    @Override
    public int cancelOwnedBuilds(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String column, Instant now) {
        return buildService.cancelOwnedBuilds(target, column, now);
    }

    /** Validates an ASYNC write before any connector mutation begins. */
    public void activateCatalogs(Set<String> catalogNames) {
        Objects.requireNonNull(catalogNames, "catalogNames must not be null");
        if (catalogNames.stream().anyMatch(name -> name == null || name.isBlank())) {
            throw new IllegalArgumentException("catalog names must not be blank");
        }
        registeredCatalogs = Set.copyOf(catalogNames);
    }

    /** Rejects definitions without a durable listener or an exact supported Native model/materializer. */
    public void requireWriteAdmission(
            QualifiedTableName table, GeneratedColumnSet definitions,
            UserIdentity user, String operation) {
        requireRegistered(table, definitions, operation);
        if (definitions.getDefinitionsList().stream().anyMatch(definition ->
                definition.getExecutionMode() == ExecutionMode.EXECUTION_MODE_SYNC)) {
            throw new PangrovaException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    operation + " targets a SYNC generated column, but the Native write "
                            + "relation does not contain its generated expression in the same "
                            + "atomic commit");
        }
        if (definitions.getDefinitionsList().stream().anyMatch(definition ->
                definition.getExecutionMode() != ExecutionMode.EXECUTION_MODE_ASYNC)) {
            throw new PangrovaException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    operation + " has an unknown generated-column execution mode");
        }
        buildService.requireExecutable(definitions, user);
    }

    /** CREATE is compiled normally, with the same original owner qualifying the whole SYNC-only definition. */
    @Override
    public void requireSynchronousDefinition(QualifiedTableName table, GeneratedColumnSet definitions,
            UserIdentity user, ConnectorSession session, ConnectorMetadata metadata) {
        requireSynchronousQualification(table, definitions, user, session, metadata, Optional.empty(), "CREATE");
    }

    /** Before the protected write compiler, observe eligibility only; this never allocates or authorizes output. */
    @Override
    public void requireWritePreflight(QualifiedTableName table, GeneratedColumnSet definitions,
            UserIdentity user, ConnectorSession session, String operation, boolean ordinaryInsert) {
        if (!containsSynchronous(definitions)) {
            requireWriteAdmission(table, definitions, user, operation);
            return;
        }
        if (!ordinaryInsert) throw unqualified(operation);
        var metadata = catalogRegistry.getCatalog(table.catalog()).getMetadata(session);
        var handle = metadata.getTableHandle(session, new SchemaTableName(table.schema(), table.table()));
        if (handle == null) throw unqualified(operation);
        requireSynchronousQualification(table, definitions, user, session, metadata, Optional.of(handle), operation);
    }

    /** After protected compilation, the original write owner also binds the exact plan into its existing receipt. */
    Optional<SynchronousGeneratedWrite.Qualification> requireCompiledWriteAdmission(WriteAuthorityRequest request,
            GeneratedColumnSet definitions, UserIdentity user, ConnectorMetadata metadata,
            ConnectorTableHandle handle) {
        if (!containsSynchronous(definitions)) {
            if (request.synchronousWritePlan().isPresent()) throw unqualified(request.writeMode());
            requireWriteAdmission(request.table(), definitions, user, request.writeMode());
            return Optional.empty();
        }
        var plan = request.synchronousWritePlan().orElseThrow(() -> unqualified(request.writeMode()));
        if (request.internalMaterializationExecution() || !"INSERT".equals(request.writeMode())
                || !plan.executionId().equals(request.session().getProperties().get("queryId"))
                || plan.targets().size() != definitions.getDefinitionsCount()) {
            throw unqualified(request.writeMode());
        }
        for (var definition : definitions.getDefinitionsList()) {
            long matches = plan.targets().stream().filter(target ->
                    target.column().equals(definition.getTargetColumn())
                            && target.logicalModelName().equals(definition.getLogicalModelName())
                            && target.vectorDimension() == org.pangrova.protocol.type.VectorLogicalType
                                    .requireDimension(definition.getOutputType())).count();
            if (matches != 1) throw unqualified(request.writeMode());
        }
        return Optional.of(requireSynchronousQualification(request.table(), definitions, user, request.session(),
                metadata, Optional.of(handle), request.writeMode()));
    }

    private SynchronousGeneratedWrite.Qualification requireSynchronousQualification(QualifiedTableName table,
            GeneratedColumnSet definitions, UserIdentity user, ConnectorSession session, ConnectorMetadata metadata,
            Optional<ConnectorTableHandle> existing, String operation) {
        requireRegistered(table, definitions, operation);
        if (definitions.getDefinitionsCount() == 0 || definitions.getDefinitionsList().stream().anyMatch(
                definition -> definition.getExecutionMode() != ExecutionMode.EXECUTION_MODE_SYNC)
                || user == null || user.principal() == null || user.principal().isBlank()
                || !user.principal().equals(session.getUser())
                || !java.util.Objects.equals(user.attributes().get("tenant_id"),
                        session.getProperties().get("tenant_id"))
                || session.getProperties().get("tenant_id") == null
                || session.getProperties().get("tenant_id").isBlank()) {
            throw unqualified(operation);
        }
        var qualified = metadata.synchronousGeneratedWriteFormat(session, existing)
                .flatMap(synchronousPolicy::qualification).orElseThrow(() -> unqualified(operation));
        buildService.requireSynchronousExecutable(definitions, user, qualified.nativeInventorySha256());
        return qualified;
    }

    private void requireRegistered(QualifiedTableName table, GeneratedColumnSet definitions, String operation) {
        Objects.requireNonNull(table, "table must not be null");
        GeneratedColumnMetadataCodec.validate(definitions);
        if (!registeredCatalogs.contains(table.catalog())) {
            throw new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    operation + " targets generated columns in catalog '" + table.catalog()
                            + "', but no durable connector commit listener is registered for that catalog");
        }
    }

    private static boolean containsSynchronous(GeneratedColumnSet definitions) {
        return definitions.getDefinitionsList().stream().anyMatch(
                definition -> definition.getExecutionMode() == ExecutionMode.EXECUTION_MODE_SYNC);
    }

    private static PangrovaException unqualified(String operation) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                operation + " requires a qualified synchronous Native write relation in the same atomic catalog "
                        + "commit; use ASYNC");
    }

    /** Compiles one exact connector commit into idempotent Native work pages. */
    @Override
    public void onCommit(CommitEvent event) {
        if (!registeredCatalogs.contains(event.catalogName())) {
            throw new IllegalStateException(
                    "Generated-value commit received from an unregistered catalog: "
                            + event.catalogName());
        }
        QualifiedTableName table = new QualifiedTableName(
                event.catalogName(), event.schemaName(), event.tableName());
        if (event.commitFingerprint() == null) {
            throw new AuthorizationDeniedException("Deferred maintenance requires its authenticated redo anchor");
        }
        WriteCommitEntry entry = writeJournal.findByFingerprint(event.commitFingerprint()).orElseThrow(() ->
                new AuthorizationDeniedException("Deferred commit lost its authenticated write journal anchor"));
        requireMatchingCommit(event, entry, table);
        if (writeJournal.isDeferredWorkAcknowledged(entry.commitFingerprint())) {
            return;
        }
        if (!entry.authorizationReceipt().declaration().hasGeneratedColumns()) {
            writeJournal.acknowledgeNoDeferredWork(entry.commitFingerprint());
            return;
        }
        if (org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                .requireCompletedSynchronousWriteIfPresent(entry.authorizationReceipt(), entry.queryId(),
                        entry.fragments())) {
            writeJournal.acknowledgeSynchronousGeneratedWrite(entry.commitFingerprint());
            return;
        }
        ConnectorSession session = new MaterializationSession(table, entry.principal(), entry.tenantId());
        // The redo belongs to the original committed snapshot. A later legal schema or
        // generated definition change cannot replace the declaration used by this write.
        GeneratedColumnSet definitions;
        try (var compilation = new org.pangrova.coordinator.task.ConnectorMetadataCompilation()) {
            definitions = compilation.execute(session, scoped -> committedDefinitions(entry, table,
                    event.snapshotId(), scoped));
        }
        if (definitions.getDefinitionsList().stream().anyMatch(definition ->
                definition.getExecutionMode() != ExecutionMode.EXECUTION_MODE_ASYNC)) {
            throw new IllegalStateException("Committed generated intent contains unsupported execution mode");
        }
        buildService.submitCommitted(entry, definitions, table, event.snapshotId(), session);
    }

    private GeneratedColumnSet committedDefinitions(WriteCommitEntry entry, QualifiedTableName table,
            String sourceSnapshot, ConnectorSession scoped) {
        var deployment = org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(
                catalogRegistry, table.catalog(), entry.tenantId());
        var metadata = deployment.queryCatalog(scoped).metadata();
        var selected = GeneratedValueSourceEvidence.select(table, sourceSnapshot, scoped, metadata);
        var originalMetadata = selected.read().declaration().requireExactDeclaration();
        var definitions = GeneratedColumnMetadataCodec.decode(originalMetadata.properties());
        var originalDeclaration = WriteDeclarationSnapshot.capture(table, originalMetadata,
                definitions.toByteArray(), definitions.getDefinitionsCount() != 0);
        deployment.verifyCurrent();
        if (!originalDeclaration.equals(entry.authorizationReceipt().declaration())) {
            throw new AuthorizationDeniedException("Connector declaration changed; securely resubmit maintenance");
        }
        return definitions;
    }

    private static void requireMatchingCommit(CommitEvent event, WriteCommitEntry entry, QualifiedTableName table) {
        if (entry.state() != WriteCommitState.COMMITTED || !entry.tenantId().equals(event.tenantId())
                || !entry.catalogName().equals(event.catalogName())
                || !entry.authorizationReceipt().declaration().table().equals(table)) {
            throw new AuthorizationDeniedException("Commit event differs from its authenticated write journal anchor");
        }
    }

    private record MaterializationSession(QualifiedTableName table, String principal, String tenant)
            implements ConnectorSession {
        @Override
        public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }

        @Override public String getUser() { return principal; }
        @Override public java.util.Optional<String> getCatalog() {
            return java.util.Optional.of(table.catalog());
        }
        @Override public java.util.Optional<String> getSchema() {
            return java.util.Optional.of(table.schema());
        }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", tenant); }
    }
}
