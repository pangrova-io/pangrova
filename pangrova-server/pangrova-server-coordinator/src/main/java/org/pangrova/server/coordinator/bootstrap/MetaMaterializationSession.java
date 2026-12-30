package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.materialization.MaterializationDeclarations;
import org.pangrova.coordinator.materialization.MaterializationHistoryRows;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.enums.GcDecision;
import org.pangrova.materialization.api.enums.GcState;
import org.pangrova.materialization.api.port.GcHistoryEntry;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.RefreshHistoryEntry;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.materialization.api.domain.MaterializationDeclaration;
import org.pangrova.materialization.api.domain.MaterializationDeclaration.Generation;
import org.pangrova.materialization.api.domain.MaterializationDeclaration.Status;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Declaration;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Observation;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Result;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Unavailable;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Source;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Change;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Draft;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Operation;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.SourceObjectTransfer;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactory.RefreshTarget;
import org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactory.CreateBootstrap;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Seed;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CreateTable;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.DdlPermit;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.protocol.catalog.MaterializationTaskContract;
import org.pangrova.parser.api.enums.IncrementalStrategy;
import org.pangrova.parser.api.enums.RefreshMode;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.server.coordinator.bootstrap.MetaMaterializations.unavailable;

/** One statement, its original SQL owner and one bounded source-authority workflow. */
final class MetaMaterializationSession {
    private static final int MAX_BYTES = 1024 * 1024;
    private final StatementExecutionContext context;
    private final MetaMaterializations config;
    private final Optional<MetaScheduledMaterializationRun> scheduled;
    private final MetaQueryJournalPublisher.InitialQueryEvent binding;
    private final CoordinatorMetaCatalogAuthority.Access access;
    private final Scope scope;
    private final Instant deadline;

    MetaMaterializationSession(StatementExecutionContext context, MetaMaterializations config) {
        this.context = context;
        this.config = config;
        this.scheduled = MetaScheduledMaterializationRun.from(context);
        if (context.session().maintenanceStatementAuthority().orElse(null) != scheduled.orElse(null)) throw denied();
        this.binding = scheduled.map(run -> run.original(context))
                .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.requireDdl(context));
        var session = context.session();
        var identity = session.userIdentity();
        var tenant = session.tenantId();
        var claim = identity.attributes().get("tenant_id");
        if (claim != null && !claim.equals(tenant)) throw denied();
        this.access = config.catalogs().read(tenant, identity.principal());
        this.scope = new Scope(tenant, identity.principal(), access.revision(),
                session.publicationRevision().orElseThrow(MetaMaterializationSession::denied));
        this.deadline = List.of(access.deadline(), binding.admissionExpiry(), binding.owner().anchor().expiresAt())
                .stream().min(Instant::compareTo).orElseThrow();
        access.workflow().limit(deadline);
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Materialization authority requires the original SQL owner and sources");
    }

    private static PangrovaException missing() {
        return new PangrovaException(PangrovaErrorCode.MATERIALIZATION_OBJECT_NOT_FOUND,
                "Materialization declaration not found");
    }

    private static PangrovaException failure(IOException cause) {
        return new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                "Materialization operation could not be confirmed", cause);
    }

    private void requireCurrent() {
        access.requireLive();
        if (!binding.equals(scheduled.map(run -> run.original(context))
                .orElseGet(() -> CoordinatorMetaSqlSessionAdmission.requireDdl(context)))) throw denied();
    }

    private String root() {
        return "materializations/definitions/" + Sha256Digests.sha256Hex(scope.tenant()) + "/";
    }

    private static Name name(MaterializationId id) {
        var parts = id.name().parts();
        return new Name(parts.get(0), parts.get(1), parts.get(2));
    }

    private record Identity(String tenant, String principal, Name name, String catalog, long revision,
            UUID incarnation, boolean dynamic, List<Source> sources) {}

    private Identity identity(Declaration row) {
        return new Identity(scope.tenant(), scope.principal(), row.name(), row.catalogIncarnation(),
                row.catalogRevision(), row.incarnation(), row.dynamicTable(), row.sources());
    }

    private record Original(int version, Identity identity, String sql, List<String> groups,
            long lagMillis, RefreshMode mode, IncrementalStrategy strategy) {
        Status status(long epoch, boolean suspended, Instant created, Instant updated,
                Optional<Generation> published, Optional<Duration> override) {
            var name = identity.name();
            var id = new MaterializationId(new TenantId(identity.tenant()),
                    new QualifiedName(List.of(name.catalog(), name.schema(), name.table())));
            return MaterializationDeclarations.status(id, identity.dynamic(), identity.incarnation(),
                    identity.principal(), override.orElseGet(() -> Duration.ofMillis(lagMillis)), Optional.ofNullable(mode),
                    Optional.ofNullable(strategy), epoch, suspended, created, updated, published);
        }
    }

    private Observation requireObservation(Result result) {
        if (result instanceof Unavailable rejection) throw MetaMaterializationRejection.classify(rejection.reason());
        var observed = (Observation) result;
        if (observed.revision() != scope.minimumPublicationRevision()) {
            throw new PangrovaException(PangrovaErrorCode.MATERIALIZATION_FENCE_REJECTED,
                    "Materialization observation does not match the SQL session publication revision");
        }
        return observed;
    }

    private Observation directory() {
        requireCurrent();
        var result = access.runtime().metadataScope().readList(
                MetadataListRequest.materializationPublications(MaterializationDeclaration.READ_SCHEMA, scope),
                deadline, access.workflow());
        var observed = requireObservation(result);
        requireCurrent();
        return observed;
    }

    StatementResult refreshHistory(Optional<Identifier> identifier) {
        var selected = identifier.map(value -> name(MaterializationDeclarations.object(value, context)));
        requireCurrent();
        var request = MetadataListRequest.materializationRefreshHistory(
                MaterializationDeclaration.READ_SCHEMA, scope, selected, 1000);
        var result = access.runtime().metadataScope().readList(request, deadline, access.workflow());
        var observed = requireObservation(result);
        var entries = new ArrayList<RefreshHistoryEntry>();
        var ids = new HashMap<UUID, MaterializationId>();
        var catalogs = new HashMap<String, CatalogSnapshot>();
        for (var row : observed.refreshHistory()) {
            var declaration = row.declaration();
            var id = ids.computeIfAbsent(declaration.incarnation(), key -> historyObject(declaration, catalogs));
            entries.add(new RefreshHistoryEntry(new AttemptId(row.attemptId()), id, RefreshKind.valueOf(row.refreshKind()),
                    TriggerKind.valueOf(row.trigger()), AttemptState.valueOf(row.state()), Optional.empty(),
                    row.definitionRevision(), new Principal(row.requesting()), new Principal(row.definer()),
                    row.created(), row.updated()));
        }
        if (!catalogs.isEmpty()) config.projection().requireCurrent(scope.tenant(), List.copyOf(catalogs.values()));
        var rows = MaterializationHistoryRows.attempts(entries);
        requireCurrent();
        return rows;
    }

    StatementResult dependencyHistory(Optional<Identifier> identifier){
        var selected=identifier.map(value->name(MaterializationDeclarations.object(value,context)));
        requireCurrent();
        var request=MetadataListRequest.materializationDependencyHistory(MaterializationDeclaration.READ_SCHEMA,scope,selected,1000);
        var observed=requireObservation(access.runtime().metadataScope().readList(request,deadline,access.workflow()));
        var entries=new ArrayList<org.pangrova.materialization.api.domain.Dependency>();
        var catalogs=new HashMap<String,CatalogSnapshot>();
        for(var edge:observed.dependencyHistory()){
            var upstream=historyObject(edge.upstream(),catalogs);var downstream=historyObject(edge.downstream(),catalogs);
            entries.add(new org.pangrova.materialization.api.domain.Dependency(upstream,downstream,edge.downstreamDefinitionRevision(),
                    org.pangrova.materialization.api.enums.DependencyKind.valueOf(edge.kind())));
        }
        if(!catalogs.isEmpty())config.projection().requireCurrent(scope.tenant(),List.copyOf(catalogs.values()));
        requireCurrent();return MaterializationHistoryRows.dependencies(entries);
    }

    StatementResult gcHistory(Optional<Identifier> identifier) {
        var selected = identifier.map(value -> name(MaterializationDeclarations.object(value, context)));
        requireCurrent();
        var request = MetadataListRequest.materializationGcHistory(
                MaterializationDeclaration.READ_SCHEMA, scope, selected, 1000);
        var result = access.runtime().metadataScope().readList(request, deadline, access.workflow());
        var observed = requireObservation(result);
        var entries = new ArrayList<GcHistoryEntry>();
        var ids = new HashMap<UUID, MaterializationId>();
        var catalogs = new HashMap<String, CatalogSnapshot>();
        for (var row : observed.gcHistory()) {
            var declaration = row.declaration();
            var id = ids.computeIfAbsent(declaration.incarnation(), key -> historyObject(declaration, catalogs));
            entries.add(new GcHistoryEntry(id, row.generationId(), new GenerationId(row.generationId()),
                    GcDecision.DEFER, row.evidence(), GcState.PENDING, row.created(), row.created()));
        }
        if (!catalogs.isEmpty()) config.projection().requireCurrent(scope.tenant(), List.copyOf(catalogs.values()));
        var rows = MaterializationHistoryRows.gcHistory(entries);
        requireCurrent();
        return rows;
    }

    private MaterializationId historyObject(Declaration definition, Map<String, CatalogSnapshot> catalogs) {
        var object = definition.name();
        var catalog = catalogs.computeIfAbsent(object.catalog(),
                key -> access.catalog(key).orElseThrow(MetaMaterializationSession::denied));
        if (!catalog.incarnationId().equals(definition.catalogIncarnation())
                || catalog.revision() != definition.catalogRevision()
                || !access.canShowTables(object.catalog(), object.schema())
                || !access.canSelectTable(object.catalog(), object.schema(), object.table())) throw denied();
        return new MaterializationId(new TenantId(scope.tenant()),
                new QualifiedName(List.of(object.catalog(), object.schema(), object.table())));
    }

    StatementResult show(Optional<Boolean> dynamic, String pattern, Identifier identifier) {
        var selected = Optional.ofNullable(identifier).map(value -> name(MaterializationDeclarations.object(value,
                context)));
        var directory = directory();
        if (directory.heads().stream().anyMatch(row -> selected.isEmpty() || row.name().equals(selected.get()))) {
            throw unavailable();
        }
        var rows = new ArrayList<Status>();
        for (var row : directory.declarations()) {
            if (selected.isPresent() && !row.name().equals(selected.get())) continue;
            if (dynamic.isPresent() && (row.dynamicTable() != dynamic.get() || row.active().isEmpty())) continue;
            rows.add(read(row));
        }
        if (selected.isPresent() && rows.isEmpty()) throw missing();
        requireCurrent();
        return MaterializationDeclarations.result(dynamic, pattern, rows);
    }

    private Status read(Declaration row) {
        var original = original(row);
        var published = row.active().map(active -> new Generation(active.id(), active.publishedAt()));
        return original.status(row.epoch(), row.suspended(), row.created(), row.updated(), published,
                row.targetLagOverride());
    }

    private Original original(Declaration row) {
        var storage = config.storage().orElseThrow(MetaMaterializations::unavailable);
        try {
            String path = storage.location().requireRevisionPath(storage.provider().storageType(), row.original());
            String prefix = root();
            if (!path.startsWith(prefix) || !path.substring(prefix.length())
                    .matches("[0-9a-f]{64}/" + row.digest() + "[.]json")) {
                throw denied();
            }
            byte[] bytes = storage.read(row.original(), row.digest(), MAX_BYTES,
                    access.workflow(), this::requireCurrent);
            var original = JsonMapperFactory.shared().readValue(bytes, Original.class);
            if (original.version() != 1 || !identity(row).equals(original.identity())) throw denied();
            return original;
        } catch (IOException failed) {
            throw failure(failed);
        }
    }

    private record Input(Source source, long head, MetaIcebergPlanningRead.Declaration declaration,
                         List<String> projection) {}

    private Input source(Query query) {
        if (query.from().size() != 1 || query.selectItems().isEmpty() || query.distinct() || !query.joins().isEmpty()
                || !query.groupBy().isEmpty() || query.having().isPresent()
                || query.qualify().isPresent() || !query.windowDefinitions().isEmpty() || !query.orderBy().isEmpty()
                || query.rerankBy().isPresent() || query.limit().isPresent() || query.offset().isPresent()) {
            throw unavailable();
        }
        var ref = query.from().get(0);
        if (ref.name() == null || ref.name().parts().size() != 3 || !ref.equals(new TableRef(ref.name()))) {
            throw unavailable();
        }
        var table = SessionTableNames.resolveTableRef(ref.name().parts(), context.session());
        var catalog = access.catalog(table.catalog()).orElseThrow(MetaMaterializationSession::denied);
        config.projection().requireCurrent(scope.tenant(), List.of(catalog));
        var target = new IcebergInputReader.Target(scope.tenant(), scope.principal(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), table.schema(), table.table());
        var response = access.runtime().managedIcebergCatalogAuthority().inputs().read(target,
                Optional.empty(), Optional.empty(), Optional.empty(), deadline, access.workflow());
        if (response instanceof IcebergInputReader.Unavailable && scheduled.isEmpty()) {
            // This is an explicit positive no-snapshot selection from the same
            // original DDL owner. A failed latest read is never itself evidence.
            response=access.runtime().managedIcebergCatalogAuthority().inputs().readEmptyDeclaration(target,
                    Optional.empty(),Optional.empty(),binding.owner(),binding.acceptanceSha256(),deadline,access.workflow());
        }
        if (response instanceof IcebergInputReader.Unavailable rejection) {
            throw MetaMaterializationRejection.classify(rejection.reason());
        }
        var input = (IcebergInputReader.Input) response;
        if (input.rowFilter().isPresent()) throw denied();
        access.workflow().limit(input.expiresAt());
        var declaration = new MetaIcebergPlanningRead(config.projection(), config.secrets())
                .declaration(table, catalog, access, input);
        var columns = declaration.selection().declaration().requireExactDeclaration().typedColumns();
        var projection = MetaMaterializationProjection.select(query, columns, input.columns());
        requireCurrent();
        var source = new Source(new Name(table.catalog(), table.schema(), table.table()), catalog.incarnationId(),
                input.uuid());
        return new Input(source, input.snapshot().headRevision(), declaration, projection);
    }

    InsertSelectStatement prepareRefresh(RefreshTarget statement) {
        var logical = name(MaterializationDeclarations.object(statement.name(), context));
        var row = directory().declarations().stream().filter(value -> value.name().equals(logical))
                .findFirst().orElseThrow(MetaMaterializationSession::missing);
        // Classify lifecycle state only after both required grants, never disclosing a protected target.
        if (!access.canManage(ManagedDdl.CREATE_TABLE, logical.catalog(), logical.schema())
                || !access.canManage(ManagedDdl.ALTER, logical.catalog(), logical.schema())) throw denied();
        if (row.dynamicTable() != statement.dynamic()) throw missing();
        if (row.suspended()) {
            throw new PangrovaException(PangrovaErrorCode.MATERIALIZATION_INVALID_STATE_TRANSITION,
                    "Resume the suspended materialization before requesting a refresh");
        }
        if (row.sources().size() != 1) throw unavailable();
        var definition = original(row);
        if (definition.mode() != null && definition.mode() != RefreshMode.FULL
                && definition.mode() != RefreshMode.SNAPSHOT) throw unavailable();
        if (!definition.groups().equals(context.session().userIdentity().groups().stream().sorted().toList())
                || !(new AntlrSqlParser().parse(definition.sql()) instanceof Query query)) throw denied();
        return prepareGeneration(identity(row), row.digest(), Math.incrementExact(row.epoch()), query,
                Optional.empty());
    }

    /** The already-confirmed CREATE receipt, not the original pre-CREATE query
     * directory read, owns the first private generation. Raft independently
     * rechecks its exact durable claim before every reservation/freeze. */
    private InsertSelectStatement prepareGeneration(Identity id, String digest, long epoch, Query query,
            Optional<String> bootstrap) {
        var logical = id.name();
        var source = source(query);
        var catalog = access.catalog(logical.catalog()).orElseThrow(MetaMaterializationSession::denied);
        if (!source.source().equals(id.sources().get(0)) || !logical.catalog().equals(source.source().name().catalog())
                || !catalog.incarnationId().equals(id.catalog())
                || catalog.revision() != id.revision()
                || !catalog.incarnationId().equals(source.source().catalogIncarnation())) throw denied();
        config.projection().requireCurrent(scope.tenant(), List.of(catalog));
        var descriptor = config.projection().getCatalogDescriptor(catalog.name()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg)
                .orElseThrow(MetaMaterializationSession::denied);
        var table = MaterializationTaskContract.candidate(context.queryId());
        var root = MetaRefreshStorage.root(descriptor.properties(), scope.tenant(), context.queryId());
        var input = source.declaration();
        var draft = MetaIcebergOriginals.decoder().prepareRefresh(input.selection(), input.original(),
                source.projection(), root);
        var permit = new DdlPermit(binding.owner(), binding.acceptanceSha256(), scope.authorizationRevision(),
                Optional.empty());
        var prepared = new CreateTable(InternalNamespace.SCHEMA_NAME, table, draft.tableUuid(), root,
                draft.metadataUri(), 2, Optional.of(permit));
        try {
            var storage = new MetaRefreshStorage(access, config.secrets(), deadline, this::requireCurrent);
            var intent = storage.write(descriptor.properties(), draft, object -> attest(id, epoch,
                    new Seed(digest, List.of(source.head()), prepared, object.target(), object.digest()),
                    java.util.OptionalLong.empty(), bootstrap));
            attestOriginal(intent);
        } catch (IOException failed) {
            throw failure(failed);
        }
        requireCurrent();
        return new InsertSelectStatement(
                new Identifier(List.of(logical.catalog(), InternalNamespace.SCHEMA_NAME, table)),
                Optional.empty(), false, new SetQuery(List.of(query)));
    }

    CreateBootstrap create(
            MaterializationId id, boolean dynamic, Query query, Duration lag,
            Optional<RefreshMode> mode, Optional<IncrementalStrategy> strategy, boolean ifNotExists) {
        var name = name(id);
        if (ifNotExists && directory().declarations().stream()
                .anyMatch(row -> row.name().equals(name) && row.dynamicTable() == dynamic)) {
            return new CreateBootstrap(
                    result(id, "already declared"), Optional.empty());
        }
        if (scheduled.isPresent() || !access.canManage(ManagedDdl.CREATE_TABLE, name.catalog(), name.schema())) {
            throw denied();
        }
        var target = access.catalog(name.catalog()).orElseThrow(MetaMaterializationSession::denied);
        config.projection().requireCurrent(scope.tenant(), List.of(target));
        var bound = MetaMaterializationProjection.bind(query, SessionTableNames.defaultCatalog(context.session()),
                SessionTableNames.defaultSchema(context.session()));
        var uuid = ByteBuffer.wrap(HexFormat.of().parseHex(Sha256Digests.sha256Hex(context.queryId())));
        var identity = new Identity(scope.tenant(), scope.principal(), name, target.incarnationId(), target.revision(),
                new UUID(uuid.getLong(), uuid.getLong()), dynamic, List.of(source(bound).source()));
        var original = new Original(1, identity, new AstPrinter().print(bound),
                context.session().userIdentity().groups().stream().sorted().toList(), lag.toMillis(),
                mode.orElse(null), strategy.orElse(null));
        if (!Duration.ofMillis(original.lagMillis()).equals(lag)) throw unavailable();
        original.status(0, false, Instant.EPOCH, Instant.EPOCH, Optional.empty(), Optional.empty());
        var declared = define(original);
        var draft = (Draft) declared.operation();
        var insert = prepareGeneration(identity, draft.digest(), 1L, bound,
                Optional.of(declared.statementSha256()));
        return new CreateBootstrap(
                result(id, "published"), Optional.of(insert));
    }

    private Intent define(Original original) {
        var storage = config.storage().orElseThrow(MetaMaterializations::unavailable);
        var runtime = access.runtime();
        var provider = runtime.materializationDefinitionProvider().orElseThrow(MetaMaterializations::unavailable);
        var workflow = access.workflow();
        try {
            var actor = provider.requireProviderActor(provider.currentProviderActor(deadline, workflow), workflow);
            byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(original);
            String digest = Sha256Digests.sha256Hex(bytes);
            String path = root() + Sha256Digests.sha256Hex(context.queryId()) + "/" + digest + ".json";
            var prepared = storage.prepare(path, bytes, digest, MAX_BYTES);
            var intent = attest(original.identity(), 0, new Draft(prepared.target(), digest, actor),
                    original.lagMillis() == 0 ? java.util.OptionalLong.empty()
                            : java.util.OptionalLong.of(original.lagMillis()));
            var authority = runtime.materializationDefinitions();
            MetaSourceObjects.committed(authority.mutateOrResolve(
                    intent, new SourceObjectTransfer.Reserve(), deadline, workflow));
            storage.transfer(prepared, intent, provider, authority, deadline, workflow, this::requireCurrent);
            return intent;
        } catch (IOException failed) {
            throw failure(failed);
        }
    }

    private Intent attest(Identity id, long epoch, Operation operation) {
        return attest(id, epoch, operation, java.util.OptionalLong.empty());
    }

    private Intent attest(Identity id, long epoch, Operation operation, java.util.OptionalLong initialLag) {
        return attest(id, epoch, operation, initialLag, Optional.empty());
    }

    private Intent attest(Identity id, long epoch, Operation operation, java.util.OptionalLong initialLag,
            Optional<String> bootstrap) {
        requireCurrent();
        var intent = new Intent(binding.owner(), binding.acceptanceSha256(), scope, id.name(), id.catalog(),
                id.revision(), id.incarnation(), id.dynamic(), id.sources(), epoch, operation, initialLag, bootstrap);
        attestOriginal(intent);
        requireCurrent();
        return intent;
    }

    private void attestOriginal(Intent intent) {
        if (scheduled.isPresent()) {
            scheduled.orElseThrow().attest(access.runtime(), intent, deadline, access.workflow());
        } else {
            CoordinatorMetaSqlSessionAdmission.attestMaterialization(
                    context.session().sqlSessionAdmission().orElseThrow(), access.runtime(), intent, deadline,
                    access.workflow());
        }
    }

    StatementResult control(Identifier identifier, boolean dynamic, Change action, boolean ifExists) {
        var id = MaterializationDeclarations.object(identifier, context);
        var name = name(id);
        var directory = directory();
        if (directory.heads().stream().anyMatch(row -> row.name().equals(name))) throw unavailable();
        var current = directory.declarations().stream().filter(row -> row.name().equals(name)).findFirst();
        if (current.isEmpty() && ifExists) return result(id, "not found");
        var row = current.filter(value -> value.dynamicTable() == dynamic)
                .orElseThrow(MetaMaterializationSession::missing);
        var intent = attest(identity(row), Math.incrementExact(row.epoch()), action);
        try {
            MetaSourceObjects.committed(access.runtime().materializationDefinitions().mutateOrResolve(
                    intent, action, deadline, access.workflow()));
        } catch (IOException failed) {
            throw failure(failed);
        }
        return result(id, action.name());
    }

    private StatementResult result(MaterializationId id, String outcome) {
        requireCurrent();
        String name = id.name().toString();
        var row = TypedRow.builder().putString("result", name + " " + outcome).build();
        return new StatementResult(List.of(row), List.of("result"), name, StatementCategory.DYNAMIC_TABLE);
    }
}
