package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.coordinator.materialization.MaterializationDeclarations;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Interval;
import org.pangrova.metastore.client.MaterializationDefinitionClient.FirstSnapshot;
import org.pangrova.metastore.client.MaterializationIntervalClient.Request;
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
import org.pangrova.metastore.client.MaterializationDefinitionClient;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Seed;
import org.pangrova.metastore.client.MaterializationReaderClient;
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
    private org.pangrova.metastore.client.MaterializationReaderClient.Request dependencyReader;
    /** The submitted SQL and the two signed writes must describe the very same held change set. */
    private record PreparedInterval(Request request, Interval selection, SetQuery query) {}
    private PreparedInterval preparedInterval;
    private FirstSnapshot firstSnapshot;
    private org.pangrova.metastore.client.MaterializationDefinitionClient.ModeChange modeChange;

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
            long lagMillis, RefreshMode mode, IncrementalStrategy strategy,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
            long replacedDefinitionRevision) {
        Original {
            if(version==1?replacedDefinitionRevision!=0:version!=2||replacedDefinitionRevision<2)
                throw denied();
        }
        long definitionOrdinal(){return version==1?1:replacedDefinitionRevision;}
        Status status(long epoch, boolean suspended, Instant created, Instant updated,
                Optional<Generation> published, Optional<Duration> override) {
            var name = identity.name();
            var id = new MaterializationId(new TenantId(identity.tenant()),
                    new QualifiedName(List.of(name.catalog(), name.schema(), name.table())));
            return MaterializationDeclarations.status(id, identity.dynamic(), identity.incarnation(),
                    identity.principal(), override.orElseGet(() -> Duration.ofMillis(lagMillis)), Optional.ofNullable(mode),
                    Optional.ofNullable(strategy), epoch, suspended, created, updated, published,definitionOrdinal());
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
                    GcDecision.valueOf(row.decision()), row.evidence(), GcState.valueOf(row.state()),
                    row.created(), row.updated()));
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
        var rows = new ArrayList<MaterializationDeclarations.Observed>();
        for (var row : directory.declarations()) {
            if (selected.isPresent() && !row.name().equals(selected.get())) continue;
            if (dynamic.isPresent() && (row.dynamicTable() != dynamic.get() || row.active().isEmpty())) continue;
            rows.add(read(row));
        }
        if (selected.isPresent() && rows.isEmpty()) throw missing();
        requireCurrent();
        return MaterializationDeclarations.result(dynamic, pattern, rows);
    }

    private MaterializationDeclarations.Observed read(Declaration row) {
        var original = original(row);
        var published = row.active().map(active -> new Generation(active.id(), active.publishedAt()));
        var declared=original.status(row.epoch(),row.suspended(),row.created(),row.updated(),published,row.targetLagOverride());
        var selected=row.schedule();
        if(!selected.targetLag().equals(declared.schedule().targetLag().map(org.pangrova.materialization.api.domain.TargetLag::value)))throw denied();
        var phase=switch(selected.phase()){
            case "ACTIVE"->org.pangrova.materialization.api.enums.ScheduleState.ACTIVE;
            case "DISABLED"->org.pangrova.materialization.api.enums.ScheduleState.DISABLED;
            case "SUSPENDED","POLICY_SUSPENDED","AWAITING_PUBLICATION"->org.pangrova.materialization.api.enums.ScheduleState.SUSPENDED;
            default->throw denied();
        };
        // No ephemeral scheduler/lease authority is constructed from this view.
        var observedSchedule=new org.pangrova.materialization.api.domain.Schedule(declared.object().id(),
                selected.targetLag().map(org.pangrova.materialization.api.domain.TargetLag::new),selected.nextDue(),selected.lastSuccess(),
                selected.consecutiveFailures(),phase,Optional.empty(),selected.version());
        var observed=new Status(declared.object(),observedSchedule,published);
        return new MaterializationDeclarations.Observed(observed,selected.phase(),row.active().map(active->RefreshKind.valueOf(active.refreshKind())));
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
            if (!identity(row).equals(original.identity())||original.definitionOrdinal()>Math.max(1L,row.epoch())) throw denied();
            return original;
        } catch (IOException failed) {
            throw failure(failed);
        }
    }

    private record Input(Source source, long head, MetaIcebergPlanningRead.Declaration declaration,
                         List<String> projection, IcebergInputReader.Input originalSource,
                         Optional<MetaMaterializationProjection.Grouped> grouped) {}

    private org.pangrova.connector.api.metadata.table.QualifiedTableName sourceName(Query query) {
        if (query.from().size() != 1 || query.selectItems().isEmpty() || query.distinct() || !query.joins().isEmpty()
                || query.having().isPresent()
                || query.qualify().isPresent() || !query.windowDefinitions().isEmpty() || !query.orderBy().isEmpty()
                || query.rerankBy().isPresent() || query.limit().isPresent() || query.offset().isPresent()) {
            throw unavailable();
        }
        var ref = query.from().get(0);
        if (ref.name() == null || ref.name().parts().size() != 3 || !ref.equals(new TableRef(ref.name()))) {
            throw unavailable();
        }
        return SessionTableNames.resolveTableRef(ref.name().parts(), context.session());
    }

    private Input source(Query query) {
        var table=sourceName(query);
        if(dependencyReader!=null){
            var request=dependencyReader;
            if(!request.logical().equals(new Name(table.catalog(),table.schema(),table.table())))throw denied();
            var selected=config.dependencyReader().apply(context,request);
            var evidence=selected.snapshotEvidence().orElseThrow(MetaMaterializationSession::denied);
            if(!(evidence.queryPin().orElse(null) instanceof MetaMaterializationNativeRead.Context original)
                    ||!original.request.equals(request)||!original.pin.capture().logical().equals(table))throw denied();
            var schema=selected.binding().declaration().requireExactDeclaration().typedColumns();
            var grouped=MetaMaterializationProjection.groupedShape(query)
                    ?Optional.of(MetaMaterializationProjection.grouped(query,schema,original.input.columns())):Optional.<MetaMaterializationProjection.Grouped>empty();
            var projection=grouped.map(MetaMaterializationProjection.Grouped::output)
                    .orElseGet(()->MetaMaterializationProjection.select(query,schema,original.input.columns()));
            var source=Source.logical(request.logical(),original.pin.capture().catalogIncarnation(),original.pin.capture().incarnation());
            return new Input(source,original.pin.capture().generationRevision(),new MetaIcebergPlanningRead.Declaration(selected.binding(),original.metadata),projection,original.input,grouped);
        }
        var catalog = access.catalog(table.catalog()).orElseThrow(MetaMaterializationSession::denied);
        config.projection().requireCurrent(scope.tenant(), List.of(catalog));
        var target = new IcebergInputReader.Target(scope.tenant(), scope.principal(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), table.schema(), table.table());
        var response = access.runtime().managedIcebergCatalogAuthority().inputs().read(target,
                Optional.empty(), Optional.empty(), Optional.empty(), deadline, access.workflow());
        if (response instanceof IcebergInputReader.Unavailable) {
            // A failed latest read is never an empty result. The proof below must name the
            // original owner and, for a scheduled occurrence, its leased physical source.
            scheduled.ifPresent(MetaScheduledMaterializationRun::requireHolder);
            response=access.runtime().managedIcebergCatalogAuthority().inputs().readEmptyDeclaration(target,
                    Optional.empty(),Optional.empty(),binding.owner(),binding.acceptanceSha256(),deadline,access.workflow());
        }
        if (response instanceof IcebergInputReader.Unavailable rejection) {
            throw MetaMaterializationRejection.classify(rejection.reason());
        }
        var observed = (IcebergInputReader.Input) response;
        if (observed.rowFilter().isPresent()) throw denied();
        access.workflow().limit(observed.expiresAt());
        // Name lookup returns the membership digest. Only a second selection naming the original
        // UUID and snapshot may carry the immutable archive that proves a native generation.
        var input = observed.snapshot().snapshotId() > 0 && observed.membershipSha256().isPresent()
                ? MetaIcebergServingReads.exact(access, target, observed, deadline) : observed;
        var declaration = new MetaIcebergPlanningRead(config.projection(), config.secrets())
                .declaration(table, catalog, access, input);
        var columns = declaration.selection().declaration().requireExactDeclaration().typedColumns();
        var grouped = MetaMaterializationProjection.groupedShape(query)
                ?Optional.of(MetaMaterializationProjection.grouped(query, columns, input.columns()))
                :Optional.<MetaMaterializationProjection.Grouped>empty();
        var projection = grouped.map(MetaMaterializationProjection.Grouped::output)
                .orElseGet(() -> MetaMaterializationProjection.select(query, columns, input.columns()));
        requireCurrent();
        var source = new Source(new Name(table.catalog(), table.schema(), table.table()), catalog.incarnationId(),
                input.uuid());
        return new Input(source, input.snapshot().headRevision(), declaration, projection,input,grouped);
    }

    private Source sourceIdentity(Query query){
        var table=sourceName(query);var name=new Name(table.catalog(),table.schema(),table.table());
        var observed=directory().declarations().stream().filter(row->row.name().equals(name)).findFirst();
        if(observed.isEmpty())return source(query).source();
        var upstream=observed.orElseThrow();
        if(upstream.active().isEmpty()||!access.canSelectTable(name.catalog(),name.schema(),name.table()))throw denied();
        return Source.logical(name,upstream.catalogIncarnation(),upstream.incarnation());
    }

    /** The immutable reader and the private output refer to the same original dependency write. */
    static void requireDependency(MaterializationReaderClient.Request reader, Intent intent) {
        if (reader == null || reader.dependency().isEmpty() || !reader.owner().equals(intent.owner())
                || !reader.acceptanceSha256().equals(intent.acceptanceSha256()) || !reader.scope().equals(intent.scope())
                || !intent.dependency().equals(Optional.of(MaterializationDefinitionClient.DependencySeedBinding.original(reader)))) {
            throw new SecurityException("Changed original dependency pin/subject");
        }
        var dependency = reader.dependency().orElseThrow();
        if (!dependency.downstream().equals(intent.name()) || !dependency.incarnation().equals(intent.incarnation())
                || !dependency.catalogIncarnation().equals(intent.catalogIncarnation()) || dependency.epoch() != intent.epoch()
                || intent.sources().size() != 1 || !intent.sources().get(0).logical()
                || !intent.sources().get(0).name().equals(reader.logical())) {
            throw new SecurityException("Changed dependency destination");
        }
        String definition;
        if (intent.operation() instanceof Seed seed) definition = seed.definitionSha256();
        else if (intent.operation() instanceof MaterializationDefinitionClient.Refresh refresh) definition = refresh.definitionSha256();
        else throw new SecurityException("Unexpected dependency write");
        if (!definition.equals(dependency.definitionSha256())) throw new SecurityException("Changed dependency definition");
    }

    private void selectDependency(Identity id,String digest,long epoch,Optional<String> originalCreate){
        if(id.sources().size()!=1||!id.sources().get(0).logical())return;
        var source=id.sources().get(0);
        var original=new org.pangrova.metastore.client.MaterializationReaderClient.Request(binding.owner(),binding.acceptanceSha256(),scope,source.name());
        var write=originalCreate.isPresent()
                ?new org.pangrova.metastore.client.MaterializationReaderClient.DependencyWrite(id.name(),id.catalog(),id.incarnation(),digest,epoch,originalCreate.orElseThrow())
                :org.pangrova.metastore.client.MaterializationReaderClient.DependencyWrite.refresh(original,id.name(),id.catalog(),id.incarnation(),digest,epoch);
        var exact=new org.pangrova.metastore.client.MaterializationReaderClient.Request(binding.owner(),binding.acceptanceSha256(),scope,source.name(),Optional.of(write));
        if(dependencyReader!=null){if(!dependencyReader.equals(exact))throw denied();return;}
        if (scheduled.isPresent()) {
            scheduled.orElseThrow().attestDependency(context, access.runtime(), exact, deadline, access.workflow());
        } else {
            CoordinatorMetaSqlSessionAdmission.attestDependencyRead(context, access.runtime(), exact, deadline, access.workflow());
        }
        var selected=config.dependencyReader().apply(context,exact).snapshotEvidence().orElseThrow(MetaMaterializationSession::denied);
        if(!(selected.queryPin().orElse(null) instanceof MetaMaterializationNativeRead.Context originalRead)
                ||!originalRead.request.equals(exact)||!originalRead.pin.capture().incarnation().equals(source.logicalIncarnation()))throw denied();
        this.dependencyReader=exact;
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
        if (!definition.groups().equals(context.session().userIdentity().groups().stream().sorted().toList())
                || !(new AntlrSqlParser().parse(definition.sql()) instanceof Query query)) throw denied();
        var published = row.active().map(active -> new Generation(active.id(), active.publishedAt()));
        var status = definition.status(row.epoch(), row.suspended(), row.created(), row.updated(), published,
                row.targetLagOverride());
        if (published.isPresent()) intervalMode(status).ifPresent(mode -> prepareInterval(row, mode, query));
        return prepareGeneration(identity(row), row.digest(), Math.incrementExact(row.epoch()), query,
                Optional.empty());
    }

    /** Use the declaration owner's normalized configuration, including REFRESH_MODE = CDC. */
    static Optional<ChangeSetMode> intervalMode(Status status) {
        var object = status.object();
        if (object.refreshMode() == org.pangrova.materialization.api.enums.RefreshMode.FULL) return Optional.empty();
        var strategy = object.incrementalStrategy().orElse(StrategyId.APPEND_ONLY);
        if (strategy.equals(StrategyId.APPEND_ONLY)) return Optional.of(ChangeSetMode.APPEND_ONLY);
        if (strategy.equals(StrategyId.PARTITION_REPLACE)) return Optional.of(ChangeSetMode.PARTITION_REPLACE);
        if (strategy.equals(StrategyId.AFFECTED_KEY)) return Optional.of(ChangeSetMode.AFFECTED_KEY);
        if (strategy.equals(StrategyId.CDC)) return Optional.of(ChangeSetMode.CDC);
        throw unavailable();
    }

    private void prepareInterval(Declaration row, ChangeSetMode mode, Query query) {
        if (row.sources().size() != 1 || row.sources().get(0).logical()
                || preparedInterval != null || firstSnapshot != null || dependencyReader != null) throw unavailable();
        // The planned grouping selection comes from the original query, never
        // from the request or a caller label. A keyed definition without
        // directly exposed grouping columns fails closed here.
        var grouping=MetaMaterializationIntervalRead.groupingColumns(query);
        MetaMaterializationIntervalRead.requireQualifiedMode(mode,grouping);
        boolean keyed = mode == ChangeSetMode.AFFECTED_KEY || mode == ChangeSetMode.CDC;
        var active=row.active().orElseThrow(MetaMaterializationSession::denied);
        var storage=access.runtime().materializationAuthority();
        // The previous publication identifies the original source. For keyed refresh
        // only a fresh, authorized retained-original read may open its SDK metadata.
        var previous=storage.retained(scope,row.name(),active.id(),deadline,access.workflow());
        var before=previous.selection(1);
        var source=source(query);
        var input = source.declaration().selection().declaration().requireExactDeclaration();
        if (query.where().isPresent() || keyed != source.grouped().isPresent()
                || (!keyed && !source.projection().equals(input.columns()))) throw unavailable();
        var actual=source.originalSource();
        if(!previous.generation().equals(active.id())||!previous.incarnation().equals(row.incarnation())||!before.source().equals(row.sources().get(0).name())
                ||!before.tableUuid().equals(row.sources().get(0).tableUuid())||!source.source().equals(row.sources().get(0))
                || (!keyed && actual.nativeEvidence().isEmpty()) || actual.snapshot().snapshotId() <= 0
                || before.headRevision() >= actual.snapshot().headRevision()) throw unavailable();
        var archive=config.intervalProofReader().orElseThrow(MetaMaterializations::unavailable).archive();
        var catalog=access.catalog(source.source().name().catalog()).orElseThrow(MetaMaterializationSession::denied);
        var descriptor=config.projection().getCatalogDescriptor(catalog.name()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(MetaMaterializationSession::denied);
        if (before.snapshot().isEmpty()) {
            // An empty declaration is evidence of no prior rows, not a readable historical table.
            // The first APPEND is the sole input. Meta must match the original declaration and
            // its committed child again at admission, freeze and publication.
            if ((!keyed && mode != ChangeSetMode.APPEND_ONLY) || before.headRevision() != 1
                    || actual.snapshot().headRevision() != 2
                    || previous.baseGeneration().isPresent() || previous.sources().size() != 1
                    || !before.root().equals(actual.table().location()) || !before.tableUuid().equals(actual.uuid())
                    || actual.nativeEvidence().isEmpty() || actual.membershipSha256().isEmpty()
                    || actual.rowFilter().isPresent() || actual.columns().isEmpty()
                    || actual.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())) throw unavailable();
            try {
                MetaMaterializationIntervalRead.requireFirstSnapshot(actual, mode, grouping, descriptor.properties(),
                        config.secrets(), access, archive, this::requireCurrent);
            } catch (IOException failed) {
                throw failure(failed);
            }
            firstSnapshot = new FirstSnapshot(mode, active.id(), HexFormat.of().formatHex(before.useSha256().toByteArray()),
                    actual.snapshot().snapshotId(), actual.snapshot().headSha256());
            return;
        }
        if (before.snapshot().orElseThrow() == actual.snapshot().snapshotId()) throw unavailable();
        org.pangrova.protocol.catalog.MaterializationGroupedMembership grouped=null;
        if(keyed){
            try{
                grouped=MetaMaterializationIntervalRead.prepareGrouped(mode,active.id(),scope,
                        row.catalogIncarnation(),row.catalogRevision(),source.source().name(),source.source().tableUuid(),
                        before,before.snapshot().orElseThrow(),actual,actual.snapshot().snapshotId(),actual.snapshot().headRevision(),
                        grouping,descriptor.properties(),config.secrets(),access,archive,deadline,this::requireCurrent);
            }catch(IOException failed){throw failure(failed);}
        }
        var request=new Request(binding.owner(),binding.acceptanceSha256(),scope,
                row.name(),row.catalogIncarnation(),row.catalogRevision(),row.incarnation(),row.dynamicTable(),source.source(),
                Math.incrementExact(row.epoch()),previous.wire().getAttempt().getDefinitionRevision(),row.digest(),mode,active.id(),
                HexFormat.of().formatHex(before.useSha256().toByteArray()),before.snapshot().orElseThrow(),actual.snapshot().snapshotId(),
                actual.snapshot().headRevision(),actual.snapshot().headSha256(),grouped);
        if (scheduled.isPresent()) {
            scheduled.orElseThrow().attestInterval(context, access.runtime(), request, deadline, access.workflow());
        } else {
            CoordinatorMetaSqlSessionAdmission.attestMaterializationInterval(
                    context, access.runtime(), request, deadline, access.workflow());
        }
        var intervalClient=storage.intervals();
        var original=intervalClient.acquire(request,deadline,access.workflow());
        if(!original.role(3).tableUuid().equals(active.physicalTableUuid())
                ||!original.role(2).metadata().equals(before.metadata())||!original.role(2).headSha256().equals(HexFormat.of().formatHex(before.headSha256().toByteArray()))
                ||!original.role(1).metadata().revision().equals(actual.metadata())||!original.role(1).metadata().contentSha256().equals(actual.metadataSha256()))
            throw denied();
        try {
            var admitted=MetaMaterializationIntervalRead.plan(original,active,descriptor.sourceDeclaration(),intervalClient,
                    descriptor.properties(),config.secrets(),access,archive,deadline,this::requireCurrent,grouping);
            var plan=admitted.plan();
            if (plan.mode() != mode || !request.equals(admitted.original().request())) throw denied();
            // Reject mismatched key identities and output shapes before reserving a candidate.
            SetQuery refresh;
            if (keyed) {
                var base = admitted.baseSelection().declaration().requireExactDeclaration();
                refresh = MetaMaterializationKeyedQuery.prepare(request, query, source.grouped().orElseThrow(),
                        input.typedColumns(), base.typedColumns(), admitted.grouped());
            } else {
                refresh = ungroupedInterval(query, row.name(), source, plan);
            }
            var selection = new Interval(mode, active.id(), request.beforeRetainedUseSha256(), plan.before(),
                    plan.target(), plan.fingerprint(), request.digest(), admitted.grouped());
            admitted.requireCurrent().run();
            if (scheduled.isPresent()) {
                scheduled.orElseThrow().bindInterval(admitted);
            } else {
                CoordinatorMetaSqlSessionAdmission.bindMaterializationInterval(
                        context.session().sqlSessionAdmission().orElseThrow(), request, plan);
            }
            config.intervalRegistrar().accept(context, admitted);
            preparedInterval = new PreparedInterval(request, selection, refresh);
        }catch(IOException failure){throw failure(failure);}
    }

    /** The already-confirmed CREATE receipt, not the original pre-CREATE query
     * directory read, owns the first private generation. Raft independently
     * rechecks its exact durable claim before every reservation/freeze. */
    private InsertSelectStatement prepareGeneration(Identity id, String digest, long epoch, Query query,
            Optional<String> bootstrap) {
        var logical = id.name();
        selectDependency(id,digest,epoch,bootstrap);
        var source = source(query);
        var intervalRequest = preparedInterval == null ? null : preparedInterval.request();
        if (firstSnapshot != null && (epoch < 2 || bootstrap.isPresent() || intervalRequest != null
                || modeChange != null || dependencyReader != null
                || (firstSnapshot.mode() == ChangeSetMode.APPEND_ONLY) != source.grouped().isEmpty()
                || source.head() != 2 || source.originalSource().nativeEvidence().isEmpty()
                || source.originalSource().snapshot().snapshotId() != firstSnapshot.targetSnapshot()
                || !source.originalSource().snapshot().headSha256().equals(firstSnapshot.targetHeadSha256()))) throw denied();
        if(intervalRequest!=null&&(!source.source().equals(intervalRequest.source())
                ||source.head()!=intervalRequest.targetHeadRevision()||source.originalSource().snapshot().snapshotId()!=intervalRequest.targetSnapshot()
                ||!source.originalSource().snapshot().headSha256().equals(intervalRequest.targetHeadSha256())))
            throw denied();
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
        var originalFull=dependencyReader==null&&intervalRequest==null
                && (source.originalSource().nativeEvidence().isPresent()
                        || source.originalSource().snapshot().emptyDeclarationProof().isPresent())
                ?Optional.of(MetaMaterializationOriginalFullPlan.expected(query,input.selection().declaration().requireExactDeclaration(),source.projection(),source.grouped()))
                :Optional.<org.pangrova.protocol.catalog.MaterializationFullPlan.Expected>empty();
        var decoder=MetaIcebergOriginals.decoder();
        var draft = source.grouped().isPresent()
                ? decoder.prepareGroupedRefresh(input.selection(),input.original(),
                        source.grouped().orElseThrow().columns().stream()
                                .map(column->new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.OutputColumn(
                                        column.name(),column.type())).toList(),root)
                : decoder.prepareRefresh(input.selection(), input.original(), source.projection(), root);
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
            if(originalFull.isPresent()){
                var originalPlan=new MetaMaterializationOriginalFullPlan(intent,input.selection().declaration().requireExactDeclaration(),originalFull.orElseThrow());
                if(scheduled.isPresent())scheduled.orElseThrow().bindOriginalFullPlan(originalPlan);
                else CoordinatorMetaSqlSessionAdmission.bindMaterializationFullPlan(context.session().sqlSessionAdmission().orElseThrow(),originalPlan);
            }
            if(dependencyReader==null&&intervalRequest==null)config.ordinaryWriterRegistrar().accept(context,intent);
        } catch (IOException failed) {
            throw failure(failed);
        }
        requireCurrent();
        return new InsertSelectStatement(
                new Identifier(List.of(logical.catalog(), InternalNamespace.SCHEMA_NAME, table)),
                Optional.empty(), false, preparedInterval == null ? new SetQuery(List.of(query)) : preparedInterval.query());
    }

    private static SetQuery ungroupedInterval(Query query, Name logical, Input source,
            org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.MaterializationInterval plan) {
        // The compiler resolves this logical reference through the original
        // three-role hold, never by exposing the private physical namespace.
        var base=new Query(false,List.of(new org.pangrova.parser.api.ast.AllColumns()),
                List.of(new TableRef(new Identifier(List.of(logical.catalog(),logical.schema(),logical.table())))),
                List.of(),Optional.empty(),List.of(),Optional.empty(),Optional.empty(),List.of(),List.of(),
                Optional.empty(),Optional.empty(),Optional.empty());
        if (plan.mode() == ChangeSetMode.APPEND_ONLY) {
            if (plan.added().isEmpty() || !plan.removed().isEmpty()) throw unavailable();
            return new SetQuery(List.of(base, query));
        }
        if (plan.mode() != ChangeSetMode.PARTITION_REPLACE || plan.changedPartitions().isEmpty()
                || plan.replacementFiles().isEmpty()) throw unavailable();
        var typed = source.declaration().selection().declaration().requireExactDeclaration().typedColumns();
        var partition = org.pangrova.protocol.catalog.MaterializationPartitionComplement.requirePartition(
                plan.changedPartitions(), source.projection());
        if (typed.stream().noneMatch(column -> column.name().equals(partition.column())
                && column.type() == org.pangrova.types.enums.PangrovaType.BIGINT)) throw unavailable();
        var alignment = new org.pangrova.materialization.api.domain.PartitionAlignment(
                org.pangrova.materialization.api.enums.PartitionAlignmentShape.SCAN, List.of(
                new org.pangrova.materialization.api.domain.PartitionAlignment.Column(
                        partition.column(), partition.column(), false)));
        var complement = org.pangrova.materialization.strategy.PartitionReplacementSql
                .unchangedPredicate(plan.changedPartitions(), alignment).orElseThrow(MetaMaterializations::unavailable);
        if (!(new AntlrSqlParser().parse(new AstPrinter().print(base)
                + " WHERE " + complement) instanceof Query unchanged)) throw unavailable();
        return new SetQuery(List.of(unchanged, query));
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
                new UUID(uuid.getLong(), uuid.getLong()), dynamic, List.of(sourceIdentity(bound)));
        var original = new Original(1, identity, new AstPrinter().print(bound),
                context.session().userIdentity().groups().stream().sorted().toList(), lag.toMillis(),
                mode.orElse(null), strategy.orElse(null),0);
        if (!Duration.ofMillis(original.lagMillis()).equals(lag)) throw unavailable();
        original.status(0, false, Instant.EPOCH, Instant.EPOCH, Optional.empty(), Optional.empty());
        var declared = define(original);
        var draft = (Draft) declared.operation();
        var insert = prepareGeneration(identity, draft.digest(), 1L, bound,
                Optional.of(declared.statementSha256()));
        return new CreateBootstrap(
                result(id, "published"), Optional.of(insert));
    }

    /** Explicit original CREATE OR REPLACE. The current generation remains
     * visible until the new verified definition and physical publication are
     * committed together. A missing source never alters the existing head. */
    CreateBootstrap replace(MaterializationId id,Query query,Duration lag,Optional<RefreshMode> mode,
            Optional<IncrementalStrategy> strategy){
        if(scheduled.isPresent()||modeChange!=null||dependencyReader!=null||preparedInterval!=null)throw denied();
        var name=name(id);
        var existing=directory().declarations().stream().filter(value->value.name().equals(name)).findFirst();
        if(existing.isEmpty())return create(id,false,query,lag,mode,strategy,false);
        var row=existing.orElseThrow();
        if(row.dynamicTable()||row.suspended()||row.active().isEmpty()||row.sources().size()!=1||row.sources().get(0).logical()
                ||!access.canManage(ManagedDdl.ALTER,name.catalog(),name.schema())
                ||!access.canManage(ManagedDdl.CREATE_TABLE,name.catalog(),name.schema()))throw denied();
        var previous=original(row);
        if(!previous.groups().equals(context.session().userIdentity().groups().stream().sorted().toList()))throw denied();
        // The replacement currently retains the exact source binding and
        // current scheduler policy; a changed source set or configured lag
        // needs the independent reverse-edge/schedule replacement proof.
        var bound=MetaMaterializationProjection.bind(query,SessionTableNames.defaultCatalog(context.session()),
                SessionTableNames.defaultSchema(context.session()));
        if(!row.sources().equals(List.of(sourceIdentity(bound)))||!Duration.ofMillis(previous.lagMillis()).equals(lag))
            throw unavailable();
        var active=row.active().orElseThrow();
        var retained=access.runtime().materializationAuthority().retained(scope,name,active.id(),deadline,access.workflow());
        if(!retained.incarnation().equals(row.incarnation())||!retained.generation().equals(active.id()))throw denied();
        var replacement=new Original(2,identity(row),new AstPrinter().print(bound),
                previous.groups(),previous.lagMillis(),mode.orElse(null),strategy.orElse(null),
                Math.incrementExact(previous.definitionOrdinal()));
        replacement.status(row.epoch(),false,row.created(),row.updated(),Optional.empty(),row.targetLagOverride());
        var fence=new org.pangrova.metastore.client.MaterializationDefinitionClient.ModeChange(row.digest(),
                retained.wire().getAttempt().getDefinitionRevision(),active.id(),Optional.empty(),true);
        var declared=defineMode(replacement,Math.incrementExact(row.epoch()),fence);
        var draft=(Draft)declared.operation();
        this.modeChange=fence.bind(declared.statementSha256());
        var insert=prepareGeneration(identity(row),draft.digest(),Math.incrementExact(row.epoch()),bound,Optional.empty());
        return new CreateBootstrap(result(id,"definition replaced"),Optional.of(insert));
    }

    CreateBootstrap changeMode(Identifier identifier,boolean dynamic,RefreshMode mode,Optional<IncrementalStrategy> strategy){
        if(scheduled.isPresent()||modeChange!=null||dependencyReader!=null||preparedInterval!=null)throw denied();
        var id=MaterializationDeclarations.object(identifier,context);var name=name(id);
        var row=directory().declarations().stream().filter(value->value.name().equals(name)&&value.dynamicTable()==dynamic)
                .findFirst().orElseThrow(MetaMaterializationSession::missing);
        if(row.suspended()||row.active().isEmpty()||row.sources().size()!=1||row.sources().get(0).logical()
                ||!access.canManage(ManagedDdl.ALTER,name.catalog(),name.schema())||!access.canManage(ManagedDdl.CREATE_TABLE,name.catalog(),name.schema()))throw denied();
        var original=original(row);
        if(!original.groups().equals(context.session().userIdentity().groups().stream().sorted().toList())
                ||!(new AntlrSqlParser().parse(original.sql()) instanceof Query query))throw denied();
        var active=row.active().orElseThrow();
        var retained=access.runtime().materializationAuthority().retained(scope,name,active.id(),deadline,access.workflow());
        if(!retained.incarnation().equals(row.incarnation())||!retained.generation().equals(active.id()))throw denied();
        var replacement=new Original(original.version(),identity(row),original.sql(),original.groups(),
                original.lagMillis(),mode,strategy.orElse(null),original.replacedDefinitionRevision());
        replacement.status(row.epoch(),row.suspended(),row.created(),row.updated(),Optional.empty(),row.targetLagOverride());
        var fence=new org.pangrova.metastore.client.MaterializationDefinitionClient.ModeChange(row.digest(),
                retained.wire().getAttempt().getDefinitionRevision(),active.id(),Optional.empty());
        var declared=defineMode(replacement,Math.incrementExact(row.epoch()),fence);
        var draft=(Draft)declared.operation();
        this.modeChange=fence.bind(declared.statementSha256());
        var insert=prepareGeneration(identity(row),draft.digest(),Math.incrementExact(row.epoch()),query,Optional.empty());
        return new CreateBootstrap(result(id,"refresh mode changed"),Optional.of(insert));
    }

    private Intent defineMode(Original replacement,long epoch,org.pangrova.metastore.client.MaterializationDefinitionClient.ModeChange fence){
        var storage=config.storage().orElseThrow(MetaMaterializations::unavailable);
        var runtime=access.runtime();var provider=runtime.materializationDefinitionProvider().orElseThrow(MetaMaterializations::unavailable);
        try{
            var actor=provider.requireProviderActor(provider.currentProviderActor(deadline,access.workflow()),access.workflow());
            byte[] bytes=JsonMapperFactory.writer().writeValueAsBytes(replacement);String digest=Sha256Digests.sha256Hex(bytes);
            var prepared=storage.prepare(root()+Sha256Digests.sha256Hex(context.queryId())+"/"+digest+".json",bytes,digest,MAX_BYTES);
            var id=replacement.identity();
            var intent=new Intent(binding.owner(),binding.acceptanceSha256(),scope,id.name(),id.catalog(),id.revision(),id.incarnation(),
                    id.dynamic(),id.sources(),epoch,new Draft(prepared.target(),digest,actor),java.util.OptionalLong.empty(),Optional.empty(),
                    Optional.empty(),Optional.empty(),Optional.of(fence));
            CoordinatorMetaSqlSessionAdmission.attestMaterializationModeChange(context,runtime,intent,deadline,access.workflow());
            requireCurrent();
            var authority=runtime.materializationDefinitions();
            MetaSourceObjects.committed(authority.mutateOrResolve(intent,new SourceObjectTransfer.Reserve(),deadline,access.workflow()));
            storage.transfer(prepared,intent,provider,authority,deadline,access.workflow(),this::requireCurrent);
            requireCurrent();return intent;
        }catch(IOException failed){throw failure(failed);}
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
            // Reserve does not move the original publication cut. Pin the
            // exact upstream before committing this new declaration.
            selectDependency(original.identity(),digest,1,Optional.of(intent.statementSha256()));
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
        var dependency=(operation instanceof Seed||operation instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh)
                &&dependencyReader!=null?Optional.of(org.pangrova.metastore.client.MaterializationDefinitionClient.DependencySeedBinding.original(dependencyReader))
                :Optional.<org.pangrova.metastore.client.MaterializationDefinitionClient.DependencySeedBinding>empty();
        var interval=(operation instanceof Seed||operation instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh)
                ? Optional.ofNullable(preparedInterval).map(PreparedInterval::selection) : Optional.<Interval>empty();
        var intent = new Intent(binding.owner(), binding.acceptanceSha256(), scope, id.name(), id.catalog(),
                id.revision(), id.incarnation(), id.dynamic(), id.sources(), epoch, operation, initialLag, bootstrap,interval,dependency,
                Optional.ofNullable(modeChange), Optional.ofNullable(firstSnapshot));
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
        if (action == org.pangrova.metastore.client.MaterializationDefinitionClient.Control.DROP) {
            // The directory is the original current ACL-bound observation, and
            // logical edges name the stable incarnation. This diagnostic may
            // name only readable dependents; the Rust same-cut RESTRICT checks
            // the complete actual reverse graph again, including hidden rows.
            if (!access.canManage(ManagedDdl.DROP, name.catalog(), name.schema())) throw denied();
            var downstream = new java.util.HashMap<UUID,List<Declaration>>();
            for (var declared : directory.declarations())
                for (var source : declared.sources()) if (source.logical())
                    downstream.computeIfAbsent(source.logicalIncarnation(), ignored -> new ArrayList<>()).add(declared);
            var seen = new java.util.HashSet<UUID>();
            var pending = new java.util.ArrayDeque<Declaration>();
            var names = new java.util.TreeSet<String>();
            seen.add(row.incarnation()); pending.add(row);
            while (!pending.isEmpty()) {
                var parent = pending.removeFirst();
                for (var dependent : downstream.getOrDefault(parent.incarnation(),List.of())) {
                    if (!dependent.sources().stream().anyMatch(source -> source.logical()
                            && source.logicalIncarnation().equals(parent.incarnation())
                            && source.catalogIncarnation().equals(parent.catalogIncarnation())
                            && source.name().equals(parent.name()))) throw denied();
                    if (seen.add(dependent.incarnation())) {
                        var target = dependent.name();
                        names.add(target.catalog() + "." + target.schema() + "." + target.table());
                        pending.add(dependent);
                    }
                }
            }
            if (!names.isEmpty())
                throw new PangrovaException(PangrovaErrorCode.MATERIALIZATION_DEPENDENCY_CONFLICT,
                        "Materialization " + name.catalog() + "." + name.schema() + "." + name.table()
                                + " is referenced by " + String.join(", ", names)
                                + "; drop the dependents first or use CASCADE");
        }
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
