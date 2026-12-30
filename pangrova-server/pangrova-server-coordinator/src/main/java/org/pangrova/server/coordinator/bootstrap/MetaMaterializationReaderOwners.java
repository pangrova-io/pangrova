package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.materialization.MaterializationReadPins;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.time.Clock;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/** Host-local lookup of the exact issued query's pins. The authoritative holds live only in MetaServer. */
final class MetaMaterializationReaderOwners {
    private record Entry(ConnectorQueryAuthority lifetime,MaterializationReadPins pins,
            Optional<org.pangrova.metastore.client.MaterializationReaderClient.Request> dependency,
            Optional<MetaMaterializationIntervalRead.Admitted> interval,
            Optional<org.pangrova.metastore.client.MaterializationDefinitionClient.Intent> ordinaryWriter) { }
    private final ConcurrentHashMap<String, Entry> readers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConcurrentHashMap<
            org.pangrova.connector.api.metadata.table.QualifiedTableName, MetaIcebergEmptyRead>> emptyReaders =
                    new ConcurrentHashMap<>();
    private final CoordinatorMetaCatalogAuthority authority;
    private final MetaCatalogDeploymentProjection projection;
    private final org.pangrova.security.api.secret.SecretResolver secrets;
    private final Function<String, QueryStateMachine> states;
    private final Supplier<MetaQueryJournalPublisher> journal;

    MetaMaterializationReaderOwners(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
            org.pangrova.security.api.secret.SecretResolver secrets, Function<String, QueryStateMachine> states,
            Supplier<MetaQueryJournalPublisher> journal) {
        this.authority = java.util.Objects.requireNonNull(authority);
        this.projection = java.util.Objects.requireNonNull(projection);
        this.secrets = java.util.Objects.requireNonNull(secrets);
        this.states = java.util.Objects.requireNonNull(states);
        this.journal = java.util.Objects.requireNonNull(journal);
    }

    Optional<MaterializationReadPins> planning(ConnectorSession session, OptionalLong revision) {
        // Only the original admitted foreground query owns this placement. Kernel/internal or
        // convenience sessions cannot manufacture a pin using a queryId string.
        if (revision.isEmpty() || session.getQueryAuthority().isEmpty()) return Optional.empty();
        var lifetime = session.getQueryAuthority().orElseThrow();
        var state = states.apply(lifetime.queryId());
        if (state == null || state.connectorAuthority() != lifetime || lifetime.isClosed()
                || !state.hasJournalOwnership() || !state.isOwnedBy(session.getUser())) return Optional.empty();
        String tenant = state.getTenantId();
        if (!tenant.equals(session.getProperties().get("tenant_id"))) throw denied();
        var entry = readers.compute(lifetime.queryId(), (query, existing) -> {
            if (existing != null) {
                if (existing.lifetime() != lifetime) throw denied();
                return existing;
            }
            var access = authority.read(tenant, session.getUser());
            access.requireLive();
            var accepted = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
            var acceptance = state.journalAcceptanceSha256(accepted);
            var actor = MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(), query, access.deadline());
            var owner = new MetaMaterializationReadAuthority(actor, acceptance, revision.getAsLong(), access,
                    access.deadline(), new MetaMaterializationNativeRead(projection, secrets, access),
                    selected -> journal.get().materializationReaderRetirement(selected));
            var pins = new MaterializationReadPins(lifetime, owner.originalOwner(), owner, Clock.systemUTC());
            return new Entry(lifetime,pins,Optional.empty(),Optional.empty(),Optional.empty());
        });
        return Optional.of(entry.pins());
    }

    /** Bind the exact upstream pin to this already accepted private writer; the
     * actual compiler reuses the same host-local entry but may not mint a new pin. */
    org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection dependency(
            org.pangrova.query.dispatch.StatementExecutionContext context,
            org.pangrova.metastore.client.MaterializationReaderClient.Request request){
        if(request.dependency().isEmpty())throw denied();
        var session=context.session();var state=context.stateMachine();
        var lifetime=session.queryAuthority().orElseThrow(MetaMaterializationReaderOwners::denied);
        if(state==null||states.apply(context.queryId())!=state||state.connectorAuthority()!=lifetime||lifetime.isClosed()
                ||!state.hasJournalOwnership()||!state.isOwnedBy(session.userIdentity().principal())||state.isTerminal()
                ||!context.queryId().equals(request.owner().anchor().executionId())
                ||!session.tenantId().equals(request.scope().tenant())||!session.userIdentity().principal().equals(request.scope().principal())
                ||session.publicationRevision().isEmpty()||session.publicationRevision().getAsLong()!=request.scope().minimumPublicationRevision())throw denied();
        var entry=readers.compute(lifetime.queryId(),(execution,existing)->{
            if(existing!=null){if(existing.lifetime()!=lifetime||!existing.dependency().equals(Optional.of(request)))throw denied();return existing;}
            var access=authority.read(session.tenantId(),session.userIdentity().principal());access.requireLive();
            var event=state.journalEvent(QueryState.QUEUED,()->{throw denied();});
            var acceptance=state.journalAcceptanceSha256(event);
            var actual=MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(),execution,access.deadline());
            if(!actual.equals(request.owner())||!acceptance.equals(request.acceptanceSha256())||access.revision()!=request.scope().authorizationRevision())throw denied();
            var owner=new MetaMaterializationReadAuthority(actual,acceptance,request.scope().minimumPublicationRevision(),access,
                    access.deadline(),new MetaMaterializationNativeRead(projection,secrets,access),
                    selected->journal.get().materializationReaderRetirement(selected),Optional.of(request));
            return new Entry(lifetime,new MaterializationReadPins(lifetime,owner.originalOwner(),owner,Clock.systemUTC()),Optional.of(request),Optional.empty(),Optional.empty());
        });
        var source=request.logical();var logical=new org.pangrova.connector.api.metadata.table.QualifiedTableName(source.catalog(),source.schema(),source.table());
        var physical=entry.pins().resolve(logical).orElseThrow(MetaMaterializationReaderOwners::denied);
        return entry.pins().selectPhysical(physical,OptionalLong.empty());
    }

    /** Install only the previously committed and independently verified interval of this original DDL owner. */
    void registerInterval(org.pangrova.query.dispatch.StatementExecutionContext context,
            MetaMaterializationIntervalRead.Admitted admitted){
        var request=admitted.original().request();var state=context.stateMachine();var session=context.session();
        var lifetime=session.queryAuthority().orElseThrow(MetaMaterializationReaderOwners::denied);
        if(state==null||states.apply(context.queryId())!=state||state.connectorAuthority()!=lifetime||lifetime.isClosed()
                ||!state.hasJournalOwnership()||!state.hasJournalPublisher()||state.isTerminal()||!state.isOwnedBy(session.userIdentity().principal())
                ||!context.queryId().equals(request.owner().anchor().executionId())||!session.tenantId().equals(request.scope().tenant())
                ||!session.userIdentity().principal().equals(request.scope().principal())||session.publicationRevision().isEmpty()
                ||session.publicationRevision().getAsLong()!=request.scope().minimumPublicationRevision())throw denied();
        admitted.requireCurrent().run();
        readers.compute(lifetime.queryId(),(execution,existing)->{
            if(existing!=null){
                if(existing.lifetime()!=lifetime||existing.dependency().isPresent()||existing.interval().orElse(null)!=admitted)throw denied();
                return existing;
            }
            var access=authority.read(session.tenantId(),session.userIdentity().principal());access.requireLive();
            var event=state.journalEvent(QueryState.QUEUED,()->{throw denied();});
            var acceptance=state.journalAcceptanceSha256(event);
            var actual=MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(),execution,access.deadline());
            if(!actual.equals(request.owner())||!acceptance.equals(request.acceptance())||access.revision()!=request.scope().authorizationRevision())throw denied();
            var original=new MetaMaterializationIntervalPlanning(admitted,selected->journal.get().materializationReaderRetirement(selected));
            return new Entry(lifetime,new MaterializationReadPins(lifetime,original.originalOwner(),original,Clock.systemUTC()),
                    Optional.empty(),Optional.of(admitted),Optional.empty());
        });
        admitted.requireCurrent().run();
    }

    /** Register exactly the persisted frozen ordinary source of a private writer, before Native compilation. */
    void registerOrdinaryWriter(org.pangrova.query.dispatch.StatementExecutionContext context,
            org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent){
        var session=context.session();var state=context.stateMachine();
        var lifetime=session.queryAuthority().orElseThrow(MetaMaterializationReaderOwners::denied);
        Runnable requireOwner=()->{
            if(state==null||states.apply(context.queryId())!=state||state.connectorAuthority()!=lifetime||lifetime.isClosed()
                    ||!state.hasJournalOwnership()||!state.hasJournalPublisher()||state.isTerminal()||!state.isOwnedBy(session.userIdentity().principal())
                    ||!intent.owner().anchor().equals(state.journalGrant())||!context.queryId().equals(intent.owner().anchor().executionId())
                    ||!intent.scope().tenant().equals(session.tenantId())||!intent.scope().principal().equals(session.userIdentity().principal())
                    ||session.publicationRevision().isEmpty()||session.publicationRevision().getAsLong()!=intent.scope().minimumPublicationRevision())
                throw denied();
            var frozen=MetaScheduledMaterializationRun.from(context).map(run->{run.original(context);return run.refresh();})
                    .orElseGet(()->CoordinatorMetaSqlSessionAdmission.requireRefresh(session.sqlSessionAdmission().orElseThrow()));
            if(!intent.equals(frozen))throw denied();
        };
        requireOwner.run();
        readers.compute(lifetime.queryId(),(execution,existing)->{
            if(existing!=null){
                if(existing.lifetime()!=lifetime||existing.dependency().isPresent()||existing.interval().isPresent()
                        ||!existing.ordinaryWriter().equals(Optional.of(intent)))throw denied();
                return existing;
            }
            var access=authority.read(session.tenantId(),session.userIdentity().principal());access.requireLive();
            var event=state.journalEvent(QueryState.QUEUED,()->{throw denied();});
            var acceptance=state.journalAcceptanceSha256(event);
            var actual=MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(),execution,access.deadline());
            if(!actual.equals(intent.owner())||!acceptance.equals(intent.acceptanceSha256())||access.revision()!=intent.scope().authorizationRevision())throw denied();
            var original=new MetaMaterializationOrdinaryWriterPlanning(intent,access,requireOwner,
                    selected->journal.get().materializationReaderRetirement(selected));
            return new Entry(lifetime,new MaterializationReadPins(lifetime,original.originalOwner(),original,Clock.systemUTC()),
                    Optional.empty(),Optional.empty(),Optional.of(intent));
        });
        requireOwner.run();
    }

    /** The native DML compiler can reuse only its own actual accepted private
     * refresh's no-snapshot source. The Meta read rechecks live owner + original
     * acceptance every time, not merely a process-local saved schema. */
    Optional<org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection> emptyPlanning(
            ConnectorSession session,org.pangrova.connector.api.metadata.table.QualifiedTableName table,
            org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot catalog,
            CoordinatorMetaCatalogAuthority.Access access) {
        if (session.getQueryAuthority().isEmpty()) return Optional.empty();
        var lifetime=session.getQueryAuthority().orElseThrow();
        var state=states.apply(lifetime.queryId());
        if (state==null || state.connectorAuthority()!=lifetime || lifetime.isClosed() || state.isTerminal()
                || !state.hasJournalOwnership() || !state.hasJournalPublisher() || !state.isOwnedBy(session.getUser())
                || !state.getTenantId().equals(access.tenant()) || !session.getUser().equals(access.principal())
                || state.getSql()==null) return Optional.empty();
        var statement=new org.pangrova.parser.syntax.AntlrSqlParser().parse(state.getSql());
        if (!(statement instanceof org.pangrova.parser.api.ast.CreateDynamicTableStatement
                || statement instanceof org.pangrova.parser.api.ast.CreateContinuousQueryStatement
                || statement instanceof org.pangrova.parser.api.ast.CreateMaterializedViewStatement
                || statement instanceof org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement
                || statement instanceof org.pangrova.parser.api.ast.statement.AlterDynamicTableStatement dt
                        && dt.action() instanceof org.pangrova.parser.api.ast.statement.AlterDynamicTableAction.Refresh
                || statement instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewStatement mv
                        && mv.action() instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewAction.Refresh)) {
            return Optional.empty();
        }
        var perQuery=emptyReaders.computeIfAbsent(lifetime.queryId(),ignored->new ConcurrentHashMap<>());
        var original=perQuery.computeIfAbsent(table,key->{
            var accepted=state.journalEvent(QueryState.QUEUED,()->{throw denied();});
            var acceptance=state.journalAcceptanceSha256(accepted);
            var owner=MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(),lifetime.queryId(),access.deadline());
            return MetaIcebergEmptyRead.select(lifetime,owner,acceptance,key,catalog,access,projection,secrets).orElse(null);
        });
        if (original==null) return Optional.empty();
        var binding=original.recheck(access,lifetime);
        return Optional.of(new org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection(binding,original));
    }

    MaterializationReadPins.Pin pin(ConnectorQueryAuthority lifetime, SelectedTableRead selected) {
        var entry = readers.get(lifetime.queryId());
        if (entry == null || entry.lifetime() != lifetime || lifetime.isClosed() || entry.interval().isPresent()||entry.ordinaryWriter().isPresent()) throw denied();
        return entry.pins().pinForTask(selected);
    }

    // Only the real execution retirement listener removes this host-local index.
    // The server's same-CAS terminal/drain path owns the actual hold release.
    void retire(String query) {
        readers.remove(query);
        emptyReaders.remove(query);
    }

    private static org.pangrova.security.api.exception.AccessDeniedException denied() {
        return new org.pangrova.security.api.exception.AccessDeniedException("Missing original materialization reader owner");
    }
}
