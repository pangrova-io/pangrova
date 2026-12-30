package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.server.coordinator.bootstrap.MetaQueryJournalPublisher.InitialQueryEvent;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FrozenAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.dispatch.StatementExecutionContext;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * Real production Meta prerequisite chain for a durable SQL session SET:
 * exact live execution anchor + fresh Coordinator root-actor enrollment +
 * SourceAuthority role4 read of the accepted FreezeQuery for the same query id, session
 * revision and effective properties. The source authority's SET mutation
 * separately requires the query journal accepted record and qualified journal
 * provider policy; those are never inferred or synthesized here.
 */
final class CoordinatorMetaSqlSessionAdmission implements MetaSqlSessionStore.SetAdmission {
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);

    /** Exact original query owner and frozen SourceAuthority admission for one session revision. */
    record Admitted(SourceCatalogIntentCodec.DdlOwner ddlOwner, FrozenAdmission admission,
            Instant deadline, SqlSessionAdmission selection, Foreground foreground) {
        Admitted(SourceCatalogIntentCodec.DdlOwner ddlOwner, FrozenAdmission admission,
                Instant deadline, SqlSessionAdmission selection) {
            this(ddlOwner, admission, deadline, selection, null);
        }

        void bind(SqlSessionAdmission selected, String acceptanceSha256, UUID eventId, int maximumEventBytes) {
            var expected = org.pangrova.metastore.client.QueryJournalIntentCodec
                    .eventAcceptanceSha256(admission.admissionSha256(), eventId);
            if (!Sha256Digests.equalSha256(expected, acceptanceSha256)) {
                throw new IllegalArgumentException("Journal event differs from the frozen SQL admission");
            }
            var binding = new InitialQueryEvent(ddlOwner, eventId, admission.admittedAt().toEpochMilli(),
                    acceptanceSha256, admission.original().issuer().owner(), admission.expiresAt(), maximumEventBytes);
            selected.bindAcceptedQuery(new Original(selection, admission, deadline, binding, foreground));
        }
    }

    static InitialQueryEvent initialQueryEvent(SqlSessionAdmission selected) {
        return original(selected).binding;
    }

    static String sourceAdmission(SqlSessionAdmission selected, SourceCatalogIntentCodec.DdlOwner expected) {
        var original = original(selected);
        if (original.foreground == null || !original.binding.owner().equals(expected)
                || !original.request.query().equals(selected.queryId())) {
            throw new SecurityException("Changed foreground admission for original source task");
        }
        original.foreground.requireCurrent().run();
        return original.commitment;
    }

    static void requireOriginal(org.pangrova.parser.api.ast.Statement statement, StatementExecutionContext context) {
        String sql = context.stateMachine().getSql();
        if (sql == null || !statement.equals(new org.pangrova.parser.syntax.AntlrSqlParser().parse(sql))) {
            throw new SecurityException("Managed DDL differs from the admitted SQL");
        }
    }

    /** Bind DDL to the admitted identity, owner and immutable initial event across every mutation. */
    static InitialQueryEvent requireDdl(StatementExecutionContext context) {
        var session = context.session();
        var selection = session.sqlSessionAdmission().orElseThrow(
                () -> new SecurityException("DDL requires an authenticated SQL session"));
        var binding = initialQueryEvent(selection);
        var state = context.stateMachine();
        var admitted = state.journalEvent(QueryState.QUEUED, () -> {
            throw new IllegalStateException("Missing initial DDL event");
        });
        if (!context.queryId().equals(selection.queryId()) || !context.queryId().equals(session.queryId())
                || !binding.owner().anchor().executionId().equals(context.queryId())
                || !binding.owner().anchor().equals(state.journalGrant())
                || !binding.acceptanceSha256().equals(state.journalAcceptanceSha256(admitted))
                || !binding.subject().tenant().equals(session.tenantId())
                || !binding.subject().principal().equals(session.userIdentity().principal())) {
            throw new SecurityException("DDL differs from its original execution");
        }
        return binding;
    }

    private static Original original(SqlSessionAdmission selected) {
        return selected.acceptedQuery().filter(Original.class::isInstance).map(Original.class::cast)
                .orElseThrow(() -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
    }

    /** Only the original authenticated SQL session can attest the exact new descriptor. */
    static String attestCatalog(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            SourceCatalogIntentCodec.CatalogIntent draft, Instant expires, MetaCallDeadline workflow) {
        return attestDdl(selection, client, draft.owner(), draft.tenant(), draft.principal(), draft.queryId(),
                SourceCatalogIntentCodec.statementSha256(draft), expires, workflow);
    }

    static void attestMembership(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.TenantMembershipClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Tenant membership admission changed");
        }
        attestDdl(selection, client, intent.owner(), intent.tenant(), intent.actor(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    static void attestPrivilege(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.PrivilegeAuthorityClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Privilege admission changed");
        }
        attestDdl(selection, client, intent.owner(), intent.tenant(), intent.actor(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    static void attestIcebergSeed(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.OrdinaryIcebergSeedClient.Intent seed,
            Instant expires, MetaCallDeadline workflow) {
        var permit = ManagedIcebergCatalogIntentCodec.ddlPermit(seed.prepared());
        if (!initialQueryEvent(selection).acceptanceSha256().equals(permit.acceptanceSha256())
                || !permit.owner().equals(seed.owner())) {
            throw new SecurityException("Iceberg seed differs from the original CREATE admission");
        }
        attestDdl(selection, client, seed.owner(), seed.prepared().tenant(), seed.prepared().principal(),
                seed.owner().anchor().executionId(), seed.statementSha256(), expires, workflow);
    }

    static void attestIcebergDdl(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            ManagedIcebergCatalogIntentCodec.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        var permit = ManagedIcebergCatalogIntentCodec.ddlPermit(intent);
        if (!initialQueryEvent(selection).acceptanceSha256().equals(permit.acceptanceSha256())) {
            throw new SecurityException("Iceberg DDL admission changed");
        }
        var statement = ManagedIcebergCatalogIntentCodec.ddlStatementSha256(intent);
        attestDdl(selection, client, permit.owner(), intent.tenant(), intent.principal(),
                permit.owner().anchor().executionId(), statement, expires, workflow);
    }

    static void attestLanceNamespace(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.LanceNamespaceClient.Intent intent, Instant expires,
            MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Lance namespace admission changed");
        }
        var name = intent.original().name();
        attestDdl(selection, client, intent.owner(), name.tenant(), name.principal(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    static void attestOssBtree(StatementExecutionContext context,org.pangrova.parser.api.ast.statement.CreateIndexStatement ddl,
            org.pangrova.metastore.client.LanceOfficialBtreeSource.Logical expected,SourceIssuerAuthorityClient client,
            Instant expires,MetaCallDeadline workflow) {
        requireOriginal(ddl,context);
        var binding=requireDdl(context);var n=expected.name();
        var table=org.pangrova.query.session.SessionTableNames.resolveTableRef(ddl.tableName().parts(),context.session());
        if(!binding.owner().equals(expected.owner()) || !binding.acceptanceSha256().equals(expected.acceptance()) ||
                !binding.subject().tenant().equals(n.tenant()) || !binding.subject().principal().equals(n.principal()) ||
                !ddl.indexName().equals(expected.index()) || !ddl.columnNames().equals(List.of("id")) ||
                !"BTREE".equalsIgnoreCase(ddl.indexType()) || ddl.force() || ddl.ifNotExists() ||
                !ddl.properties().equals(java.util.Map.of("storage","format","snapshot",Long.toString(expected.version()))) ||
                !table.catalog().equals(n.catalog()) || !table.schema().equals(n.schema()) || !table.table().equals(n.table()))
            throw new SecurityException("OSS B-tree lookup differs from its original CREATE INDEX");
        attestDdl(context.session().sqlSessionAdmission().orElseThrow(),client,expected.owner(),n.tenant(),n.principal(),
                context.queryId(),expected.statementSha256(),expires,workflow);
    }

    static void attestLance(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.LanceDeclarationClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Lance CREATE admission changed");
        }
        attestDdl(selection, client, intent.owner(), intent.source().tenant(), intent.actor(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    static void attestPrivateDataset(SqlSessionAdmission selection, SourceIssuerAuthorityClient client, String statement,
            Instant expires, MetaCallDeadline workflow) {
        var binding = initialQueryEvent(selection);
        attestDdl(selection, client, binding.owner(), binding.subject().tenant(), binding.subject().principal(),
                selection.queryId(), statement, expires, workflow);
    }

    static void attestPaimon(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.PaimonCatalogClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Paimon CREATE admission changed");
        }
        attestDdl(selection, client, intent.owner(), intent.tenant(), intent.actor(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    static void attestIndex(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.IndexAuthorityClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Index admission changed");
        }
        var scope = intent.directory().scope();
        attestDdl(selection, client, intent.owner(), scope.tenant(), scope.principal(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    static java.util.Optional<org.pangrova.metastore.client.MaterializationDefinitionClient.Intent> refresh(
            SqlSessionAdmission selection) {
        return original(selection).materialization.get() == null ? java.util.Optional.empty()
                : java.util.Optional.of(requireRefresh(selection));
    }

    static org.pangrova.metastore.client.MaterializationDefinitionClient.Intent requireRefresh(
            SqlSessionAdmission selection) {
        var admitted = original(selection);
        var intent = admitted.materialization.get();
        if (intent == null || !admitted.binding.owner().equals(intent.owner())
                || !admitted.binding.acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Missing original materialization selection");
        }
        return intent;
    }

    static void bindMaterializationFullPlan(SqlSessionAdmission selection,MetaMaterializationOriginalFullPlan originalPlan){
        var admitted=original(selection);
        if(!requireRefresh(selection).equals(originalPlan.intent())||!admitted.fullMaterializationPlan.compareAndSet(null,originalPlan))
            throw new SecurityException("Changed original private full-refresh definition");
    }

    static MetaMaterializationOriginalFullPlan requireMaterializationFullPlan(SqlSessionAdmission selection,
            org.pangrova.metastore.client.MaterializationDefinitionClient.Intent expected){
        var plan=original(selection).fullMaterializationPlan.get();
        if(plan==null||!plan.intent().equals(expected)||!requireRefresh(selection).equals(expected))
            throw new SecurityException("Missing original private full-refresh definition");
        return plan;
    }

    /** Before a private writer can acquire an upstream generation, attest only
     * its exact original dependency selection. CREATE reuses its already signed Draft. */
    static void attestDependencyRead(StatementExecutionContext context,CoordinatorMetaRuntime runtime,
            org.pangrova.metastore.client.MaterializationReaderClient.Request reader,Instant expires,MetaCallDeadline workflow){
        var selection=context.session().sqlSessionAdmission().orElseThrow();var admitted=original(selection);
        var dependency=reader.dependency().orElseThrow();
        if(!admitted.binding.owner().equals(reader.owner())||!admitted.binding.acceptanceSha256().equals(reader.acceptanceSha256())
                ||!selection.queryId().equals(context.queryId())||context.stateMachine().getSql()==null)throw new SecurityException("Changed original dependency query owner");
        var statement=new org.pangrova.parser.syntax.AntlrSqlParser().parse(context.stateMachine().getSql());
        if(dependency.epoch()==1){
            var create=admitted.materializationCreate.get();
            if(!(statement instanceof org.pangrova.parser.api.ast.CreateDynamicTableStatement
                    ||statement instanceof org.pangrova.parser.api.ast.CreateContinuousQueryStatement
                    ||statement instanceof org.pangrova.parser.api.ast.CreateMaterializedViewStatement)
                    ||create==null||!(create.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Draft draft)
                    ||!create.name().equals(dependency.downstream())||!create.incarnation().equals(dependency.incarnation())
                    ||!create.catalogIncarnation().equals(dependency.catalogIncarnation())||!draft.digest().equals(dependency.definitionSha256())
                    ||!create.statementSha256().equals(dependency.originalSubjectSha256())||create.sources().stream().noneMatch(source->source.logical()&&source.name().equals(reader.logical())))
                throw new SecurityException("Dependency differs from original CREATE draft");
            verifiedAdmission(selection,runtime.sourceIssuerAuthority(),reader.owner(),reader.scope().tenant(),reader.scope().principal(),
                    context.queryId(),expires,workflow,admitted.foreground);
        }else{
            org.pangrova.parser.api.ast.Identifier target;
            if(statement instanceof org.pangrova.parser.api.ast.statement.AlterDynamicTableStatement alter
                    &&alter.action() instanceof org.pangrova.parser.api.ast.statement.AlterDynamicTableAction.Refresh)target=alter.name();
            else if(statement instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewStatement alter
                    &&alter.action() instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewAction.Refresh)target=alter.name();
            else if(statement instanceof org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement refresh)target=refresh.name();
            else throw new SecurityException("Only the original materialization REFRESH owns this dependency selection");
            var qualified=org.pangrova.coordinator.materialization.MaterializationDeclarations.object(target,context).name().parts();
            var requested=new org.pangrova.metastore.client.MaterializationAuthorityClient.Name(qualified.get(0),qualified.get(1),qualified.get(2));
            if(!requested.equals(dependency.downstream()))throw new SecurityException("Changed downstream logical identity");
            // digest() also checks the canonical immutable dependency subject.
            reader.digest();
            attestDdl(selection,runtime.sourceIssuerAuthority(),reader.owner(),reader.scope().tenant(),reader.scope().principal(),context.queryId(),
                    dependency.originalSubjectSha256(),expires,workflow);
        }
        if(!admitted.materializationDependency.compareAndSet(null,reader))throw new SecurityException("Dependency owner was already attested");
    }

    private static void requireOriginalMaterializationDependency(Original admitted,org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent){
        var reader=admitted.materializationDependency.get();
        if(reader==null||reader.dependency().isEmpty()||!reader.owner().equals(intent.owner())||!reader.acceptanceSha256().equals(intent.acceptanceSha256())
                ||!reader.scope().equals(intent.scope())||intent.dependency().isEmpty()||!intent.dependency().orElseThrow().equals(
                        org.pangrova.metastore.client.MaterializationDefinitionClient.DependencySeedBinding.original(reader)))throw new SecurityException("Changed original dependency pin/subject");
        var dependency=reader.dependency().orElseThrow();
        if(!dependency.downstream().equals(intent.name())||!dependency.incarnation().equals(intent.incarnation())
                ||!dependency.catalogIncarnation().equals(intent.catalogIncarnation())||dependency.epoch()!=intent.epoch()
                ||intent.sources().size()!=1||!intent.sources().get(0).logical()||!intent.sources().get(0).name().equals(reader.logical()))throw new SecurityException("Changed dependency destination");
        String definition;
        if(intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Seed seed)definition=seed.definitionSha256();
        else if(intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh refresh)definition=refresh.definitionSha256();
        else throw new SecurityException("Unexpected dependency write");
        if(!definition.equals(dependency.definitionSha256()))throw new SecurityException("Changed dependency definition");
    }

    static void attestMaterializationInterval(StatementExecutionContext context,CoordinatorMetaRuntime runtime,
            org.pangrova.metastore.client.MaterializationIntervalClient.Request request,Instant expires,MetaCallDeadline workflow){
        var selection=context.session().sqlSessionAdmission().orElseThrow();
        var admitted=original(selection);
        var current=requireDdl(context);
        if(!current.owner().equals(request.owner())||!current.acceptanceSha256().equals(request.acceptance())
                ||context.session().publicationRevision().orElseThrow()!=request.scope().minimumPublicationRevision())
            throw new SecurityException("Changed original interval statement");
        var statement=new org.pangrova.parser.syntax.AntlrSqlParser().parse(context.stateMachine().getSql());
        org.pangrova.parser.api.ast.Identifier target;
        boolean dynamic;
        if(statement instanceof org.pangrova.parser.api.ast.statement.AlterDynamicTableStatement alter
                &&alter.action() instanceof org.pangrova.parser.api.ast.statement.AlterDynamicTableAction.Refresh){target=alter.name();dynamic=true;}
        else if(statement instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewStatement alter
                &&alter.action() instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewAction.Refresh){target=alter.name();dynamic=false;}
        else if(statement instanceof org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement refresh){target=refresh.name();dynamic=false;}
        else throw new SecurityException("Only the original materialization REFRESH may retain an interval");
        var name=org.pangrova.coordinator.materialization.MaterializationDeclarations.object(target,context).name().parts();
        if(dynamic!=request.dynamic()||!request.name().equals(new org.pangrova.metastore.client.MaterializationAuthorityClient.Name(
                name.get(0),name.get(1),name.get(2)))||admitted.intervalPreparation.get()!=null)
            throw new SecurityException("Changed original interval target");
        attestDdl(selection,runtime.sourceIssuerAuthority(),request.owner(),request.scope().tenant(),request.scope().principal(),
                context.queryId(),request.digest(),expires,workflow);
        if(!admitted.intervalPreparation.compareAndSet(null,request))throw new SecurityException("Original interval already attested");
    }

    static void bindMaterializationInterval(SqlSessionAdmission selection,
            org.pangrova.metastore.client.MaterializationIntervalClient.Request request,
            org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.MaterializationInterval plan){
        var admitted=original(selection);
        if(!request.equals(admitted.intervalPreparation.get())||request.mode()!=plan.mode()
                ||request.beforeSnapshot()!=plan.before()||request.targetSnapshot()!=plan.target()
                ||!admitted.intervalPlan.compareAndSet(null,plan))throw new SecurityException("Changed original native SDK interval");
    }

    private static void requireOriginalMaterializationInterval(Original admitted,
            org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent){
        var preparation=admitted.intervalPreparation.get();var plan=admitted.intervalPlan.get();
        if(preparation==null||plan==null||!preparation.matches(intent)||intent.interval().isEmpty()
                ||!intent.interval().orElseThrow().exactSdkIntervalSha256().equals(plan.fingerprint()))
            throw new SecurityException("Missing original retained SDK interval preparation");
    }

    static void attestMaterializationModeChange(StatementExecutionContext context,CoordinatorMetaRuntime runtime,
            org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent,Instant expires,MetaCallDeadline workflow){
        var selection=context.session().sqlSessionAdmission().orElseThrow();var admitted=original(selection);
        if(intent.modeChange().isEmpty()||intent.modeChange().orElseThrow().originalStatementSha256().isPresent()
                ||!(intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Draft)
                ||!admitted.binding.owner().equals(intent.owner())||!admitted.binding.acceptanceSha256().equals(intent.acceptanceSha256()))
            throw new SecurityException("Missing original mode-change draft");
        var parsed=new org.pangrova.parser.syntax.AntlrSqlParser().parse(context.stateMachine().getSql());
        org.pangrova.parser.api.ast.Identifier name;boolean dynamic;
        boolean replacement=intent.modeChange().orElseThrow().definitionReplacement();
        if(replacement&&parsed instanceof org.pangrova.parser.api.ast.CreateMaterializedViewStatement create
                &&create.orReplace()&&!create.ifNotExists()){name=create.name();dynamic=false;}
        else if(!replacement&&parsed instanceof org.pangrova.parser.api.ast.statement.AlterDynamicTableStatement alter
                &&alter.action() instanceof org.pangrova.parser.api.ast.statement.AlterDynamicTableAction.SetRefreshMode){name=alter.name();dynamic=true;}
        else if(!replacement&&parsed instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewStatement alter
                &&alter.action() instanceof org.pangrova.parser.api.ast.statement.AlterMaterializedViewAction.SetRefreshMode){name=alter.name();dynamic=false;}
        else throw new SecurityException("The original accepted CREATE OR REPLACE or SET REFRESH_MODE must match its typed transition");
        var parts=org.pangrova.coordinator.materialization.MaterializationDeclarations.object(name,context).name().parts();
        if(dynamic!=intent.dynamicTable()||!intent.name().equals(new org.pangrova.metastore.client.MaterializationAuthorityClient.Name(parts.get(0),parts.get(1),parts.get(2)))
                ||admitted.materializationMode.get()!=null)throw new SecurityException("Changed original SET REFRESH_MODE target");
        attestDdl(selection,runtime.sourceIssuerAuthority(),intent.owner(),intent.scope().tenant(),intent.scope().principal(),
                context.queryId(),intent.statementSha256(),expires,workflow);
        if(!admitted.materializationMode.compareAndSet(null,intent))throw new SecurityException("Mode replacement already attested");
    }

    private static void requireOriginalModeChange(Original owner,org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent){
        var mode=owner.materializationMode.get();
        if(mode==null||mode.modeChange().isEmpty()||!(mode.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Draft draft)
                ||!mode.owner().equals(intent.owner())||!mode.acceptanceSha256().equals(intent.acceptanceSha256())
                ||!mode.scope().equals(intent.scope())||!mode.name().equals(intent.name())||!mode.catalogIncarnation().equals(intent.catalogIncarnation())
                ||mode.catalogRevision()!=intent.catalogRevision()||!mode.incarnation().equals(intent.incarnation())||mode.dynamicTable()!=intent.dynamicTable()
                ||!mode.sources().equals(intent.sources())||mode.epoch()!=intent.epoch()
                ||!mode.modeChange().orElseThrow().bind(mode.statementSha256()).equals(intent.modeChange().orElseThrow()))
            throw new SecurityException("Changed original mode replacement");
        String digest;
        if(intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Seed seed)digest=seed.definitionSha256();
        else if(intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh refresh)digest=refresh.definitionSha256();
        else throw new SecurityException("Mode replacement requires its actual FULL seed");
        if(!draft.digest().equals(digest))throw new SecurityException("Changed original verified replacement definition");
    }

    static void attestMaterialization(SqlSessionAdmission selection, CoordinatorMetaRuntime runtime,
            org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        var admitted = original(selection);
        if (!admitted.binding.acceptanceSha256().equals(intent.acceptanceSha256())
                || !admitted.binding.owner().equals(intent.owner())) {
            throw new SecurityException("Materialization admission changed");
        }
        Runnable attest = () -> {
            if(intent.modeChange().isPresent()){
                requireOriginalModeChange(admitted,intent);
                verifiedAdmission(selection,runtime.sourceIssuerAuthority(),intent.owner(),intent.scope().tenant(),intent.scope().principal(),
                        selection.queryId(),expires,workflow,admitted.foreground);
            }else if(intent.interval().isPresent()){
                requireOriginalMaterializationInterval(admitted,intent);
                verifiedAdmission(selection,runtime.sourceIssuerAuthority(),intent.owner(),intent.scope().tenant(),intent.scope().principal(),
                        selection.queryId(),expires,workflow,admitted.foreground);
            } else if(intent.dependency().isPresent()){
                requireOriginalMaterializationDependency(admitted,intent);
                if(intent.bootstrapCreateSha256().isPresent())requireOriginalMaterializationCreate(admitted,intent);
                verifiedAdmission(selection,runtime.sourceIssuerAuthority(),intent.owner(),intent.scope().tenant(),intent.scope().principal(),
                        selection.queryId(),expires,workflow,admitted.foreground);
            } else if (intent.bootstrapCreateSha256().isPresent()) {
                // CREATE has already attested the sole immutable query subject.
                // Check its exact saved DDL and revalidate the original admission;
                // the server separately requires the applied original claim.
                requireOriginalMaterializationCreate(admitted, intent);
                verifiedAdmission(selection, runtime.sourceIssuerAuthority(), intent.owner(),
                        intent.scope().tenant(), intent.scope().principal(), selection.queryId(),
                        expires, workflow, admitted.foreground);
            } else {
                attestDdl(selection, runtime.sourceIssuerAuthority(), intent.owner(), intent.scope().tenant(),
                        intent.scope().principal(), intent.owner().anchor().executionId(),
                        intent.statementSha256(), expires, workflow);
            }
        };
        if (intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh) {
            if (intent.bootstrapCreateSha256().isPresent()||intent.dependency().isPresent()||intent.interval().isPresent()||intent.modeChange().isPresent()) attest.run();
            workflow.limit(expires);
            admitted.materialization.freeze(intent, () -> {
                if (!intent.statementSha256().equals(admitted.seed.get())) {
                    throw new SecurityException("Missing original private metadata reservation");
                }
                var result = runtime.materializationAuthority().freeze(intent, expires, workflow);
                workflow.requireLive();
                return result;
            });
        } else {
            if (intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Seed
                    && !admitted.seed.compareAndSet(null, intent.statementSha256())) {
                throw new SecurityException("Private metadata reservation was already attempted");
            }
            attest.run();
            if (intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Draft
                    && !admitted.materializationCreate.compareAndSet(null, intent)) {
                throw new SecurityException("CREATE definition was already attested");
            }
        }
    }

    private static void requireOriginalMaterializationCreate(Original admitted,
            org.pangrova.metastore.client.MaterializationDefinitionClient.Intent intent) {
        var create = admitted.materializationCreate.get();
        if (create == null
                || !(create.operation() instanceof
                        org.pangrova.metastore.client.MaterializationDefinitionClient.Draft draft)
                || create.epoch() != 0 || intent.epoch() != 1
                || !create.owner().equals(intent.owner())
                || !create.acceptanceSha256().equals(intent.acceptanceSha256())
                || !create.scope().equals(intent.scope()) || !create.name().equals(intent.name())
                || !create.catalogIncarnation().equals(intent.catalogIncarnation())
                || create.catalogRevision() != intent.catalogRevision()
                || !create.incarnation().equals(intent.incarnation())
                || create.dynamicTable() != intent.dynamicTable() || !create.sources().equals(intent.sources())
                || !create.statementSha256().equals(intent.bootstrapCreateSha256().orElseThrow())) {
            throw new SecurityException("First generation differs from the original CREATE");
        }
        String definition;
        if (intent.operation() instanceof org.pangrova.metastore.client.MaterializationDefinitionClient.Seed seed) {
            definition = seed.definitionSha256();
        } else if (intent.operation() instanceof
                org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh refresh) {
            definition = refresh.definitionSha256();
        } else {
            throw new SecurityException("Unexpected CREATE bootstrap operation");
        }
        if (!draft.digest().equals(definition)) throw new SecurityException("CREATE definition digest changed");
    }

    static void attestStream(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.StreamDefinitionClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Stream admission changed");
        }
        attestDdl(selection, client, intent.owner(), intent.scope().tenant(), intent.scope().principal(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    static void attestPaimon(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.PaimonCatalogClient.AddColumn intent,
            Instant expires, MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Paimon ALTER admission changed");
        }
        attestDdl(selection, client, intent.owner(), intent.previous().tenant(),
                intent.previous().actor(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    static void attestQualityRule(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.QualityRuleAuthorityClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        if (!initialQueryEvent(selection).acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Quality rule admission changed");
        }
        attestDdl(selection, client, intent.owner(), intent.scope().tenant(), intent.scope().principal(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    private record BlobPlan(org.pangrova.metastore.client.SourceTaskIntentCodec.Plan plan,java.util.UUID table,long acl){}
    static void attestBlobTaskPlan(SqlSessionAdmission selection,CoordinatorMetaRuntime runtime,
            org.pangrova.metastore.client.SourceTaskIntentCodec.Plan plan,java.util.UUID table,long acl,
            Instant deadline,MetaCallDeadline workflow) {
        var original=original(selection);
        var frozen=new BlobPlan(plan,table,acl);
        var owner=plan.owner();var actor=owner.source();
        if(!owner.coordinator().equals(original.binding.owner()) || !owner.admissionSha256().equals(original.commitment)
                || !actor.tenant().equals(original.binding.subject().tenant()) || !owner.principal().equals(original.binding.subject().principal())
                || original.materialization.get()!=null || acl<=0)throw new SecurityException("Foreign Blob task plan");
        synchronized(original.blobPlan) {
            var prior=original.blobPlan.get();
            if(prior!=null && !prior.equals(frozen))throw new SecurityException("Original Blob task plan changed");
            if(prior==null){
                attestDdl(selection,runtime.sourceIssuerAuthority(),owner.coordinator(),actor.tenant(),owner.principal(),
                        selection.queryId(),plan.commitment(),deadline,workflow);
                original.blobPlan.set(frozen);
            }else verifiedAdmission(selection,runtime.sourceIssuerAuthority(),owner.coordinator(),actor.tenant(),owner.principal(),
                    selection.queryId(),deadline,workflow,original.foreground);
        }
    }

    static SourceIssuerIntentCodec.Issuer attestWriteQuality(SqlSessionAdmission selection,
            CoordinatorMetaRuntime runtime, org.pangrova.metastore.client.WriteQualityRules.Original gate,
            Instant expires, MetaCallDeadline workflow) {
        var original = original(selection);
        if (!original.binding.acceptanceSha256().equals(gate.acceptanceSha256())) {
            throw new SecurityException("Write quality admission changed");
        }
        var scope = gate.scope();
        var current = publicationGuard(original, runtime, scope, expires, workflow);
        var blob=original.blobPlan.get();
        if(blob!=null){
            var owner=blob.plan().owner();var source=owner.source();
            if(!gate.owner().equals(owner.coordinator())||!scope.principal().equals(owner.principal())
                    ||!scope.tableUuid().equals(blob.table())||scope.authorizationRevision()!=blob.acl()
                    ||!scope.tenant().equals(source.tenant())||!scope.catalog().equals(source.catalog())
                    ||!scope.schema().equals(source.schema())||!scope.table().equals(source.table())
                    ||!scope.catalogIncarnation().equals(source.deploymentIncarnation())
                    ||gate.catalogRevision()!=source.deploymentRevision()||gate.expectedHeadRevision()!=owner.baseHeadRevision())
                throw new SecurityException("Original Blob quality owner changed");
            verifiedAdmission(selection,runtime.sourceIssuerAuthority(),gate.owner(),scope.tenant(),scope.principal(),
                    selection.queryId(),expires,workflow,current);
            return original.request.issuer();
        }
        if (original.materialization.get() != null) {
            // A refresh already owns this query's immutable subject. Revalidate its
            // original issuer and admission instead of trying to attest a second statement.
            requireRefresh(selection).requireWriteTarget(gate);
            verifiedAdmission(selection, runtime.sourceIssuerAuthority(), gate.owner(), scope.tenant(),
                    scope.principal(), selection.queryId(), expires, workflow, current);
            return original.request.issuer();
        }
        attest(selection, runtime.sourceIssuerAuthority(), gate.owner(), scope.tenant(), scope.principal(),
                selection.queryId(), gate.statementSha256(), expires, workflow, current);
        return original.request.issuer();
    }

    /**
     * Worker execution can outlive the initial membership read. Revalidate at the selected
     * authorization revision within the publication budget, preserving the authenticated request.
     */
    private static Foreground publicationGuard(Original original, CoordinatorMetaRuntime runtime,
            org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope scope,
            Instant expires, MetaCallDeadline workflow) {
        if (original.foreground == null || !(original.foreground.requireCurrent()
                instanceof MetaQueryJournalLifecycle.AdmissionGuard admission)) {
            throw new SecurityException("Quality publication requires the authenticated foreground admission");
        }
        admission.identity().run();
        var membership = new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireTenantReady)
                .resolve(scope.principal(), scope.tenant(), java.util.OptionalLong.of(scope.authorizationRevision()),
                        expires, workflow);
        return new Foreground(original.foreground.verifiedAt(), admission.forPublication(membership));
    }

    static void attestQualityResult(SqlSessionAdmission selection, CoordinatorMetaRuntime runtime,
            org.pangrova.metastore.client.QualityResultAuthorityClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        var original = original(selection);
        if (!original.binding.acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Quality result admission changed");
        }
        var scope = intent.scope();
        var current = publicationGuard(original, runtime, scope, expires, workflow);
        attest(selection, runtime.sourceIssuerAuthority(), intent.owner(), scope.tenant(), scope.principal(),
                intent.owner().anchor().executionId(),
                org.pangrova.metastore.client.QualityResultAuthorityClient.statementSha256(intent),
                expires, workflow, current);
    }

    static void attestSemantic(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            SemanticDefinitionAuthorityClient.Intent intent, Instant expires, MetaCallDeadline workflow) {
        var binding = initialQueryEvent(selection);
        if (!binding.acceptanceSha256().equals(intent.acceptanceSha256())) {
            throw new SecurityException("Semantic View admission changed");
        }
        attestDdl(selection, client, intent.owner(), intent.scope().tenant(), intent.scope().principal(),
                intent.queryId(), SemanticDefinitionAuthorityClient.statementSha256(intent), expires, workflow);
    }

    static void attestExternal(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            org.pangrova.metastore.client.ExternalRegistrationClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        attestDdl(selection, client, intent.owner(), intent.scope().tenant(), intent.scope().principal(),
                intent.owner().anchor().executionId(), intent.statementSha256(), expires, workflow);
    }

    private static String attestDdl(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            SourceCatalogIntentCodec.DdlOwner owner, String tenant, String principal, String queryId,
            String statement, Instant expires, MetaCallDeadline workflow) {
        return attest(selection, client, owner, tenant, principal, queryId, statement, expires, workflow,
                original(selection).foreground);
    }

    private static String attest(SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            SourceCatalogIntentCodec.DdlOwner owner, String tenant, String principal, String queryId,
            String statement, Instant expires, MetaCallDeadline workflow, Foreground guard) {
        var issuer = original(selection).request.issuer();
        var selected = verifiedAdmission(selection, client, owner, tenant, principal,
                queryId, expires, workflow, guard);
        var subject = client.issueSubject(issuer, selected, guard.verifiedAt(), expires,
                statement, expires, workflow);
        if (!(subject instanceof SourceIssuerAuthorityClient.SubjectCommitted committed)) {
            throw new SecurityException("DDL subject was not attested");
        }
        return committed.attestationSha256();
    }

    private static SourceIssuerAuthorityClient.VerifiedAdmission verifiedAdmission(
            SqlSessionAdmission selection, SourceIssuerAuthorityClient client,
            SourceCatalogIntentCodec.DdlOwner owner, String tenant, String principal, String queryId,
            Instant expires, MetaCallDeadline workflow, Foreground guard) {
        var original = original(selection);
        var issuer = original.request.issuer();
        if (guard == null || !original.binding.owner().equals(owner)
                || !issuer.owner().equals(new Owner(tenant, principal))
                || !queryId.equals(selection.queryId())) {
            throw new SecurityException("Missing original DDL admission");
        }
        guard.requireCurrent().run();
        var current = client.currentIssuerActor(expires, workflow);
        if (!issuer.equals(client.requireIssuerActor(issuer.owner(), current, workflow))) {
            throw new SecurityException("DDL issuer has changed");
        }
        var response = client.readAdmission(original.request, original.deadline, expires, workflow);
        if (!(response instanceof SourceIssuerAuthorityClient.VerifiedAdmission selected)
                || !original.commitment.equals(selected.admission().admissionSha256())) {
            throw new SecurityException("DDL requires the live original admission");
        }
        guard.requireCurrent().run();
        return selected;
    }

    /** The dispatching session must still hold its original foreground proof. */
    private record Foreground(Instant verifiedAt, Runnable requireCurrent) {}

    private static final class Original extends SqlSessionAdmission.OriginalQuery {
        private final FreezeQuery request;
        private final Instant deadline;
        private final String commitment;

        private final java.util.concurrent.atomic.AtomicReference<BlobPlan> blobPlan=new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicReference<String> seed =
                new java.util.concurrent.atomic.AtomicReference<>();
        private final MetaRefreshAdmission materialization = new MetaRefreshAdmission();
        private final java.util.concurrent.atomic.AtomicReference<org.pangrova.metastore.client.MaterializationIntervalClient.Request> intervalPreparation=
                new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicReference<org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.MaterializationInterval> intervalPlan=
                new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicReference<MetaMaterializationOriginalFullPlan> fullMaterializationPlan=
                new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicReference<org.pangrova.metastore.client.MaterializationDefinitionClient.Intent> materializationMode=
                new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicReference<org.pangrova.metastore.client.MaterializationReaderClient.Request> materializationDependency=
                new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicReference<
                org.pangrova.metastore.client.MaterializationDefinitionClient.Intent> materializationCreate =
                new java.util.concurrent.atomic.AtomicReference<>();
        private final InitialQueryEvent binding;
        private final Foreground foreground;

        private Original(SqlSessionAdmission selection, FrozenAdmission admission, Instant deadline,
                InitialQueryEvent binding, Foreground foreground) {
            super(selection, admission.original().query(),
                    SourceIssuerIntentCodec.scopedRequestCommitment(admission.original()));
            this.binding = binding;
            this.foreground = foreground;
            this.request = admission.original();
            this.deadline = deadline;
            this.commitment = admission.admissionSha256();
        }
    }

    /** The SET path can only look up an already frozen original. */
    @FunctionalInterface
    interface QueryAdmissionReader {
        FrozenAdmission read(FreezeQuery original, Instant originalDeadline, Instant statusDeadline);
    }

    static QueryAdmissionReader issuerClient(SourceIssuerAuthorityClient client) {
        Objects.requireNonNull(client, "client");
        return (original, originalDeadline, statusDeadline) -> {
            var workflow = MetaCallDeadline.start(statusDeadline, MAX_CALL_TIMEOUT);
            var actor = client.currentIssuerActor(statusDeadline, workflow);
            var issuer = client.requireIssuerActor(original.issuer().owner(), actor, workflow);
            if (!issuer.equals(original.issuer())) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            var result = client.readAdmission(original, originalDeadline, statusDeadline, workflow);
            client.requireIssuerActor(issuer.owner(), actor, workflow);
            return live(result, workflow);
        };
    }

    private static FrozenAdmission live(SourceIssuerAuthorityClient.AdmissionResult result,
            MetaCallDeadline workflow) {
        if (result instanceof SourceIssuerAuthorityClient.VerifiedAdmission verified) {
            verified.requireLive(workflow);
            return verified.admission();
        }
        if (result instanceof SourceIssuerAuthorityClient.Rejected rejected) {
            if (rejected.reason() == SourceAuthorityUnavailable.Reason.CONFLICT) {
                throw new SqlSessionException(SqlSessionFailureReason.REVISION_CONFLICT);
            }
            MetaSqlSessionStore.requireSourceCapacity(rejected.reason());
        }
        throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
    }

    private final MetaQueryOwner process;
    private final Function<String, Optional<ExecutionAnchor>> anchors;
    private final QueryAdmissionReader reader;

    CoordinatorMetaSqlSessionAdmission(MetaQueryOwner process,
            Function<String, Optional<ExecutionAnchor>> anchors, QueryAdmissionReader reader) {
        this.process = Objects.requireNonNull(process, "process");
        this.anchors = Objects.requireNonNull(anchors, "anchors");
        this.reader = Objects.requireNonNull(reader, "reader");
    }

    @Override
    public SourceCatalogIntentCodec.DdlOwner admit(QuerySession session, SqlSessionState.Mutation mutation) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(mutation, "mutation");
        var admitted = session.sqlSessionAdmission().orElseThrow(
                () -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
        var selection = admitted.state().selection();
        var owner = admitted.state().owner();
        String queryId = admitted.queryId();
        if (!queryId.equals(session.queryId()) || !queryId.equals(mutation.operationId())
                || !selection.equals(mutation.expected())) {
            throw new SqlSessionException(SqlSessionFailureReason.MUTATION_CONFLICT);
        }
        if (!owner.equals(new SqlSessionState.Owner(session.tenantId(),
                session.userIdentity() == null ? null : session.userIdentity().principal()))) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        Instant now = Instant.now();
        var anchor = anchors.apply(queryId)
                .filter(candidate -> candidate.executionId().equals(queryId))
                .filter(candidate -> candidate.expiresAt().isAfter(now))
                .orElseThrow(() -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
        Instant deadline = now.plus(CALL_TIMEOUT).truncatedTo(ChronoUnit.MICROS);
        var ddlOwner = process.requireOwner(anchor, queryId, deadline);
        var original = original(admitted);
        var request = original.request;
        if (!request.issuer().owner().equals(new Owner(owner.tenantId(), owner.principal()))
                || !request.query().equals(queryId)
                || !request.origin().equals(new SourceIssuerIntentCodec.Session(
                        selection.sessionId(), selection.revision()))
                || !request.rawRequestSha256().equals(admitted.rawRequestFingerprint())
                || !request.effectiveProperties().equals(properties(admitted.effectiveProperties()))) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        FrozenAdmission selected;
        try {
            selected = reader.read(request, original.deadline, deadline);
        } catch (SqlSessionException | QueryRejectedException failure) {
            throw failure;
        } catch (StatusRuntimeException failure) {
            throw MetaSqlSessionStore.sessionRpcFailure(failure);
        } catch (RuntimeException failure) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        if (!selected.original().equals(request)
                || !selected.admissionSha256().equals(original.commitment)
                || !selected.expiresAt().isAfter(Instant.now())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        return ddlOwner;
    }

    /** Only a new journal acceptance can issue a FreezeQuery. */
    static Admitted freeze(MetaQueryOwner process, SourceIssuerAuthorityClient client,
            SqlSessionAdmission admitted, ExecutionAnchor anchor, Instant deadline, Runnable requireCurrent) {
        var ddlOwner = process.requireOwner(anchor, admitted.queryId(), deadline);
        var owner = admitted.state().owner();
        var selection = admitted.state().selection();
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        FreezeQuery query;
        try {
            var actor = client.currentIssuerActor(deadline, workflow);
            var issuer = client.requireIssuerActor(new Owner(owner.tenantId(), owner.principal()), actor, workflow);
            query = new FreezeQuery(issuer, admitted.queryId(),
                    new SourceIssuerIntentCodec.Session(selection.sessionId(), selection.revision()),
                    admitted.rawRequestFingerprint(), properties(admitted.effectiveProperties()));
        } catch (StatusRuntimeException failure) {
            throw MetaSqlSessionStore.sessionRpcFailure(failure);
        } catch (IllegalStateException | IllegalArgumentException failure) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        requireCurrent.run();
        var foreground = new Foreground(Instant.now(), requireCurrent);
        try {
            var frozen = live(client.freeze(query, deadline, workflow), workflow);
            if (!frozen.original().equals(query) || !frozen.expiresAt().isAfter(Instant.now())) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            return new Admitted(ddlOwner, frozen, deadline, admitted, foreground);
        } catch (SqlSessionException | QueryRejectedException failure) {
            throw failure;
        } catch (StatusRuntimeException failure) {
            throw MetaSqlSessionStore.sessionRpcFailure(failure);
        } catch (RuntimeException failure) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
    }

    static List<Property> properties(java.util.Map<String, String> effectiveProperties) {
        var ordered = new ArrayList<Property>(PropertyName.values().length);
        for (PropertyName name : PropertyName.values()) {
            String key = switch (name) {
                case CATALOG -> "catalog";
                case SCHEMA -> "schema";
                case TIMEZONE -> "timezone";
                case LOCALE -> "locale";
            };
            if (effectiveProperties.containsKey(key)) {
                ordered.add(new Property(name, effectiveProperties.get(key)));
            }
        }
        for (String key : effectiveProperties.keySet()) {
            if (!java.util.Set.of("catalog", "schema", "timezone", "locale").contains(key)) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
        }
        return List.copyOf(ordered);
    }
}
