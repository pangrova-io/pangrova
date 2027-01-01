package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.execution.WritePolicyObservation;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.dml.DeleteStatement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.catalog.PaimonMutationActions;
import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Reconstruct the exact original foreground DELETE/MERGE; SQL mode alone is not authority. */
record MetaPaimonMutationPolicy(PaimonMutationActions actions, QualifiedTableName target) {
    static MetaPaimonMutationPolicy parse(QueryStateMachine state, QuerySession session, QualifiedTableName target) {
        var admission = session.sqlSessionAdmission().orElseThrow(MetaPaimonMutationPolicy::denied);
        var frozen = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        if (state == null || state.isTerminal() || state.connectorAuthority() != session.queryAuthority().orElseThrow()
                || !state.hasJournalOwnership() || !state.journalGrant().equals(frozen.owner().anchor())
                || !frozen.owner().anchor().executionId().equals(admission.queryId())
                || !frozen.subject().principal().equals(session.userIdentity().principal())
                || !frozen.subject().tenant().equals(session.tenantId())
                || !frozen.acceptanceSha256().equals(state.journalAcceptanceSha256(
                        state.journalEvent(org.pangrova.query.api.enums.QueryState.QUEUED, () -> { throw denied(); })))) throw denied();
        String sql = state.getSql();
        if (sql == null || sql.isBlank()) throw denied();
        return original(sql,target,table -> SessionTableNames.resolveTableRef(table.parts(), session));
    }

    /** Optional planning evidence only. A signed pin and the later SQL write receipt are still independently required. */
    static boolean currentTarget(String sql, QualifiedTableName target, CoordinatorMetaCatalogAuthority.Access access,
            org.pangrova.connector.api.session.ConnectorSession session) {
        if (sql == null) return false;
        var text = sql.stripLeading();
        if (!(text.regionMatches(true,0,"DELETE",0,6) || text.regionMatches(true,0,"MERGE",0,5)
                || text.startsWith("--") || text.startsWith("/*"))) return false;
        var statement = new AntlrSqlParser().parse(sql);
        Identifier name;
        if (statement instanceof DeleteStatement deletion) name=deletion.tableName();
        else if (statement instanceof MergeStatement merge) name=merge.targetTable();
        else return false;
        var resolve = (java.util.function.Function<Identifier,QualifiedTableName>)(t -> QualifiedTableName.resolve(
                t.parts(), session.getCatalog().orElse("default"),session.getSchema().orElse("default")));
        if (!target.equals(resolve.apply(name))) return false;
        var original = original(statement,target,resolve);
        access.requirePaimonMutationPlanning(original);
        return true;
    }

    private static MetaPaimonMutationPolicy original(String sql, QualifiedTableName target,
            java.util.function.Function<Identifier,QualifiedTableName> name) {
        return original(new AntlrSqlParser().parse(sql),target,name);
    }

    private static MetaPaimonMutationPolicy original(org.pangrova.parser.api.ast.Statement statement,QualifiedTableName target,
            java.util.function.Function<Identifier,QualifiedTableName> name) {
        Identifier table;
        PaimonMutationActions actions;
        if (statement instanceof DeleteStatement deletion) {
            table = deletion.tableName();
            actions = new PaimonMutationActions(PaimonFixedWriteMode.PRIMARY_KEY_DELETE, PaimonMutationActions.DELETE);
        } else if (statement instanceof MergeStatement merge) {
            table = merge.targetTable();
            int mask = 0;
            for (var clause : merge.clauses()) {
                if (clause instanceof MergeStatement.MergeClause.WhenMatchedDelete) mask |= PaimonMutationActions.DELETE;
                else if (clause instanceof MergeStatement.MergeClause.WhenMatchedUpdate) mask |= PaimonMutationActions.UPDATE;
                else if (clause instanceof MergeStatement.MergeClause.WhenNotMatchedInsert) mask |= PaimonMutationActions.INSERT;
                else throw denied();
            }
            actions = new PaimonMutationActions(PaimonFixedWriteMode.PRIMARY_KEY_MERGE, mask);
        } else throw denied();
        if (!target.equals(name.apply(table))) throw denied();
        return new MetaPaimonMutationPolicy(actions, target);
    }

    /** The planner uses the full tenant roster. Only a targeted ACL request has a decision bit. */
    boolean canPlan(SourceCatalogAclView.Observation acl) {
        return (!acl.checked() || acl.authorized())
                && acl.findCatalog(target.catalog()).filter(c -> "paimon".equals(c.provider())
                        && "CONNECTOR".equals(c.catalogType()) && "ACTIVE".equals(c.catalogState())).isPresent()
                && acl.canAlterAllTables(target.catalog(), target.schema())
                && acl.canPaimonMutationActions(target.catalog(), target.schema(), actions);
    }

    /** Preflight, allocation and current-parent checks require a positive targeted decision as well. */
    void requirePrivileges(SourceCatalogAclView.Observation acl) {
        if (!acl.authorized() || !canPlan(acl)) throw denied();
    }

    WriteAuthorizationReceipt receipt(String mode, WritePolicyObservation observation) {
        var original = requiredWrites();
        if (!actions.statementMode().equals(mode) || !observation.declaration().table().equals(target)
                || !observation.writePrivileges().equals(original) || observation.declaration().hasGeneratedColumns()
                || observation.synchronousInsert().isPresent() || observation.reads().size() != 1) throw denied();
        var read = observation.reads().get(0);
        if (!read.table().equals(target)) throw denied();
        requireUnmaskedRead(read);
        var evidence = new ArrayList<TablePermission>();
        evidence.add(read);
        for (var requirement : original) evidence.add(new TablePermission(target, Set.of(),
                requirement, AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()));
        return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(evidence,
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(observation.declaration(), List.of()))));
    }

    /** A fixed-PK mutation reads only RAW rows: filters, masks and partial columns fail closed. */
    static void requireUnmaskedRead(DeferredAuthorizationScope.TablePermission read) {
        if (read.privilege() != Privilege.SELECT || read.columns().isEmpty()
                || read.readMode() != AuthorizedReadMode.SECURITY_TRANSFORMED
                || read.observedPolicy().rowFilter().isPresent()
                || !read.observedPolicy().columnMasks().keySet().equals(read.columns())
                || read.observedPolicy().columnMasks().values().stream().anyMatch(Optional::isPresent)) {
            throw denied();
        }
    }

    private EnumSet<Privilege> requiredWrites() {
        var out = EnumSet.noneOf(Privilege.class);
        if (actions.includes(PaimonMutationActions.INSERT)) out.add(Privilege.INSERT);
        if (actions.includes(PaimonMutationActions.UPDATE)) out.add(Privilege.UPDATE);
        if (actions.includes(PaimonMutationActions.DELETE)) out.add(Privilege.DELETE);
        return out;
    }

    private static SecurityException denied() { return new SecurityException("Missing original fixed-PK mutation authority"); }
}
