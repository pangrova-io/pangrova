package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QualityRuleAuthorityClient;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Committed;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Create;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Intent;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Rule;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Unavailable;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.parser.api.ast.statement.DataQualityStatement;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.governance.QualityRuleStatements;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Definition operations on a Meta-managed Iceberg table. No data or scheduler authority. */
final class MetaQualityRules {
    private static final int PAGE_SIZE = 64;
    private final CoordinatorMetaCatalogAuthority catalogs;
    private final MetaCatalogDeploymentProjection projection;

    private MetaQualityRules(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection) {
        this.catalogs = catalogs;
        this.projection = projection;
    }

    static void register(MetadataExecutionFactory factory, CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection) {
        var tasks = new MetaQualityRules(catalogs, projection);
        factory.registerTask(DataQualityStatement.Create.class, tasks::create);
        factory.registerTask(DataQualityStatement.Drop.class, tasks::drop);
        factory.registerTask(DataQualityStatement.Show.class, tasks::show);
    }

    private Selection select(DataQualityStatement statement, StatementExecutionContext context, boolean mutation) {
        var session = context.session();
        var target = StatementTableTargets.resolve(statement, session);
        var access = catalogs.qualityAccess(session.userIdentity(), session.tenantId(),
                target.catalog(), target.schema(), mutation);
        var catalog = access.catalog(target.catalog()).orElseThrow(() -> rejected(Reason.PERMISSION_DENIED));
        projection.requireCurrent(session.tenantId(), List.of(catalog));
        var principal = session.userIdentity().principal();
        var result = access.runtime().managedIcebergCatalogAuthority().read(session.tenantId(), principal,
                target.catalog(), catalog.incarnationId(), catalog.revision(),
                new ManagedIcebergCatalogAuthorityClient.LoadTable(target.schema(), target.table()),
                access.deadline(), access.workflow());
        if (result instanceof ManagedIcebergCatalogAuthorityClient.ReadUnavailable error) {
            throw rejected(error.reason());
        }
        var table = (ManagedIcebergCatalogAuthorityClient.Observation) result;
        if (!table.value().present() || table.value().tables().size() != 1) throw rejected(Reason.PERMISSION_DENIED);
        var id = UUID.fromString(table.value().tables().get(0).tableUuid());
        var scope = new Scope(session.tenantId(), principal, access.revision(), target.catalog(),
                catalog.incarnationId(), target.schema(), target.table(), id);
        var deadline = earlier(access.deadline(), table.expiresAt());
        access.workflow().limit(deadline);
        access.requireLive();
        return new Selection(scope, catalog.revision(), access, access.runtime().qualityRuleAuthority(), deadline);
    }

    private StatementResult create(DataQualityStatement.Create statement, StatementExecutionContext context) {
        var selected = select(statement, context, true);
        var scope = selected.scope();
        if (statement.schedule().isPresent()) {
            throw new IllegalArgumentException("A scheduled rule requires an active quality execution service");
        }
        var expression = QualityRuleStatements.expression(statement, scope.catalog(), scope.schema(),
                scope.table(), scope.tableUuid());
        var definition = new Create(statement.ruleName(), expression,
                QualityRuleAuthorityClient.Severity.valueOf(statement.severity()),
                statement.message(), statement.schedule());
        var receipt = selected.commit(context, definition).receipt().getQualityRule();
        var rule = new Rule(receipt.getRuleId(), definition, MetaWireCodec.decodeInstant(receipt.getCommittedAt()));
        return QualityRuleStatements.rules(List.of(selected.row(rule)), StatementCategory.DDL);
    }

    private StatementResult drop(DataQualityStatement.Drop statement, StatementExecutionContext context) {
        var selected = select(statement, context, true);
        var original = selected.find(statement.ruleName());
        selected.commit(context, new QualityRuleAuthorityClient.Drop(original.ruleName(), original.ruleId()));
        return QualityRuleStatements.rules(List.of(original), StatementCategory.DDL);
    }

    private StatementResult show(DataQualityStatement.Show statement, StatementExecutionContext context) {
        var rows = select(statement, context, false).list();
        return QualityRuleStatements.rules(rows, StatementCategory.SHOW);
    }

    private record Selection(Scope scope, long revision, CoordinatorMetaCatalogAuthority.Access access,
                             QualityRuleAuthorityClient client, Instant deadline) {
        DataQualityRule row(Rule rule) {
            var definition = rule.definition();
            return new DataQualityRule(rule.ruleId(), definition.name(), scope.catalog(), scope.schema(), scope.table(),
                    definition.expression(), Severity.valueOf(definition.severity().name()),
                    definition.message().orElse(null), true, definition.schedule().orElse(null),
                    rule.createdAt(), rule.createdAt(), new QualityExecutionIdentity(scope.principal(), scope.tenant()),
                    scope.tableUuid());
        }

        DataQualityRule find(String name) {
            access.requireLive();
            var result = client.find(scope, revision, name, deadline, access.workflow());
            if (result instanceof Unavailable error) throw rejected(error.reason());
            access.requireLive();
            var page = (QualityRuleAuthorityClient.Page) result;
            if (page.rows().isEmpty()) throw rejected(Reason.PERMISSION_DENIED);
            return row(page.rows().get(0));
        }

        List<DataQualityRule> list() {
            var rows = new ArrayList<DataQualityRule>();
            var cursor = Optional.<QualityRuleAuthorityClient.Cursor>empty();
            do {
                access.requireLive();
                var result = client.read(scope, revision, cursor, PAGE_SIZE, deadline, access.workflow());
                if (result instanceof Unavailable error) throw rejected(error.reason());
                var page = (QualityRuleAuthorityClient.Page) result;
                access.workflow().limit(page.expiresAt());
                for (var item : page.rows()) rows.add(row(item));
                cursor = page.next();
            } while (cursor.isPresent());
            access.requireLive();
            return List.copyOf(rows);
        }

        Committed commit(StatementExecutionContext context, QualityRuleAuthorityClient.Action action) {
            var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
            var until = earlier(deadline, earlier(binding.admissionExpiry(), binding.owner().anchor().expiresAt()));
            var workflow = access.workflow();
            workflow.limit(until);
            var intent = new Intent(binding.owner(), binding.acceptanceSha256(), scope, action);
            CoordinatorMetaSqlSessionAdmission.attestQualityRule(
                    context.session().sqlSessionAdmission().orElseThrow(), access.runtime().sourceIssuerAuthority(),
                    intent, until, workflow);
            access.requireLive();
            if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
                throw new AccessDeniedException("Quality rule admission changed");
            }
            var result = submitOnce(client, intent, until, workflow);
            access.requireLive();
            return result;
        }
    }

    private static Committed submitOnce(QualityRuleAuthorityClient client, Intent intent,
            Instant deadline, MetaCallDeadline workflow) {
        try {
            var result = client.mutate(intent, deadline, workflow);
            if (result instanceof Committed committed) return committed;
            var error = (Unavailable) result;
            if (error.reason() != Reason.UNAVAILABLE) throw rejected(error.reason());
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) throw failure;
        }
        workflow.requireLive();
        var result = client.resolve(intent, deadline, deadline, workflow);
        if (result instanceof Committed committed) return committed;
        throw rejected(result instanceof Unavailable error ? error.reason() : Reason.UNAVAILABLE);
    }

    private static Instant earlier(Instant a, Instant b) {
        return a.isBefore(b) ? a : b;
    }

    private static PangrovaException rejected(Reason reason) {
        if (reason == Reason.PERMISSION_DENIED) throw new AccessDeniedException("Quality rule access denied");
        return new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                "Quality rule action was not confirmed: " + reason);
    }
}
