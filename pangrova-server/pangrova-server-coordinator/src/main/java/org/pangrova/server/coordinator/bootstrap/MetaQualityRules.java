package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.governance.runtime.quality.ManualQualityMeasurement;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner;
import org.pangrova.server.coordinator.governance.CoordinatorQualityStatements;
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

import java.io.IOException;
import java.time.Instant;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Rule definitions and manual measurements on a Meta-managed Iceberg table. */
final class MetaQualityRules {
    private static final int PAGE_SIZE = 64;
    private final CoordinatorMetaCatalogAuthority catalogs;
    private final MetaCatalogDeploymentProjection projection;

    private final Optional<MetaSourceObjects> storage;
    private final Optional<Consumer<String>> scheduleValidator;
    private final Supplier<CoordinatorQualityQueryRunner.Manual> reads;

    private MetaQualityRules(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
            Optional<MetaSourceObjects> storage, Supplier<CoordinatorQualityQueryRunner.Manual> reads,
            Optional<Consumer<String>> scheduleValidator) {
        this.scheduleValidator = scheduleValidator;
        this.storage = storage;
        this.reads = reads;
        this.catalogs = catalogs;
        this.projection = projection;
    }

    static void register(MetadataExecutionFactory factory, CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection, Optional<MetaSourceObjects> storage,
            Supplier<CoordinatorQualityQueryRunner.Manual> reads,
            Optional<Consumer<String>> scheduleValidator) {
        var tasks = new MetaQualityRules(catalogs, projection, storage, reads, scheduleValidator);
        factory.registerTask(DataQualityStatement.Run.class, tasks::run);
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
        statement.schedule().ifPresent(cron -> scheduleValidator.orElseThrow(
                () -> new IllegalArgumentException("A scheduled rule requires an active quality execution service"))
                .accept(cron));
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

    private StatementResult run(DataQualityStatement.Run statement, StatementExecutionContext context) {
        var binding = MetaScheduledQualityRun.binding(context);
        var objects = storage.orElseThrow(() -> rejected(Reason.UNAVAILABLE));
        var runner = Optional.ofNullable(reads.get()).orElseThrow(() -> rejected(Reason.UNAVAILABLE));
        var initial = select(statement, context, false);
        initial.access().runtime().qualityResultProvider().orElseThrow(() -> rejected(Reason.UNAVAILABLE));
        var scheduled = MetaScheduledQualityRun.from(context);
        var page = scheduled.map(r -> initial.lookup(r.selected().rule().ruleName()))
                .orElseGet(() -> initial.page(Optional.empty()));
        if (page.next().isPresent()) {
            throw new IllegalArgumentException("Quality checks support at most "
                    + QualityMeasurementPayload.MAX_RULES + " rules");
        }
        var rules = page.rows().stream().map(initial::row)
                .sorted(java.util.Comparator.comparingLong(DataQualityRule::ruleId)).toList();
        long revision = page.ruleRevision();
        scheduled.ifPresent(run -> {
            var pinned = run.selected();
            if (!rules.equals(List.of(pinned.rule())) || !pinned.scope().equals(initial.scope())
                    || pinned.catalogRevision() != initial.revision() || pinned.ruleRevision() != revision) {
                throw rejected(Reason.PERMISSION_DENIED);
            }
        });
        if (rules.isEmpty()) return CoordinatorQualityStatements.runResult(List.of());
        var subject = rules.get(0).executionIdentity();
        var payload = ManualQualityMeasurement.execute(context.queryId(), subject, revision, rules, rule ->
                runner.forRule(binding.owner().anchor(), context.session(), rule, revision, request -> {
                    var live = current(statement, context, binding, initial, rule);
                    if (live.ruleRevision() != revision || request.ruleId() != rule.ruleId()
                            || !rule.tableId().equals(request.tableId())) throw rejected(Reason.PERMISSION_DENIED);
                }));
        var fresh = current(statement, context, binding, initial, rules.get(0));
        if (fresh.ruleRevision() != revision) throw rejected(Reason.PERMISSION_DENIED);
        var authority = fresh.selection();
        try {
            var store = new MetaQualityResults(objects, authority.access(), authority.scope(),
                    authority.revision(), authority.deadline());
            var rows = store.publish(context, binding, rules, payload).results();
            scheduled.ifPresent(run -> run.measured(rows.get(0)));
            return CoordinatorQualityStatements.runResult(rows);
        } catch (IOException failure) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Quality result was not confirmed", failure);
        }
    }

    private record Current(Selection selection, long ruleRevision) {}

    private Current current(DataQualityStatement.Run statement, StatementExecutionContext context,
            MetaQueryJournalPublisher.InitialQueryEvent binding, Selection initial, DataQualityRule expected) {
        if (!binding.equals(MetaScheduledQualityRun.binding(context))) {
            throw rejected(Reason.PERMISSION_DENIED);
        }
        var fresh = select(statement, context, false);
        if (!fresh.scope().equals(initial.scope()) || fresh.revision() != initial.revision()) {
            throw rejected(Reason.PERMISSION_DENIED);
        }
        var page = fresh.lookup(expected.ruleName());
        if (!expected.equals(fresh.row(page.rows().get(0)))) throw rejected(Reason.PERMISSION_DENIED);
        return new Current(fresh, page.ruleRevision());
    }

    static DataQualityRule row(Scope scope, Rule rule) {
        var definition = rule.definition();
        return new DataQualityRule(rule.ruleId(), definition.name(), scope.catalog(), scope.schema(), scope.table(),
                definition.expression(), Severity.valueOf(definition.severity().name()),
                definition.message().orElse(null), true, definition.schedule().orElse(null),
                rule.createdAt(), rule.createdAt(), new QualityExecutionIdentity(scope.principal(), scope.tenant()),
                scope.tableUuid());
    }

    private record Selection(Scope scope, long revision, CoordinatorMetaCatalogAuthority.Access access,
                             QualityRuleAuthorityClient client, Instant deadline) {
        DataQualityRule row(Rule rule) {
            return MetaQualityRules.row(scope, rule);
        }

        DataQualityRule find(String name) {
            return row(lookup(name).rows().get(0));
        }

        QualityRuleAuthorityClient.Page lookup(String name) {
            access.requireLive();
            var result = client.find(scope, revision, name, deadline, access.workflow());
            if (result instanceof Unavailable error) throw rejected(error.reason());
            access.requireLive();
            var page = (QualityRuleAuthorityClient.Page) result;
            if (page.rows().isEmpty()) throw rejected(Reason.PERMISSION_DENIED);
            access.workflow().limit(page.expiresAt());
            return page;
        }

        QualityRuleAuthorityClient.Page page(Optional<QualityRuleAuthorityClient.Cursor> cursor) {
            access.requireLive();
            var result = client.read(scope, revision, cursor, PAGE_SIZE, deadline, access.workflow());
            if (result instanceof Unavailable error) throw rejected(error.reason());
            var page = (QualityRuleAuthorityClient.Page) result;
            access.workflow().limit(page.expiresAt());
            access.requireLive();
            return page;
        }

        List<DataQualityRule> list() {
            var rows = new ArrayList<DataQualityRule>();
            var cursor = Optional.<QualityRuleAuthorityClient.Cursor>empty();
            do {
                var page = page(cursor);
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
            if (!binding.equals(MetaScheduledQualityRun.binding(context))) {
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
