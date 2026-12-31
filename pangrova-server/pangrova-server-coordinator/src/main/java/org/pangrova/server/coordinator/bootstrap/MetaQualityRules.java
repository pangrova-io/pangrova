package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.governance.api.audit.GovernanceAuditTrail;
import org.pangrova.governance.api.enums.OperationType;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.governance.runtime.quality.ManualQualityMeasurement;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetadataGetRequest;
import org.pangrova.metastore.client.MetadataPageRequest;
import org.pangrova.metastore.client.MetadataWriteRequest;
import org.pangrova.metastore.client.QualityRuleAuthorityClient;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Committed;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Create;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Intent;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Rule;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Unavailable;
import org.pangrova.metastore.client.SelectedMetaScope;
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
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Rule definitions and manual measurements on an authoritative Meta table. */
final class MetaQualityRules {
    private static final Logger LOG = LoggerFactory.getLogger(MetaQualityRules.class);
    private static final int PAGE_SIZE = 64;
    private final CoordinatorMetaCatalogAuthority catalogs;
    private final MetaCatalogDeploymentProjection projection;

    private final Optional<MetaSourceObjects> storage;
    private final Optional<Consumer<String>> scheduleValidator;
    private final Supplier<CoordinatorQualityQueryRunner.Manual> reads;
    private final Optional<GovernanceAuditTrail> audit;

    private MetaQualityRules(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
            Optional<MetaSourceObjects> storage, Supplier<CoordinatorQualityQueryRunner.Manual> reads,
            Optional<Consumer<String>> scheduleValidator, Optional<GovernanceAuditTrail> audit) {
        this.scheduleValidator = scheduleValidator;
        this.storage = storage;
        this.reads = reads;
        this.catalogs = catalogs;
        this.projection = projection;
        this.audit = audit;
    }

    static void register(MetadataExecutionFactory factory, CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection, Optional<MetaSourceObjects> storage,
            Supplier<CoordinatorQualityQueryRunner.Manual> reads,
            Optional<Consumer<String>> scheduleValidator) {
        register(factory, catalogs, projection, storage, reads, scheduleValidator, Optional.empty());
    }

    static void register(MetadataExecutionFactory factory, CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection, Optional<MetaSourceObjects> storage,
            Supplier<CoordinatorQualityQueryRunner.Manual> reads,
            Optional<Consumer<String>> scheduleValidator, Optional<GovernanceAuditTrail> audit) {
        var tasks = new MetaQualityRules(catalogs, projection, storage, reads, scheduleValidator, audit);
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
        var metadata = access.runtime().metadataScope();
        var rules = metadata.qualityRuleAuthority();
        var result = rules.resolveTable(session.tenantId(), principal, access.revision(), target.catalog(),
                catalog.incarnationId(), catalog.revision(), target.schema(), target.table(),
                access.deadline(), access.workflow());
        if (result instanceof Unavailable error) throw rejected(error.reason());
        var table = (QualityRuleAuthorityClient.TableIdentity) result;
        var deadline = earlier(access.deadline(), table.expiresAt());
        access.requireLive();
        return new Selection(table.scope(), catalog.revision(), access, metadata, deadline);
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
        recordAudit("quality-rule-create:" + rule.ruleId(), rule.createdAt(),
                context.session().userIdentity().principal(), OperationType.QUALITY_RULE_CHANGE, scope,
                Map.of(), Map.of("rule_id", Long.toString(rule.ruleId()), "rule_name", definition.name(),
                        "schedule", definition.schedule().orElse("")), "Created data quality rule");
        return QualityRuleStatements.rules(List.of(selected.row(rule)), StatementCategory.DDL);
    }

    private StatementResult drop(DataQualityStatement.Drop statement, StatementExecutionContext context) {
        var selected = select(statement, context, true);
        var original = selected.find(statement.ruleName());
        var committed = selected.commit(context,
                new QualityRuleAuthorityClient.Drop(original.ruleName(), original.ruleId())).receipt()
                .getQualityRule();
        recordAudit("quality-rule-drop:" + original.ruleId(), MetaWireCodec.decodeInstant(committed.getCommittedAt()),
                context.session().userIdentity().principal(), OperationType.QUALITY_RULE_CHANGE, selected.scope(),
                Map.of("rule_id", Long.toString(original.ruleId()), "rule_name", original.ruleName(),
                        "schedule", original.schedule() == null ? "" : original.schedule()),
                Map.of(), "Dropped data quality rule");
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
        if (rules.isEmpty()) return QualityRuleStatements.runResult(List.of());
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
            if (scheduled.isEmpty()) {
                long failed = rows.stream().filter(row -> !row.passed()).count();
                Instant checkedAt = rows.get(0).checkTime() == null ? Instant.now() : rows.get(0).checkTime();
                recordAudit("quality-run:" + context.queryId(), checkedAt,
                        context.session().userIdentity().principal(), OperationType.QUALITY_CHECK_EXECUTION,
                        authority.scope(),
                        Map.of(), Map.of("rules", Long.toString(rows.size()),
                                "rule_ids", rows.stream().map(row -> Long.toString(row.ruleId()))
                                        .collect(java.util.stream.Collectors.joining(",")),
                                "failed_rules", Long.toString(failed)),
                        "Manual data quality check");
            }
            return QualityRuleStatements.runResult(rows);
        } catch (IOException failure) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Quality result was not confirmed", failure);
        }
    }

    private record Current(Selection selection, long ruleRevision) {}

    private void recordAudit(String operationId, Instant timestamp, String actor, OperationType operationType,
            QualityRuleAuthorityClient.Scope scope, Map<String, String> before,
            Map<String, String> after, String details) {
        if (audit.isEmpty()) return;
        try {
            audit.orElseThrow().recordOnce(operationId, timestamp, actor, operationType,
                    scope.catalog() + "." + scope.schema() + "." + scope.table(), before, after, details);
        } catch (RuntimeException failure) {
            LOG.warn("event=quality_audit_record_failed operationId={} error={}", operationId, failure.getMessage());
        }
    }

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
                             SelectedMetaScope metadata, Instant deadline) {
        DataQualityRule row(Rule rule) {
            return MetaQualityRules.row(scope, rule);
        }

        DataQualityRule find(String name) {
            return row(lookup(name).rows().get(0));
        }

        QualityRuleAuthorityClient.Page lookup(String name) {
            access.requireLive();
            var result = metadata.get(MetadataGetRequest.qualityRule(
                    DataQualityRule.GET_SCHEMA, scope, revision, name), deadline, access.workflow());
            if (result instanceof Unavailable error) throw rejected(error.reason());
            access.requireLive();
            var page = (QualityRuleAuthorityClient.Page) result;
            if (page.rows().isEmpty()) throw rejected(Reason.PERMISSION_DENIED);
            access.workflow().limit(page.expiresAt());
            return page;
        }

        QualityRuleAuthorityClient.Page page(Optional<QualityRuleAuthorityClient.Cursor> cursor) {
            access.requireLive();
            var result = metadata.readPage(MetadataPageRequest.qualityRules(
                    DataQualityRule.PAGE_SCHEMA, scope, revision, cursor, PAGE_SIZE), deadline, access.workflow());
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
            var result = submitOnce(metadata, intent, until, workflow);
            access.requireLive();
            return result;
        }
    }

    private static Committed submitOnce(SelectedMetaScope metadata, Intent intent,
            Instant deadline, MetaCallDeadline workflow) {
        var request = MetadataWriteRequest.qualityRuleDefinition(DataQualityRule.WRITE_SCHEMA, intent, deadline);
        try {
            var result = metadata.write(request, workflow);
            if (result instanceof Committed committed) return committed;
            var error = (Unavailable) result;
            if (error.reason() != Reason.UNAVAILABLE) throw rejected(error.reason());
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) throw failure;
        }
        workflow.requireLive();
        var result = metadata.resolveWrite(request, deadline, workflow);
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
