package org.pangrova.coordinator.materialization;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.MaterializationStatus;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.authorization.AccessControl;

/** Authorizes the fresh status SQL surfaces; planning publication visibility is unchanged. */
final class MaterializationStatusReader {

    private final MaterializationRepository repository;
    private final AccessControl accessControl;

    MaterializationStatusReader(MaterializationRepository repository, AccessControl accessControl) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.accessControl = Objects.requireNonNull(accessControl, "accessControl");
    }

    StatementResult all(StatementExecutionContext context) {
        var authorizer = authorizer(context);
        var statuses = repository.listStatuses(MaterializationKernelFactory.tenant(context)).stream()
                .filter(status -> authorizer.mayRead(status.object().id()))
                .toList();
        return MaterializationStatusRows.result("name", statuses, StatementCategory.SHOW);
    }

    StatementResult published(StatementExecutionContext context, MaterializationKind kind,
            Optional<String> pattern) {
        var authorizer = authorizer(context);
        var statuses = repository.listStatuses(MaterializationKernelFactory.tenant(context)).stream()
                .filter(status -> status.object().kind() == kind)
                .filter(MaterializationStatus::readablePublication)
                .filter(status -> authorizer.mayRead(status.object().id()))
                .filter(status -> pattern.isEmpty()
                        || matchesLike(status.object().id().name().toString(), pattern.orElseThrow()))
                .toList();
        return MaterializationStatusRows.result(nameColumn(kind), statuses, StatementCategory.DYNAMIC_TABLE);
    }

    StatementResult describe(StatementExecutionContext context, MaterializationKind kind, MaterializationId object,
            java.util.function.Supplier<CoordinatorMaterializationPlanner> planner) {
        authorizer(context).requireRead(object, MaterializationKernelFactory.principal(context));
        var status = readableStatus(kind, object);
        var head = status.published().orElseThrow();
        var actor = context.session().userIdentity();
        var observed = repository.findDefinition(object, head.definitionRevision())
                .filter(definition -> actor != null && actor.principal().equals(definition.definer().name())
                        && actor.groups().equals(definition.definerGroups()))
                .flatMap(definition -> planner.get().observeExactCurrent(definition, kind, head.sources()));
        authorizer(context).requireRead(object, MaterializationKernelFactory.principal(context));
        var current = readableStatus(kind, object);
        var freshness = MaterializationSourceFreshness.resolve(status, current, observed);
        return MaterializationStatusRows.result(nameColumn(kind), List.of(current),
                StatementCategory.DYNAMIC_TABLE, freshness);
    }

    private MaterializationStatus readableStatus(MaterializationKind kind, MaterializationId object) {
        return repository.findStatus(object)
                .filter(value -> value.object().kind() == kind)
                .filter(MaterializationStatus::readablePublication)
                .orElseThrow(() -> MaterializationException.notFound(object.canonicalName()));
    }

    private CoordinatorMaterializationAuthorizer authorizer(StatementExecutionContext context) {
        return new CoordinatorMaterializationAuthorizer(context.session(), accessControl);
    }

    private static String nameColumn(MaterializationKind kind) {
        return switch (kind) {
            case DYNAMIC_TABLE -> "dt_name";
            case MATERIALIZED_VIEW -> "mv_name";
        };
    }

    private static boolean matchesLike(String value, String pattern) {
        StringBuilder regex = new StringBuilder();
        int literalStart = 0;
        for (int i = 0; i < pattern.length(); i++) {
            char current = pattern.charAt(i);
            if (current == '%' || current == '_') {
                if (i > literalStart) {
                    regex.append(java.util.regex.Pattern.quote(pattern.substring(literalStart, i)));
                }
                regex.append(current == '%' ? ".*" : ".");
                literalStart = i + 1;
            }
        }
        if (literalStart < pattern.length()) {
            regex.append(java.util.regex.Pattern.quote(pattern.substring(literalStart)));
        }
        return value.matches(regex.toString());
    }
}
