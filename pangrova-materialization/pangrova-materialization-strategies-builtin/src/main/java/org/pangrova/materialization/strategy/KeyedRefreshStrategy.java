package org.pangrova.materialization.strategy;

import org.pangrova.connector.api.enums.AffectedKeyScalarType;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.PartitionAlignmentShape;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.api.refresh.RefreshStrategy;
import org.pangrova.materialization.api.refresh.StrategyCompatibility;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/** Common bounded recomputation of connector-proven changed groups from the complete target. */
abstract class KeyedRefreshStrategy implements RefreshStrategy {

    private final ChangeSetMode mode;
    private final RefreshKind refreshKind;
    private final String planVersion;
    private final String alias;

    KeyedRefreshStrategy(ChangeSetMode mode, RefreshKind refreshKind, String planVersion, String alias) {
        this.mode = mode;
        this.refreshKind = refreshKind;
        this.planVersion = planVersion;
        this.alias = alias;
    }

    private static final int MAX_KEYS = 512;
    private static final int MAX_SQL_CHARS = RefreshSql.MAX_INLINE_MEMBERSHIP_SQL_CHARS;

    @Override
    public StrategyId id() {
        return refreshKind.strategyId();
    }

    @Override
    public RefreshKind kind() {
        return refreshKind;
    }

    @Override
    public StrategyCompatibility validate(RefreshContext context) {
        return baseProblem(context)
                .or(() -> proofProblem(context))
                .or(() -> groupingProblem(context))
                .map(StrategyCompatibility::incompatible)
                .orElseGet(StrategyCompatibility::supported);
    }

    private static Optional<String> baseProblem(RefreshContext context) {
        if (context.baseGeneration().isEmpty()
                || context.baseGeneration().orElseThrow().state() != GenerationState.PUBLISHED) {
            return Optional.of("Affected-key requires a published base generation");
        }
        Generation base = context.baseGeneration().orElseThrow();
        if (base.definitionRevision() != context.definition().revision()
                || !base.sourceVector().snapshots().keySet().equals(context.sourceVector().snapshots().keySet())
                || context.sourceVector().snapshots().size() != 1) {
            return Optional.of("Affected-key requires the same single-source definition and base generation");
        }
        return Optional.empty();
    }

    private Optional<String> proofProblem(RefreshContext context) {
        SourceRef source = source(context);
        ChangeSetPlan plan = context.changeSets().get(source);
        if (plan == null || plan.mode() != mode || plan.affectedKeys().isEmpty()
                || !plan.source().equals(source) || context.changeProof().isEmpty()) {
            return Optional.of("Affected-key requires an exact typed connector proof");
        }
        var base = context.baseGeneration().orElseThrow().sourceVector().snapshotOf(source).orElseThrow();
        var target = context.sourceVector().snapshotOf(source).orElseThrow();
        if (!plan.fromSnapshot().equals(base) || !plan.toSnapshot().equals(target)
                || base.isEmptySource() || target.isEmptySource() || !base.pinnable() || !target.pinnable()
                || !target.policyFingerprint().equals(
                        context.definition().policySnapshot().fingerprints().get(source))) {
            return Optional.of("Affected-key proof endpoints differ from the retained base and target");
        }
        String expected = plan.affectedKeys().orElseThrow().fingerprint(mode, source,
                context.definition().object().tenant().value(), base, target);
        if (!Sha256Digests.equalSha256(expected, plan.planFingerprint())
                || !matchesProof(plan, context.changeProof().orElseThrow())) {
            return Optional.of("Affected-key proof does not bind the exact membership plan");
        }
        return Optional.empty();
    }

    private static Optional<String> groupingProblem(RefreshContext context) {
        if (context.partitionAlignment().shape() != PartitionAlignmentShape.AGGREGATE) {
            return Optional.of("Affected-key requires a single-source local grouping aggregate");
        }
        var membership = context.changeSets().get(source(context)).affectedKeys().orElseThrow();
        for (var field : membership.fields()) {
            var mapping = context.partitionAlignment().columnFor(field.name());
            if (mapping.isEmpty() || !mapping.orElseThrow().groupingKey()
                    || !matchesOutputType(context, mapping.orElseThrow().outputColumn(), field.type())) {
                return Optional.of("Affected-key field " + field.name() + " is not a directly exposed typed group key");
            }
        }
        if (membership.keys().size() > MAX_KEYS) {
            return Optional.of("Affected-key membership exceeds the bounded SQL strategy limit");
        }
        if (selection(membership, context.partitionAlignment()).isEmpty()) {
            return Optional.of("Affected-key predicate exceeds the bounded SQL strategy limit");
        }
        return Optional.empty();
    }

    private static boolean matchesOutputType(RefreshContext context, String output,
            AffectedKeyScalarType type) {
        return context.definition().outputSchema().columns().stream()
                .filter(column -> column.name().equals(output))
                .anyMatch(column -> {
                    String sqlType = column.typeName().toUpperCase(Locale.ROOT);
                    return switch (type) {
                        case BOOLEAN -> sqlType.equals("BOOLEAN");
                        case INTEGER -> sqlType.equals("INTEGER") || sqlType.equals("INT");
                        case LONG -> sqlType.equals("BIGINT");
                        case DATE -> sqlType.equals("DATE");
                        case STRING -> sqlType.equals("VARCHAR") || sqlType.matches("VARCHAR\\([0-9]+\\)");
                    };
                });
    }

    @Override
    public RefreshPlan plan(RefreshContext context) {
        var compatible = validate(context);
        if (!compatible.compatible()) throw MaterializationException.incrementalUnsupported(compatible.reason());
        var base = context.baseGeneration().orElseThrow();
        var source = source(context);
        var changeSet = context.changeSets().get(source);
        var membership = changeSet.affectedKeys().orElseThrow();
        String copy = "SELECT * FROM " + RefreshSql.qualified(base.physicalTable());
        String predicate = selection(membership, context.partitionAlignment()).orElseThrow(
                () -> MaterializationException.incrementalUnsupported(
                        "Affected-key predicate exceeds its strategy limit"));
        String sql = membership.keys().isEmpty() ? copy
                : copy + " WHERE NOT (" + predicate + ") UNION ALL SELECT * FROM ("
                        + RefreshSql.definitionQuery(context.definition().sql())
                        + ") AS " + alias + " WHERE " + predicate;
        if (sql.length() > MAX_SQL_CHARS) {
            throw MaterializationException.incrementalUnsupported("Affected-key SQL exceeds its strategy limit");
        }
        return new RefreshPlan(kind(), sql, Map.of(source, changeSet), planFingerprint(context, base, changeSet, sql));
    }

    private String planFingerprint(RefreshContext context, Generation base, ChangeSetPlan plan, String sql) {
        MessageDigest digest = Sha256Digests.sha256();
        for (String frame : List.of(planVersion, context.definition().fingerprint(),
                base.physicalTable().qualifiedName(), base.sourceVector().canonicalHash(),
                context.sourceVector().canonicalHash(), context.candidateTable().qualifiedName(),
                plan.planFingerprint(), sql)) {
            Sha256Digests.updateUtf8Frame(digest, frame);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    @Override
    public void verify(RefreshPlan plan, ChangeProof proof) {
        if (plan.kind() != kind() || plan.changeSets().size() != 1
                || !matchesProof(plan.changeSets().get(proof.source()), proof)) {
            throw MaterializationException.incrementalUnsupported(
                    "Affected-key proof differs from the planned membership");
        }
    }

    private boolean matchesProof(ChangeSetPlan plan, ChangeProof proof) {
        return plan != null && plan.mode() == mode && plan.affectedKeys().isPresent()
                && proof.complete()
                && proof.mode() == mode && plan.source().equals(proof.source())
                && plan.fromSnapshot().snapshotToken().equals(proof.fromToken())
                && plan.toSnapshot().snapshotToken().equals(proof.toToken())
                && AffectedKeyMembership.proofVersion(mode).equals(proof.strategyVersion())
                && Sha256Digests.isSha256Hex(plan.planFingerprint())
                && Sha256Digests.equalSha256(
                        AffectedKeyMembership.verificationFingerprint(mode, plan.planFingerprint()),
                        proof.proofFingerprint());
    }

    private static SourceRef source(RefreshContext context) {
        return context.sourceVector().snapshots().keySet().iterator().next();
    }

    /** A total boolean predicate so its negation never drops an unaffected NULL group. */
    private static Optional<String> selection(AffectedKeyMembership membership, PartitionAlignment alignment) {
        int bound = MAX_SQL_CHARS / 2;
        StringBuilder predicate = new StringBuilder();
        for (var key : membership.keys()) {
            if (!predicate.isEmpty()) predicate.append(" OR ");
            predicate.append('(');
            boolean first = true;
            for (var value : key.values()) {
                if (!first) predicate.append(" AND ");
                first = false;
                String column = RefreshSql.quote(
                        alignment.columnFor(value.field().name()).orElseThrow().outputColumn());
                String text = value.canonical();
                // Bound the raw input before escaping, then bound the actual emitted predicate.
                if (text != null && text.length() > bound - predicate.length()) return Optional.empty();
                if (text == null) {
                    predicate.append(column).append(" IS NULL");
                } else {
                    predicate.append('(').append(column).append(" IS NOT NULL AND ")
                            .append(column).append(" = ").append(literal(value)).append(')');
                }
                if (predicate.length() > bound) return Optional.empty();
            }
            predicate.append(')');
        }
        return predicate.length() > bound ? Optional.empty() : Optional.of(predicate.toString());
    }

    private static String literal(AffectedKeyMembership.Value value) {
        String text = value.canonical();
        return switch (value.field().type()) {
            case BOOLEAN -> text.toUpperCase(Locale.ROOT);
            case INTEGER -> "CAST('" + text + "' AS INTEGER)";
            case LONG -> "CAST('" + text + "' AS BIGINT)";
            case DATE -> "DATE '" + text + "'";
            case STRING -> "'" + text.replace("'", "''") + "'";
        };
    }
}
