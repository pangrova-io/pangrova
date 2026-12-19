package org.pangrova.planner.analysis;

import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import java.util.Optional;
import org.pangrova.planner.api.exception.PlannerException;
import org.pangrova.planner.metadata.PlanTable;
import org.pangrova.planner.type.CalciteTimeValues;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.calcite.prepare.RelOptTableImpl;

import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Extracts {@link SplitSourceDescriptor}s from a Calcite {@link RelNode} plan tree.
 *
 * <p>Encapsulates ALL Calcite tree-walking and predicate-extraction logic so that
 * downstream consumers (SplitFetcher, IndexAwareSplitFetcher) can work with the
 * Calcite-free {@link SplitSourceDescriptor} representation.</p>
 *
 * <p>This class is planner-internal: it lives in {@code pangrova-planner} where
 * Calcite is an expected dependency.</p>
 */
public final class PlanSplitSourceExtractor {

    private static final Logger LOG = LoggerFactory.getLogger(PlanSplitSourceExtractor.class);

    private PlanSplitSourceExtractor() {}

    /**
     * Extracts deduplicated split source descriptors from a RelNode plan.
     *
     * @param relNode the Calcite plan tree
     * @return deduplicated table scan descriptors with extracted constraints
     */
    public static List<SplitSourceDescriptor> extract(RelNode relNode) {
        return extract(relNode, new IdentityHashMap<>());
    }

    /** Retains the exact source evidence to fence later dispatch after connector I/O. */
    public static PreparedSources prepare(RelNode relNode) {
        Map<Object, VerifiedReadSelection> verified = new IdentityHashMap<>();
        return new PreparedSources(extract(relNode, verified), List.copyOf(verified.values()));
    }

    private static List<SplitSourceDescriptor> extract(RelNode relNode,
            Map<Object, VerifiedReadSelection> verifiedBindings) {
        List<TableScanRef> refs = new ArrayList<>();
        collectTableScans(relNode, refs);
        if (refs.isEmpty()) {
            return List.of();
        }
        Map<PlanningRelationAuthority, TableScanRef> unique = deduplicateTableRefs(refs, verifiedBindings);
        List<SplitSourceDescriptor> descriptors = new ArrayList<>(unique.size());
        for (TableScanRef ref : unique.values()) {
            Constraint constraint = buildConstraint(ref);
            List<String> columns = ref.scan().getRowType().getFieldList().stream()
                    .map(f -> f.getName())
                    .filter(name -> !PlanTable.STABLE_ROW_ID.equals(name))
                    .filter(name -> !org.pangrova.protocol.retrieval.RetrievalCandidateIdentity
                            .PHYSICAL_FIELDS.contains(name))
                    .toList();
            descriptors.add(new SplitSourceDescriptor(
                    ref.relation(), constraint, columns, verifyBinding(ref, verifiedBindings),
                    ref.scan().getRowType().getFieldNames().contains(PlanTable.STABLE_ROW_ID)));
        }
        return descriptors;
    }

    /** Captures immutable split selection and can recheck its owner without rebuilding the selection. */
    public static final class PreparedSources {
        private final List<SplitSourceDescriptor> descriptors;
        private final List<VerifiedReadSelection> bindings;

        private PreparedSources(List<SplitSourceDescriptor> descriptors, List<VerifiedReadSelection> bindings) {
            this.descriptors = List.copyOf(descriptors);
            this.bindings = bindings;
        }

        /** Original descriptors used to enumerate the stage inputs. */
        public List<SplitSourceDescriptor> descriptors() {
            return descriptors;
        }

        /** Rechecks all original binding owners at the post-enumeration dispatch boundary. */
        public void requireCurrent() {
            for (var verification : bindings) {
                var current = Optional.ofNullable(verification.table().unwrap(ConnectorReadSelection.class));
                if (!verification.binding().equals(current)) {
                    throw new PlannerException(org.pangrova.common.enums.PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                            "The selected split source binding changed during stage preparation: "
                                    + verification.table().getQualifiedName());
                }
            }
        }
    }

    /** Returns scalar predicates only when their provenance is unambiguous for one physical scan. */
    static Optional<ScanPredicates> singleScanPredicates(RelNode plan) {
        var predicates = FilterPredicateExtractor.extract(plan);
        if (predicates.isEmpty()) return Optional.empty();
        List<TableScanRef> references = new ArrayList<>();
        collectTableScans(plan, references);
        if (references.size() != 1) return Optional.empty();
        var scan = references.get(0);
        var columns = scan.scan().getRowType().getFieldNames();
        var matching = predicates.stream().filter(predicate -> columns.contains(predicate.column())).toList();
        if (matching.isEmpty()) return Optional.empty();
        return Optional.of(new ScanPredicates(scan.relation().display(), matching));
    }

    /**
     * Returns the output column names from the top-level RelNode.
     */
    public static List<String> queryOutputColumns(RelNode relNode) {
        return relNode.getRowType().getFieldNames();
    }

    // --- Internal Calcite tree-walking ---

    private static void collectTableScans(RelNode node, List<TableScanRef> refs) {
        if (node instanceof Filter filter && filter.getInput() instanceof TableScan scan) {
            refs.add(new TableScanRef(PlanTable.requireReadAuthority(scan), scan, filter.getCondition()));
            return;
        }
        if (node instanceof TableScan scan) {
            refs.add(new TableScanRef(PlanTable.requireReadAuthority(scan), scan, null));
        }
        for (RelNode input : node.getInputs()) {
            collectTableScans(input, refs);
        }
    }

    private static Map<PlanningRelationAuthority, TableScanRef> deduplicateTableRefs(List<TableScanRef> refs,
            Map<Object, VerifiedReadSelection> verifiedBindings) {
        LinkedHashMap<PlanningRelationAuthority, TableScanRef> unique = new LinkedHashMap<>();
        for (TableScanRef ref : refs) {
            var key = ref.relation();
            var previous = unique.get(key);
            if (previous == null) {
                unique.put(key, ref);
                continue;
            }
            requireSameReadSource(previous, ref, verifiedBindings);
            if (previous.filterCondition() != null) {
                unique.put(key, new TableScanRef(previous.relation(), previous.scan(), null));
            }
        }
        return unique;
    }

    private static Optional<ConnectorReadSelection> verifyBinding(TableScanRef source,
            Map<Object, VerifiedReadSelection> verifiedBindings) {
        RelOptTable table = PlanTable.require(source.scan());
        // Calcite can copy a relational table for each reference. The metadata
        // table remains the exact query-local owner of its unwrapped binding.
        var metadata = table instanceof RelOptTableImpl ? table.unwrap(MetadataResolvedTable.class) : null;
        Object owner = metadata == null ? table : metadata;
        return verifiedBindings.computeIfAbsent(owner,
                ignored -> new VerifiedReadSelection(table,
                        Optional.ofNullable(table.unwrap(ConnectorReadSelection.class))))
                .binding();
    }

    private record VerifiedReadSelection(RelOptTable table, Optional<ConnectorReadSelection> binding) {}

    private static void requireSameReadSource(TableScanRef previous, TableScanRef current,
            Map<Object, VerifiedReadSelection> verifiedBindings) {
        if (!verifyBinding(previous, verifiedBindings).equals(verifyBinding(current, verifiedBindings))
                || !previous.scan().getRowType().equals(current.scan().getRowType())) {
            throw new PlannerException(org.pangrova.common.enums.PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Conflicting read bindings for one source table: " + current.relation().display());
        }
    }

    private static Constraint buildConstraint(TableScanRef ref) {
        if (ref.filterCondition() == null) {
            return Constraint.EMPTY;
        }
        try {
            Map<ColumnHandle, Domain> domains = extractDomains(ref.filterCondition(), ref.scan());
            if (domains.isEmpty()) {
                return Constraint.EMPTY;
            }
            return () -> domains;
        } catch (Exception e) {
            LOG.debug("event=constraint_extraction_failed tableRef={} error={}",
                    ref, e.getMessage());
            return Constraint.EMPTY;
        }
    }

    // --- Predicate extraction ---

    private static Map<ColumnHandle, Domain> extractDomains(RexNode condition, TableScan scan) {
        Map<ColumnHandle, Domain> domains = new HashMap<>();
        extractDomainsRecursive(condition, scan, domains);
        return domains;
    }

    private static void extractDomainsRecursive(
            RexNode node, TableScan scan, Map<ColumnHandle, Domain> domains) {
        if (!(node instanceof RexCall call)) {
            return;
        }
        if (call.getKind() == SqlKind.AND) {
            for (RexNode operand : call.getOperands()) {
                extractDomainsRecursive(operand, scan, domains);
            }
            return;
        }
        if (call.getKind() == SqlKind.OR) {
            tryExtractOrAsInList(call, scan, domains);
            return;
        }
        if (call.getKind() == SqlKind.SEARCH) {
            extractSearchDomain(call, scan, domains);
            return;
        }
        extractComparisonDomain(call, scan, domains);
    }

    private static void extractSearchDomain(RexCall call, TableScan scan, Map<ColumnHandle, Domain> domains) {
        if (call.getOperands().size() != 2 || !(call.getOperands().get(0) instanceof RexInputRef ref)
                || !(call.getOperands().get(1) instanceof RexLiteral literal)) {
            return;
        }
        Domain domain = CalciteSearchDomains.from(ref, literal);
        if (domain != null) {
            String columnName = scan.getRowType().getFieldList().get(ref.getIndex()).getName();
            domains.merge(new NamedColumnHandle(columnName), domain, PlanSplitSourceExtractor::intersectDomains);
        }
    }

    private static void tryExtractOrAsInList(
            RexCall orCall, TableScan scan, Map<ColumnHandle, Domain> domains) {
        String commonColumn = null;
        Set<Object> values = new LinkedHashSet<>();
        for (RexNode operand : orCall.getOperands()) {
            if (!(operand instanceof RexCall child) || child.getKind() != SqlKind.EQUALS) {
                return;
            }
            if (child.getOperands().size() != 2) {
                return;
            }
            ComparisonOperands ops = resolveComparisonOperands(
                    child.getOperands().get(0), child.getOperands().get(1));
            if (ops == null || ops.literal().isNull()) {
                return;
            }
            String col = scan.getRowType().getFieldList()
                    .get(ops.ref().getIndex()).getName();
            if (commonColumn == null) {
                commonColumn = col;
            } else if (!commonColumn.equals(col)) {
                return;
            }
            Comparable<?> val = coerceLiteralValue(ops);
            if (val == null) {
                return;
            }
            values.add(val);
        }
        if (commonColumn != null && !values.isEmpty()) {
            domains.merge(new NamedColumnHandle(commonColumn),
                    new Domain.InList(values),
                    PlanSplitSourceExtractor::intersectDomains);
        }
    }

    private static void extractComparisonDomain(
            RexCall call, TableScan scan, Map<ColumnHandle, Domain> domains) {
        if (call.getKind() == SqlKind.IS_NULL || call.getKind() == SqlKind.IS_NOT_NULL) {
            extractNullDomain(call, scan, domains);
            return;
        }
        if (call.getOperands().size() != 2) {
            return;
        }
        ComparisonOperands operands = resolveComparisonOperands(
                call.getOperands().get(0), call.getOperands().get(1));
        if (operands == null || operands.literal().isNull()) {
            return;
        }
        applyComparisonDomain(call, scan, domains, operands);
    }

    private static void extractNullDomain(RexCall call, TableScan scan, Map<ColumnHandle, Domain> domains) {
        if (call.getOperands().size() != 1 || !(call.getOperands().get(0) instanceof RexInputRef ref)) {
            return;
        }
        String columnName = scan.getRowType().getFieldList().get(ref.getIndex()).getName();
        Domain domain = call.getKind() == SqlKind.IS_NULL ? new Domain.IsNull() : new Domain.IsNotNull();
        domains.merge(new NamedColumnHandle(columnName), domain, PlanSplitSourceExtractor::intersectDomains);
    }

    private static void applyComparisonDomain(
            RexCall call, TableScan scan, Map<ColumnHandle, Domain> domains,
            ComparisonOperands operands) {
        String columnName = scan.getRowType().getFieldList()
                .get(operands.ref().getIndex()).getName();
        Comparable<?> value = coerceLiteralValue(operands);
        if (value == null) {
            return;
        }
        Domain domain = toDomain(call.getKind(), value, operands.swapped());
        if (domain != null) {
            NamedColumnHandle key = new NamedColumnHandle(columnName);
            domains.merge(key, domain, PlanSplitSourceExtractor::intersectDomains);
        }
    }

    private static Comparable<?> coerceLiteralValue(ComparisonOperands operands) {
        Object raw = operands.literal().getValueAs(Comparable.class);
        if (raw == null) {
            return null;
        }
        SqlTypeName columnType = operands.ref().getType().getSqlTypeName();
        // RexLiteral.getValue() exposes DATE/TIME/TIMESTAMP as Calendar and
        // loses sub-millisecond precision. Carry their exact neutral values instead.
        if (raw instanceof DateString date) {
            return columnType == SqlTypeName.DATE ? LocalDate.parse(date.toString()) : null;
        }
        if (raw instanceof TimeString time) {
            return columnType == SqlTypeName.TIME && operands.literal().getTypeName() == columnType
                    ? CalciteTimeValues.decode(time) : null;
        }
        if (raw instanceof TimestampString timestamp) {
            if (columnType == SqlTypeName.TIMESTAMP && operands.literal().getTypeName() == columnType) {
                return LocalDateTime.parse(timestamp.toString().replace(' ', 'T'));
            }
            if (columnType == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
                    && operands.literal().getTypeName() == columnType) {
                // Calcite's RexLiteral stores the local-time-zone timestamp on the UTC timeline.
                return LocalDateTime.parse(timestamp.toString().replace(' ', 'T')).toInstant(ZoneOffset.UTC);
            }
            return null;
        }
        if (raw instanceof java.math.BigDecimal bd) {
            return switch (columnType) {
                case DOUBLE, FLOAT, REAL -> bd.doubleValue();
                case BIGINT -> bd.longValue();
                case INTEGER -> bd.intValue();
                case SMALLINT -> bd.shortValue();
                case TINYINT -> bd.byteValue();
                default -> (Comparable<?>) raw;
            };
        }
        if (raw instanceof org.apache.calcite.util.NlsString nls) {
            return nls.getValue();
        }
        return (Comparable<?>) raw;
    }

    private static ComparisonOperands resolveComparisonOperands(RexNode left, RexNode right) {
        if (left instanceof RexInputRef r && right instanceof RexLiteral l) {
            return new ComparisonOperands(r, l, false);
        }
        if (left instanceof RexLiteral l && right instanceof RexInputRef r) {
            return new ComparisonOperands(r, l, true);
        }
        return null;
    }

    private static Domain toDomain(SqlKind kind, Comparable<?> value, boolean swapped) {
        return switch (kind) {
            case EQUALS -> new Domain.Range(value, value, true, true);
            case LESS_THAN -> swapped
                    ? new Domain.Range(value, null, false, false)
                    : new Domain.Range(null, value, false, false);
            case LESS_THAN_OR_EQUAL -> swapped
                    ? new Domain.Range(value, null, true, false)
                    : new Domain.Range(null, value, false, true);
            case GREATER_THAN -> swapped
                    ? new Domain.Range(null, value, false, false)
                    : new Domain.Range(value, null, false, false);
            case GREATER_THAN_OR_EQUAL -> swapped
                    ? new Domain.Range(null, value, false, true)
                    : new Domain.Range(value, null, true, false);
            default -> null;
        };
    }

    // --- Domain intersection ---

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Domain intersectDomains(Domain existing, Domain incoming) {
        if (existing instanceof Domain.Range r1 && incoming instanceof Domain.Range r2) {
            Comparable<?> low = pickTighterLow(r1, r2);
            boolean lowInc = pickTighterLowInclusive(r1, r2);
            Comparable<?> high = pickTighterHigh(r1, r2);
            boolean highInc = pickTighterHighInclusive(r1, r2);
            if (low == null && high == null) {
                return existing;
            }
            return new Domain.Range(low, high, lowInc, highInc);
        }
        if (existing instanceof Domain.IsNull) {
            return existing;
        }
        // A necessary value comparison already excludes NULL. Keep its more precise
        // bound when the conjunction also supplies a direct IS NOT NULL condition.
        if (incoming instanceof Domain.IsNotNull && (existing instanceof Domain.Range
                || existing instanceof Domain.RangeUnion || existing instanceof Domain.InList)) {
            return existing;
        }
        return incoming;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Comparable<?> pickTighterLow(Domain.Range r1, Domain.Range r2) {
        if (r1.low() == null) return r2.low();
        if (r2.low() == null) return r1.low();
        int cmp = ((Comparable) r1.low()).compareTo(r2.low());
        return cmp >= 0 ? r1.low() : r2.low();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static boolean pickTighterLowInclusive(Domain.Range r1, Domain.Range r2) {
        if (r1.low() == null) return r2.lowInclusive();
        if (r2.low() == null) return r1.lowInclusive();
        int cmp = ((Comparable) r1.low()).compareTo(r2.low());
        if (cmp > 0) return r1.lowInclusive();
        if (cmp < 0) return r2.lowInclusive();
        return r1.lowInclusive() && r2.lowInclusive();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Comparable<?> pickTighterHigh(Domain.Range r1, Domain.Range r2) {
        if (r1.high() == null) return r2.high();
        if (r2.high() == null) return r1.high();
        int cmp = ((Comparable) r1.high()).compareTo(r2.high());
        return cmp <= 0 ? r1.high() : r2.high();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static boolean pickTighterHighInclusive(Domain.Range r1, Domain.Range r2) {
        if (r1.high() == null) return r2.highInclusive();
        if (r2.high() == null) return r1.highInclusive();
        int cmp = ((Comparable) r1.high()).compareTo(r2.high());
        if (cmp < 0) return r1.highInclusive();
        if (cmp > 0) return r2.highInclusive();
        return r1.highInclusive() && r2.highInclusive();
    }

    // --- Internal records ---

    private record ComparisonOperands(RexInputRef ref, RexLiteral literal, boolean swapped) {}

    record TableScanRef(PlanningRelationAuthority relation, TableScan scan, RexNode filterCondition) {}

    /**
     * Simple column handle backed by column name for predicate pushdown.
     */
    record NamedColumnHandle(String columnName) implements ColumnHandle {}
}
