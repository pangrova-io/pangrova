package org.pangrova.planner.analysis;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPredicateList;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSimplify;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.planner.type.PlannerTypeSystem;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary Calcite scalar predicates cross the connector SPI without SDK or Calcite value objects. */
class PlanSplitSourceTypedDomainTest {
    @Test
    void exactTemporalAndDecimalBoundsSurviveCalcitePlanExtraction() {
        var factory = new JavaTypeFactoryImpl(PlannerTypeSystem.INSTANCE);
        var rex = new RexBuilder(factory);
        var cluster = RelOptCluster.create(new VolcanoPlanner(), rex);
        var rowType = factory.builder().add("day", SqlTypeName.DATE)
                .add("clock", SqlTypeName.TIME, 6)
                .add("captured", SqlTypeName.TIMESTAMP, 9)
                .add("received", SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 9)
                .add("amount", SqlTypeName.DECIMAL, 16, 4).build();
        var table = RelOptTableImpl.create(null, rowType, List.of("catalog", "schema", "events"), null);
        var scan = LogicalTableScan.create(cluster, table, List.of());
        var columns = rowType.getFieldList();
        var captured = rex.makeInputRef(columns.get(2).getType(), 2);
        var received = rex.makeInputRef(columns.get(3).getType(), 3);
        var amount = rex.makeInputRef(columns.get(4).getType(), 4);
        RexNode predicate = rex.makeCall(SqlStdOperatorTable.AND,
                rex.makeCall(SqlStdOperatorTable.EQUALS, rex.makeInputRef(columns.get(0).getType(), 0),
                        rex.makeDateLiteral(new DateString("1969-12-31"))),
                rex.makeCall(SqlStdOperatorTable.EQUALS, rex.makeInputRef(columns.get(1).getType(), 1),
                        rex.makeTimeLiteral(new TimeString("08:30:00.123456"), 6)),
                rex.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, captured,
                        rex.makeTimestampLiteral(new TimestampString("2026-12-09 08:30:00.123456781"), 9)),
                rex.makeCall(SqlStdOperatorTable.LESS_THAN, captured,
                        rex.makeTimestampLiteral(new TimestampString("2026-12-09 08:30:00.123456799"), 9)),
                rex.makeCall(SqlStdOperatorTable.EQUALS, received,
                        rex.makeTimestampWithLocalTimeZoneLiteral(
                                new TimestampString("2026-12-09 00:30:00.123456789"), 9)),
                rex.makeCall(SqlStdOperatorTable.OR,
                        rex.makeCall(SqlStdOperatorTable.EQUALS, amount,
                                rex.makeExactLiteral(new BigDecimal("-2.1234"))),
                        rex.makeCall(SqlStdOperatorTable.EQUALS, amount,
                                rex.makeExactLiteral(new BigDecimal("12.3456")))));
        var extracted = PlanSplitSourceExtractor.extract(LogicalFilter.create(scan, predicate));
        assertThat(extracted).hasSize(1);
        Map<String, Domain> domains = extracted.get(0).constraint().getDomains().entrySet().stream()
                .collect(Collectors.toMap(entry -> entry.getKey().columnName(), Map.Entry::getValue));
        assertThat(domains).containsOnlyKeys("day", "clock", "captured", "received", "amount");
        assertThat(domains.get("day")).isEqualTo(equal(LocalDate.parse("1969-12-31")));
        assertThat(domains.get("clock")).isEqualTo(equal(LocalTime.parse("08:30:00.123456")));
        assertThat(domains.get("captured")).isEqualTo(new Domain.Range(
                LocalDateTime.parse("2026-12-09T08:30:00.123456781"),
                LocalDateTime.parse("2026-12-09T08:30:00.123456799"), true, false));
        assertThat(domains.get("received")).isEqualTo(equal(Instant.parse("2026-12-09T00:30:00.123456789Z")));
        assertThat(domains.get("amount")).isEqualTo(new Domain.InList(Set.of(
                new BigDecimal("-2.1234"), new BigDecimal("12.3456"))));
    }

    @ParameterizedTest
    @CsvSource({"00:00:00.000000", "12:34:56.000000", "12:34:56.123457"})
    void exactTimeComparisonKeepsItsNeutralConnectorValue(String text) {
        var factory = new JavaTypeFactoryImpl(PlannerTypeSystem.INSTANCE);
        var rex = new RexBuilder(factory);
        var cluster = RelOptCluster.create(new VolcanoPlanner(), rex);
        var rowType = factory.builder().add("clock", SqlTypeName.TIME, 6).build();
        var table = RelOptTableImpl.create(null, rowType, List.of("catalog", "schema", "events"), null);
        var scan = LogicalTableScan.create(cluster, table, List.of());
        var input = rex.makeInputRef(rowType.getFieldList().get(0).getType(), 0);
        // Ordinary Rex producers are not required to use the SQL syntax builder.
        var condition = rex.makeCall(SqlStdOperatorTable.EQUALS, input,
                rex.makeTimeLiteral(new TimeString(text), 6));
        var extracted = PlanSplitSourceExtractor.extract(LogicalFilter.create(scan, condition));
        assertThat(extracted).singleElement().satisfies(source ->
                assertThat(source.constraint().getDomains().values())
                        .containsExactly(equal(LocalTime.parse(text))));
    }

    @Test
    void directNullChecksAndTimeEqualityPreserveNecessaryTypedDomains() {
        var factory = new JavaTypeFactoryImpl(PlannerTypeSystem.INSTANCE);
        var rex = new RexBuilder(factory);
        var cluster = RelOptCluster.create(new VolcanoPlanner(), rex);
        var rowType = factory.builder().add("clock", SqlTypeName.TIME, 6).nullable(true).build();
        var table = RelOptTableImpl.create(null, rowType, List.of("catalog", "schema", "events"), null);
        var scan = LogicalTableScan.create(cluster, table, List.of());
        var input = rex.makeInputRef(rowType.getFieldList().get(0).getType(), 0);
        var isNull = rex.makeCall(SqlStdOperatorTable.IS_NULL, input);
        var notNull = rex.makeCall(SqlStdOperatorTable.IS_NOT_NULL, input);
        var atMidnight = rex.makeCall(SqlStdOperatorTable.EQUALS, input,
                rex.makeTimeLiteral(new TimeString("00:00:00.000000"), 6));

        assertThat(domains(scan, isNull)).containsExactly(new Domain.IsNull());
        assertThat(domains(scan, notNull)).containsExactly(new Domain.IsNotNull());
        assertThat(domains(scan, rex.makeCall(SqlStdOperatorTable.AND, atMidnight, notNull)))
                .containsExactly(equal(LocalTime.MIDNIGHT));
        assertThat(domains(scan, rex.makeCall(SqlStdOperatorTable.AND, notNull, atMidnight)))
                .containsExactly(equal(LocalTime.MIDNIGHT));
    }

    @Test
    void calciteSearchPreservesOrdinaryInBetweenAndDisjointTimeBounds() {
        var factory = new JavaTypeFactoryImpl(PlannerTypeSystem.INSTANCE);
        var rex = new RexBuilder(factory);
        var cluster = RelOptCluster.create(new VolcanoPlanner(), rex);
        var rowType = factory.builder().add("clock", SqlTypeName.TIME, 6).nullable(true).build();
        var table = RelOptTableImpl.create(null, rowType, List.of("catalog", "schema", "events"), null);
        var scan = LogicalTableScan.create(cluster, table, List.of());
        var input = rex.makeInputRef(rowType.getFieldList().get(0).getType(), 0);
        var midnight = rex.makeTimeLiteral(new TimeString("00:00:00"), 6);
        var first = rex.makeTimeLiteral(new TimeString("12:34:56.123456"), 6);
        var next = rex.makeTimeLiteral(new TimeString("12:34:56.123457"), 6);
        var lower = LocalTime.parse("12:34:56.123456");
        var upper = LocalTime.parse("12:34:56.123457");

        assertThat(domains(scan, rex.makeIn(input, List.of(midnight, next))))
                .containsExactly(new Domain.InList(Set.of(LocalTime.MIDNIGHT, upper)));
        assertThat(domains(scan, rex.makeBetween(input, first, next)))
                .containsExactly(new Domain.Range(lower, upper, true, true));
        var simplify = new RexSimplify(rex, RelOptPredicateList.EMPTY, RexUtil.EXECUTOR);
        var outside = simplify.simplifyUnknownAsFalse(rex.makeCall(SqlStdOperatorTable.OR,
                rex.makeCall(SqlStdOperatorTable.LESS_THAN, input, first),
                rex.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, input, next)));
        assertThat(outside.getKind()).isEqualTo(org.apache.calcite.sql.SqlKind.SEARCH);
        assertThat(domains(scan, outside)).containsExactly(new Domain.RangeUnion(List.of(
                new Domain.Range(null, lower, false, false), new Domain.Range(upper, null, true, false))));
        var includesNull = simplify.simplifyUnknownAsFalse(rex.makeCall(SqlStdOperatorTable.OR,
                rex.makeCall(SqlStdOperatorTable.IS_NULL, input),
                rex.makeCall(SqlStdOperatorTable.EQUALS, input, first)));
        assertThat(domains(scan, includesNull)).isEmpty();
    }

    @Test
    void calciteSearchPreservesSignedIntegralAndExactDecimalValues() {
        var factory = new JavaTypeFactoryImpl(PlannerTypeSystem.INSTANCE);
        var rex = new RexBuilder(factory);
        var cluster = RelOptCluster.create(new VolcanoPlanner(), rex);
        var rowType = factory.builder().add("id", SqlTypeName.BIGINT).nullable(true)
                .add("amount", SqlTypeName.DECIMAL, 18, 4).nullable(true).build();
        var table = RelOptTableImpl.create(null, rowType, List.of("catalog", "schema", "events"), null);
        var scan = LogicalTableScan.create(cluster, table, List.of());
        var id = rex.makeInputRef(rowType.getFieldList().get(0).getType(), 0);
        var amount = rex.makeInputRef(rowType.getFieldList().get(1).getType(), 1);
        long first = 9_007_199_254_740_993L;
        long next = first + 1;
        assertThat(domains(scan, rex.makeIn(id, List.of(rex.makeBigintLiteral(BigDecimal.valueOf(first)),
                rex.makeBigintLiteral(BigDecimal.valueOf(next))))))
                .containsExactly(new Domain.InList(Set.of(first, next)));
        var lower = new BigDecimal("-12.1234");
        var upper = new BigDecimal("2.1234");
        assertThat(domains(scan, rex.makeBetween(amount,
                rex.makeExactLiteral(lower, amount.getType()), rex.makeExactLiteral(upper, amount.getType()))))
                .containsExactly(new Domain.Range(lower, upper, true, true));
    }

    @Test
    void normalizedVarcharInUsesTheSameExactValuesAsOrdinaryEquality() {
        var factory = new JavaTypeFactoryImpl(PlannerTypeSystem.INSTANCE);
        var rex = new RexBuilder(factory);
        var cluster = RelOptCluster.create(new VolcanoPlanner(), rex);
        var rowType = factory.builder().add("region", SqlTypeName.VARCHAR, 32).nullable(true).build();
        var table = RelOptTableImpl.create(null, rowType, List.of("catalog", "schema", "events"), null);
        var scan = LogicalTableScan.create(cluster, table, List.of());
        var column = rex.makeInputRef(rowType.getFieldList().get(0).getType(), 0);
        var search = rex.makeIn(column, List.of(rex.makeLiteral("west"),
                rex.makeLiteral("west "), rex.makeLiteral("East"), rex.makeLiteral("")));
        var expected = new Domain.InList(Set.of("west", "west ", "East", ""));
        assertThat(domains(scan, search)).containsExactly(expected);
        assertThat(domains(scan, RexUtil.expandSearch(rex, null, search))).containsExactly(expected);
        // The exact membership proof does not claim cross-SDK ordered string ranges.
        var between = rex.makeBetween(column, rex.makeLiteral("east"), rex.makeLiteral("west"));
        assertThat(domains(scan, between)).isEmpty();
    }

    private static java.util.Collection<Domain> domains(LogicalTableScan scan, RexNode condition) {
        return PlanSplitSourceExtractor.extract(LogicalFilter.create(scan, condition))
                .get(0).constraint().getDomains().values();
    }

    private static Domain.Range equal(Comparable<?> value) {
        return new Domain.Range(value, value, true, true);
    }
}
