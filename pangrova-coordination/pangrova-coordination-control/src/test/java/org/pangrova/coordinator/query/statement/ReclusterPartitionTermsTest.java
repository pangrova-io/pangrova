package org.pangrova.coordinator.query.statement;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.PartitionLiteralKind;
import org.pangrova.connector.api.enums.PartitionPredicateOperator;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;
import org.pangrova.parser.api.ast.statement.ReclusterTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReclusterPartitionTermsTest {
    @Test
    void typedBoundsAndReversedComparisonsAreExactConjuncts() {
        assertThat(terms("10 > id AND -2 <= id AND event_date BETWEEN DATE '2026-01-01' AND DATE '2026-01-31' "
                + "AND amount >= 10.25 AND name = 'blue' AND flag IS NULL"))
                .containsExactly(
                        new PartitionTerm("id", PartitionLiteralKind.INTEGER, "10", PartitionPredicateOperator.LESS_THAN),
                        new PartitionTerm("id", PartitionLiteralKind.INTEGER, "-2", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                        new PartitionTerm("event_date", PartitionLiteralKind.DATE, "2026-01-01",
                                PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                        new PartitionTerm("event_date", PartitionLiteralKind.DATE, "2026-01-31",
                                PartitionPredicateOperator.LESS_THAN_OR_EQUAL),
                        new PartitionTerm("amount", PartitionLiteralKind.DECIMAL, "10.25",
                                PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                        new PartitionTerm("name", PartitionLiteralKind.STRING, "blue"),
                        new PartitionTerm("flag", PartitionLiteralKind.NULL, ""));
    }

    @Test
    void timestampBoundsRemainTypedAndZoneLiteralsAreNotSubstituted() {
        assertThat(terms("event_time >= TIMESTAMP '2024-02-01 00:00:00' "
                + "AND TIMESTAMP '2024-03-01 00:00:00' > event_time"))
                .containsExactly(
                        new PartitionTerm("event_time", PartitionLiteralKind.TIMESTAMP, "2024-02-01 00:00:00",
                                PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                        new PartitionTerm("event_time", PartitionLiteralKind.TIMESTAMP, "2024-03-01 00:00:00",
                                PartitionPredicateOperator.LESS_THAN));
        assertThatThrownBy(() -> terms("event_time >= TIMESTAMP WITH TIME ZONE '2024-02-01T00:00:00+00:00'"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void unsupportedShapeNeverReturnsAPartialConstraint() {
        for (String predicate : List.of("id > 1 OR id <= 10", "id >= 1 AND id > 2", "id = 1 AND id < 2",
                "id IS NULL AND id > 0", "id > other", "id + 1 < 5")) {
            assertThatThrownBy(() -> terms(predicate)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> terms("id NOT BETWEEN 1 AND 5"))
                .isInstanceOf(org.pangrova.parser.api.exception.ParseException.class);
        String tooMany = java.util.stream.IntStream.range(0, 17).mapToObj(index -> "p" + index + " BETWEEN 1 AND 2")
                .collect(java.util.stream.Collectors.joining(" AND "));
        assertThatThrownBy(() -> terms(tooMany)).isInstanceOf(IllegalArgumentException.class);
    }

    private static List<PartitionTerm> terms(String predicate) {
        var statement = (ReclusterTableStatement) new AntlrSqlParser().parse(
                "RECLUSTER TABLE lake.db.orders WHERE " + predicate);
        return ReclusterPartitionTerms.from(statement.whereCondition().orElseThrow());
    }
}
