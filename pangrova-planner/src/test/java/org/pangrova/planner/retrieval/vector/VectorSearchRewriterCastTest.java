package org.pangrova.planner.retrieval.vector;

import org.junit.jupiter.api.Test;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.retrieval.PhysicalRetrievalIdentityRewriter;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** SQL pattern checks for an exact selected table: not a substitute for indexed Native execution. */
class VectorSearchRewriterCastTest {
    @Test
    void decimalQueryCastStillReachesTheIndexLookupForTheSamePhysicalFloatColumn() {
        var lookupColumns = lookupColumns("ARRAY[1.25,2.5]", "LIMIT 5");
        assertThat(lookupColumns).containsExactly("embedding");
    }

    @Test
    void wideningTheIndexedFloatColumnToDoubleDoesNotUseTheFloatIndex() {
        var lookupColumns = lookupColumns("ARRAY[CAST(1.25 AS DOUBLE),CAST(2.5 AS DOUBLE)]", "LIMIT 5");
        assertThat(lookupColumns).isEmpty();
    }

    @Test
    void offsetIsCheckedBeforeResolvingOrBindingAnIndex() {
        assertThat(lookupColumns("ARRAY[1.25,2.5]", "LIMIT 5 OFFSET 1")).isEmpty();
        assertThat(lookupColumns("ARRAY[1.25,2.5]", "LIMIT 5 OFFSET 0")).containsExactly("embedding");
    }

    @Test
    void derivedRowsDoNotResolveAnIndexWithoutAnExactPhysicalSource() {
        var compiled = new SqlCompiler().compileForPolicyApplication(
                "SELECT L2_DISTANCE(vec, ARRAY[1.25,2.5]) FROM (SELECT ARRAY[CAST(1 AS FLOAT),CAST(2 AS FLOAT)] AS vec "
                + "UNION ALL SELECT ARRAY[CAST(3 AS FLOAT),CAST(4 AS FLOAT)]) t ORDER BY 1 LIMIT 5");
        var sort = PhysicalRetrievalIdentityRewriter.retrievalSort(compiled.plan()).orElseThrow();
        assertThat(PhysicalRetrievalIdentityRewriter.supportedInput(sort.getInput())).isFalse();
        assertThat(VectorSearchRewriter.tryRewrite(sort, (table, column) -> {
            throw new AssertionError("Derived rows have no physical index owner");
        })).isEmpty();
    }

    private static List<String> lookupColumns(String queryVector, String pagination) {
        var compiled = VectorSearchRewriterEligibilityTest.compiler().compileForPolicyApplication(
                "SELECT L2_DISTANCE(embedding," + queryVector + ") FROM items ORDER BY 1 " + pagination);
        var sort = PhysicalRetrievalIdentityRewriter.retrievalSort(compiled.plan()).orElseThrow();
        assertThat(PhysicalRetrievalIdentityRewriter.supportedInput(sort.getInput())).isTrue();
        var lookupColumns = new ArrayList<String>();
        var result = VectorSearchRewriter.tryRewrite(sort, (table, column) -> {
            assertThat(table).endsWith("items");
            lookupColumns.add(column);
            return List.of();
        });
        assertThat(result).isEmpty();
        return lookupColumns;
    }
}
