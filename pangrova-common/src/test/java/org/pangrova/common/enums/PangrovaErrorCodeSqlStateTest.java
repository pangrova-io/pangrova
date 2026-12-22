package org.pangrova.common.enums;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Guards the SQLSTATE family every client reports for a server domain code. */
class PangrovaErrorCodeSqlStateTest {
    private static final Pattern SQL_STATE = Pattern.compile("[0-9A-Z]{5}");

    /** Categories whose meaning is internal, so a general state is the honest answer. */
    private static final Set<String> GENERAL_CATEGORIES = Set.of("RUNTIME", "OPS", "OBS", "RESILIENCE", "TEST");

    @Test
    void everyReportedCodeResolvesBackToItsConstant() {
        for (PangrovaErrorCode code : PangrovaErrorCode.values()) {
            assertThat(PangrovaErrorCode.find(code.getCode()))
                    .as("reported code %s", code.getCode())
                    .contains(code);
            // Producers report either spelling, so a client must not lose the family because of the choice.
            assertThat(PangrovaErrorCode.find(code.name()))
                    .as("reported constant name %s", code.name())
                    .contains(code);
        }
        assertThat(PangrovaErrorCode.find("NOPE-9999")).isEmpty();
        assertThat(PangrovaErrorCode.find(null)).isEmpty();
    }

    /** A syntax failure must not arrive as a general error, or callers cannot tell retryable from fatal. */
    @Test
    void sqlFacingCategoriesReportTheirStandardFamily() {
        assertThat(PangrovaErrorCode.PARSER_SYNTAX_ERROR.sqlState()).isEqualTo("42601");
        assertThat(PangrovaErrorCode.ACCESS_DENIED.sqlState()).isEqualTo("42501");
        assertThat(PangrovaErrorCode.THROTTLE_TENANT_LIMIT.sqlState()).isEqualTo("53000");
        assertThat(PangrovaErrorCode.AUTHENTICATION_FAILED.sqlState()).isEqualTo("28000");
        assertThat(PangrovaErrorCode.PROTOCOL_SERIALIZATION_FAILED.sqlState()).isEqualTo("08P01");
    }

    /** An undeclared category would silently degrade every caller's classification to HY000. */
    @Test
    void everyCategoryDeclaresItsFamilyDeliberately() {
        Set<String> categories = Arrays.stream(PangrovaErrorCode.values())
                .map(PangrovaErrorCode::category).collect(Collectors.toCollection(TreeSet::new));
        assertThat(categories).isNotEmpty();
        for (String category : categories) {
            String state = familyOf(category);
            assertThat(SQL_STATE.matcher(state).matches())
                    .as("SQLSTATE family declared for category %s", category).isTrue();
            assertThat("HY000".equals(state))
                    .as("category %s falls through to a general state", category)
                    .isEqualTo(GENERAL_CATEGORIES.contains(category));
        }
    }

    private static String familyOf(String category) {
        return Arrays.stream(PangrovaErrorCode.values())
                .filter(code -> code.category().equals(category))
                .findFirst().orElseThrow().sqlState();
    }
}
