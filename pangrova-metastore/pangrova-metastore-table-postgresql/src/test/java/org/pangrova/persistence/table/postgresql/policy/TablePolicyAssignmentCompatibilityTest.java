package org.pangrova.persistence.table.postgresql.policy;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.table.api.enums.TablePolicyAssignmentType;
import org.pangrova.table.api.policy.TablePolicyAssignment;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

class TablePolicyAssignmentCompatibilityTest {

    @Test
    void enumNamesRetainTheExistingSqlCheckConstraintValues() {
        assertThat(Arrays.stream(TablePolicyAssignmentType.values()).map(Enum::name).toList())
                .containsExactly("COLUMN_TAG", "COLUMN_MASK", "ROW_FILTER", "QUALITY_RULE", "LINEAGE");
        assertThat(TablePolicyAssignmentType.parse(" column_tag ")).contains(TablePolicyAssignmentType.COLUMN_TAG);
        assertThat(TablePolicyAssignmentType.parse("unknown")).isEmpty();
    }

    @Test
    void existingRecordFieldsAndEnumTokensRoundTripWithoutTranslation() throws Exception {
        var mapper = JsonMapperFactory.create();
        String existing = """
                {"bindingId":"99999999-9999-4999-8999-999999999999",
                 "tableId":"11111111-1111-4111-8111-111111111111",
                 "bindingType":"COLUMN_TAG","bindingRef":"pii_type","config":{"value":"EMAIL"},
                 "createdBy":"alice","createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-02T00:00:00Z"}
                """;
        TablePolicyAssignment assignment = mapper.readValue(existing, TablePolicyAssignment.class);
        assertThat(assignment.bindingType()).isEqualTo(TablePolicyAssignmentType.COLUMN_TAG);
        assertThat(mapper.readTree(mapper.writeValueAsBytes(assignment))).isEqualTo(mapper.readTree(existing));
    }
}
