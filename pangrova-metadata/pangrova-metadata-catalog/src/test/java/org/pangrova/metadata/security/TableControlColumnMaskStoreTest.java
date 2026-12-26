package org.pangrova.metadata.security;

import org.junit.jupiter.api.Test;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.table.api.enums.TablePolicyAssignmentType;
import org.pangrova.table.api.policy.TablePolicyAssignment;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TableControlColumnMaskStoreTest {
    private static final UUID CONTROL = new UUID(0, 11);
    private static final UUID OTHER = new UUID(0, 12);

    @Test
    void noAuthoredMaskDoesNotMeanUnrestrictedWhenASelectedTagRequiresMasking() {
        var tag = assignment(CONTROL, "email", "PII_EMAIL");
        var masks = TableControlColumnMaskStore.project(CONTROL, "lake", "db", "customers", List.of(), List.of(tag));
        assertEquals(1, masks.size());
        var mask = masks.get(0);
        assertEquals(CONTROL, mask.tableId());
        assertEquals("email", mask.columnName());
        assertEquals("auto_pii_email", mask.maskName());
        assertTrue(mask.enabled());
        assertTrue(mask.appliesTo(java.util.Set.of("analyst")));
        assertFalse(mask.isExempt(java.util.Set.of("analyst")));
        assertTrue(mask.maskExpression().contains("***@***"));
    }

    @Test
    void missingUnknownForeignOrAmbiguousMandatoryTagsCannotBecomeNoPolicy() {
        assertThrows(AccessDeniedException.class, () -> TableControlColumnMaskStore.project(null, "lake", "db",
                "customers", List.of(), List.of(assignment(CONTROL, "email", "PII_EMAIL"))));
        for (var tags : List.of(
                List.of(assignment(OTHER, "email", "PII_EMAIL")),
                List.of(assignment(CONTROL, "email", "UNKNOWN")),
                List.of(assignment(CONTROL, " ", "PII_EMAIL")),
                List.of(assignment(CONTROL, "email", "PII_EMAIL"), assignment(CONTROL, "email", "PII_PHONE")))) {
            assertThrows(AccessDeniedException.class, () ->
                    TableControlColumnMaskStore.project(CONTROL, "lake", "db", "customers", List.of(), tags));
        }
    }

    @Test
    void storedMaskDoesNotDisappearWhenTheCurrentControlIdentityIsMissing() {
        var authored = new ColumnMask(7, "redact", "lake", "db", "customers", "email", "'x'",
                List.of(), List.of(), true, CONTROL);
        assertThrows(AccessDeniedException.class, () -> TableControlColumnMaskStore.project(null, "lake", "db",
                "customers", List.of(authored), List.of()));
    }

    @Test
    void maskFollowsTheStableTableAcrossRenameWithoutInheritingAnotherIdentity() {
        var old = new ColumnMask(2, "mask", "lake", "db", "old", "email", "'x'",
                List.of(), List.of(), true, CONTROL);
        var same = new ColumnMask(3, "mask", "lake", "db", "new", "email", "'x'",
                List.of(), List.of(), true, CONTROL);
        var conflicting = new ColumnMask(4, "mask", "lake", "db", "new", "email", "'y'",
                List.of(), List.of(), true, CONTROL);
        var selected = TableControlColumnMaskStore.project(CONTROL, "lake", "db", "new",
                List.of(old, same), List.of());
        assertEquals(1, selected.size());
        assertEquals("new", selected.get(0).tableName());
        assertEquals("'x'", selected.get(0).maskExpression());
        assertTrue(TableControlColumnMaskStore.project(OTHER, "lake", "db", "new",
                List.of(old), List.of()).isEmpty());
        assertThrows(AccessDeniedException.class, () -> TableControlColumnMaskStore.project(CONTROL,
                "lake", "db", "new", List.of(old, conflicting), List.of()));
    }

    @Test
    void storedRowPolicyDoesNotDisappearWhenTheCurrentControlIdentityIsMissing() {
        var row = new RowPolicy(8, "own_rows", "lake", "db", "customers", "agent_id=1",
                List.of(), true, 1, CONTROL);
        assertThrows(AccessDeniedException.class, () -> TableControlRowPolicyStore.project(null, "lake", "db",
                "customers", List.of(row)));
        assertTrue(TableControlRowPolicyStore.project(OTHER, "lake", "db", "customers", List.of(row)).isEmpty());
    }

    private static TablePolicyAssignment assignment(UUID table, String column, String type) {
        return new TablePolicyAssignment(new UUID(0, 35), table, TablePolicyAssignmentType.COLUMN_TAG,
                "pii_type", Map.of("tagKey", "pii_type", "column", column, "value", type),
                "policy-owner", Instant.EPOCH, Instant.EPOCH);
    }
}
