package org.pangrova.persistence.security.postgresql.mask;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.ContainerTestBase;

import static org.assertj.core.api.Assertions.assertThat;

/** Table-scoped policy enumeration must include every active column and survive reopening. */
class JdbcColumnMaskStoreTest extends ContainerTestBase {
    @Test
    void loadsAllActiveColumnsOnlyFromTheSelectedTableAndKeepsColumnLookupExact() throws java.sql.SQLException {
        var dataSource = MigratedPostgres.create();
        var store = new JdbcColumnMaskStore(dataSource);
        store.saveColumnMask(mask("first", "cat", "sch", "orders", "region", true));
        store.saveColumnMask(mask("second", "cat", "sch", "orders", "secret", true));
        store.saveColumnMask(mask("disabled", "cat", "sch", "orders", "disabled", false));
        store.saveColumnMask(mask("other_cat", "other", "sch", "orders", "region", true));
        store.saveColumnMask(mask("other_schema", "cat", "other", "orders", "region", true));
        store.saveColumnMask(mask("other_table", "cat", "sch", "another", "region", true));
        assertThat(store.getTableMasks("cat", "sch", "orders")).extracting(ColumnMask::columnName)
                .containsExactly("region", "secret");
        var first = store.getColumnMasks("cat", "sch", "orders", "region");
        assertThat(first).singleElement().satisfies(mask -> assertThat(mask.maskName()).isEqualTo("first"));
        var reopened = new JdbcColumnMaskStore(dataSource);
        assertThat(reopened.getTableMasks("cat", "sch", "orders")).hasSize(2);
        reopened.deleteMask(first.get(0).maskId());
        assertThat(store.getTableMasks("cat", "sch", "orders")).singleElement()
                .satisfies(mask -> assertThat(mask.columnName()).isEqualTo("secret"));
    }

    @Test
    void savingTheSameMaskNameReplacesTheExpressionInPlace() throws java.sql.SQLException {
        var dataSource = MigratedPostgres.create();
        var store = new JdbcColumnMaskStore(dataSource);
        store.saveColumnMask(mask("auto_pii_email", "cat", "sch", "orders", "email", true));
        var original = store.getColumnMasks("cat", "sch", "orders", "email").get(0);

        store.saveColumnMask(new ColumnMask(0, "auto_pii_email", "cat", "sch", "orders",
                "email", "mask_phone", List.of(), List.of(), true, null));

        assertThat(store.getColumnMasks("cat", "sch", "orders", "email")).singleElement()
                .satisfies(mask -> {
                    assertThat(mask.maskId()).isEqualTo(original.maskId());
                    assertThat(mask.maskExpression()).isEqualTo("mask_phone");
                });
        assertThat(store.getTableMasks("cat", "sch", "orders")).hasSize(1);
    }

    @Test
    void aCapturedTableIdOwnsMasksAcrossNamesButNeverCapturesAReplacementTable() throws Exception {
        var source = MigratedPostgres.create();
        var store = new JdbcColumnMaskStore(source);
        var current = java.util.UUID.randomUUID();
        var other = java.util.UUID.randomUUID();
        store.saveColumnMask(new ColumnMask(0, "origin", "cat", "db", "old", "email", "'x'",
                List.of(), List.of(), true, current));
        store.saveColumnMask(new ColumnMask(0, "replacement", "cat", "db", "new", "email", "'y'",
                List.of(), List.of(), true, other));
        store.saveColumnMask(mask("unbound", "cat", "db", "new", "extra", true));
        assertThat(store.getMasksForCurrentTable(current, "cat", "db", "new"))
                .extracting(ColumnMask::maskName).containsExactly("origin", "unbound");
        assertThat(store.getMasksForCurrentTable(null, "cat", "db", "new"))
                .extracting(ColumnMask::maskName).containsExactly("replacement", "unbound");
        try (var tx = source.getConnection()) {
            assertThat(JdbcColumnMaskStore.listForCurrentTable(tx, current, "cat", "db", "new",
                    java.util.Set.of("email"))).extracting(ColumnMask::maskName).containsExactly("origin");
            assertThat(JdbcColumnMaskStore.listForCurrentTable(tx, null, "cat", "db", "new",
                    java.util.Set.of("email"))).extracting(ColumnMask::maskName).containsExactly("replacement");
            assertThat(JdbcColumnMaskStore.listForCurrentTable(tx, current, "cat", "db", "new",
                    java.util.Set.of())).isEmpty();
            assertThat(JdbcColumnMaskStore.listEnabledForColumns(tx, "cat", "db", "new",
                    java.util.Set.of("extra"))).extracting(ColumnMask::maskName).containsExactly("unbound");
        }
    }

    private static ColumnMask mask(String name, String catalog, String schema, String table, String column,
            boolean enabled) {
        return new ColumnMask(0, name, catalog, schema, table, column, "NULL", List.of(), List.of(), enabled, null);
    }
}
