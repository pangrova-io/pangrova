package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceCatalogPaginationTest {
    @Test
    void servingNamesUseTheExactSessionAndNeverRetryDeniedRequestsByTenant() {
        var selected = LanceTestSessions.session("tenant-a");
        var other = LanceTestSessions.session("tenant-a");
        var names = ManagedSourceCatalog.SelectedNames.class;
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(names.getClassLoader(), new Class<?>[]{names},
                (proxy, method, args) -> {
                    if ("deployment".equals(method.getName())) {
                        return new SourceCatalogDeployment("lance_catalog", "catalog-inc", 2);
                    }
                    if (args[0] != selected) throw new SecurityException("Unexpected session");
                    return switch (method.getName()) {
                        case "selectedSchemaNames" -> List.of("Exact");
                        case "selectedTables" -> {
                            assertThat(args[1]).isEqualTo(Optional.of("Exact"));
                            yield List.of(new SchemaTableName("Exact", "orders"));
                        }
                        default -> throw new AssertionError(method);
                    };
                });
        var metadata = new LanceMetadata("lance_catalog", "s3://lake", () -> new LanceCatalogStore(authority),
                Optional.empty());
        assertThat(metadata.listSchemaNames(selected)).containsExactly("Exact");
        assertThat(metadata.hasExactSchemaName(selected, "Exact")).isTrue();
        assertThat(metadata.hasExactSchemaName(selected, "exact")).isFalse();
        assertThat(metadata.schemaProperties(selected, "Exact")).isEmpty();
        assertThat(metadata.listTables(selected, Optional.of("Exact")))
                .containsExactly(new SchemaTableName("Exact", "orders"));
        assertThatThrownBy(() -> metadata.listSchemaNames(other)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.listTables(other, Optional.of("Exact")))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void readsEverySchemaExactlyOnceThroughBoundedKeysetPages() {
        var expected = List.of("alpha", "beta", "delta", "gamma", "zeta");
        var cursors = new ArrayList<String>();
        var authority = authority((method, args) -> {
            if (!"listSchemas".equals(method)) throw new UnsupportedOperationException(method);
            assertThat(args[0]).isEqualTo("tenant-a");
            int limit = (int) args[2];
            assertThat(limit).isBetween(1, 2);
            String after = (String) args[1];
            cursors.add(after);
            return expected.stream().filter(value -> value.compareTo(after) > 0).limit(limit).toList();
        });

        assertThat(new LanceCatalogStore(authority, 2).listSchemas("lance_catalog", "tenant-a"))
                .containsExactlyElementsOf(expected);
        assertThat(cursors).containsExactly("", "beta", "gamma");
    }

    @Test
    void readsEveryTableExactlyOnceWithItsSchemaRestriction() {
        var expected = List.of(new SchemaTableName("db", "alpha"), new SchemaTableName("db", "beta"),
                new SchemaTableName("db", "delta"), new SchemaTableName("db", "gamma"),
                new SchemaTableName("db", "zeta"));
        var cursors = new ArrayList<SchemaTableName>();
        var authority = authority((method, args) -> {
            if (!"listTables".equals(method)) throw new UnsupportedOperationException(method);
            assertThat(args[0]).isEqualTo("tenant-a");
            assertThat(args[1]).isEqualTo(Optional.of("db"));
            int limit = (int) args[3];
            assertThat(limit).isBetween(1, 2);
            SchemaTableName after = (SchemaTableName) args[2];
            cursors.add(after);
            int start = expected.indexOf(after) + 1;
            return expected.subList(start, Math.min(start + limit, expected.size()));
        });

        assertThat(new LanceCatalogStore(authority, 2).list("lance_catalog", "tenant-a", Optional.of("db")))
                .containsExactlyElementsOf(expected);
        assertThat(cursors).containsExactly(new SchemaTableName("", ""),
                new SchemaTableName("db", "beta"), new SchemaTableName("db", "gamma"));
    }

    @Test
    void oneRowSchemaPagesReadTheTerminalEmptyPageWithoutGaps() {
        var expected = List.of("alpha", "beta", "delta");
        var cursors = new ArrayList<String>();
        var authority = authority((method, args) -> {
            if (!"listSchemas".equals(method)) throw new UnsupportedOperationException(method);
            assertThat(args[0]).isEqualTo("tenant-a");
            int limit = (int) args[2];
            assertThat(limit).isOne();
            String after = (String) args[1];
            cursors.add(after);
            return expected.stream().filter(value -> value.compareTo(after) > 0).limit(limit).toList();
        });

        assertThat(new LanceCatalogStore(authority, 1).listSchemas("lance_catalog", "tenant-a"))
                .containsExactlyElementsOf(expected);
        assertThat(cursors).containsExactly("", "alpha", "beta", "delta");
    }

    @Test
    void oneRowTablePagesUseTheOriginalScopeAndReadEveryTerminalPage() {
        var tables = List.of(new SchemaTableName("db", "alpha"), new SchemaTableName("db", "beta"),
                new SchemaTableName("paged", "t1"), new SchemaTableName("paged", "t2"),
                new SchemaTableName("paged", "t3"));
        var initial = new SchemaTableName("", "");
        for (var schema : List.of(Optional.of("paged"), Optional.<String>empty(), Optional.of("absent"))) {
            var expected = tables.stream().filter(table -> schema.isEmpty() || schema.get().equals(table.schema()))
                    .toList();
            var cursors = new ArrayList<SchemaTableName>();
            var authority = authority((method, args) -> {
                if (!"listTables".equals(method)) throw new UnsupportedOperationException(method);
                assertThat(args[0]).isEqualTo("tenant-a");
                assertThat(args[1]).isEqualTo(schema);
                int limit = (int) args[3];
                assertThat(limit).isOne();
                var after = (SchemaTableName) args[2];
                assertThat(after.equals(initial) || expected.contains(after)).isTrue();
                cursors.add(after);
                int start = expected.indexOf(after) + 1;
                return expected.subList(start, Math.min(start + limit, expected.size()));
            });

            assertThat(new LanceCatalogStore(authority, 1).list("lance_catalog", "tenant-a", schema))
                    .containsExactlyElementsOf(expected);
            var expectedCursors = new ArrayList<SchemaTableName>();
            expectedCursors.add(initial);
            expectedCursors.addAll(expected);
            assertThat(cursors).containsExactlyElementsOf(expectedCursors);
        }
    }

    @Test
    void schemaExistenceKeepsPresentAndAbsentNamesDistinct() {
        var names = new ArrayList<String>();
        var authority = authority((method, args) -> {
            if (!"schemaExists".equals(method)) throw new UnsupportedOperationException(method);
            assertThat(args[0]).isEqualTo("tenant-a");
            String schema = (String) args[1];
            names.add(schema);
            return "paged".equals(schema);
        });

        var store = new LanceCatalogStore(authority, 1);
        assertThat(store.schemaExists("lance_catalog", "tenant-a", "paged")).isTrue();
        assertThat(store.schemaExists("lance_catalog", "tenant-a", "absent")).isFalse();
        assertThat(names).containsExactly("paged", "absent");
    }

    @Test
    void emptySchemaDirectoryStopsAtItsFirstPage() {
        var cursors = new ArrayList<String>();
        var authority = authority((method, args) -> {
            if (!"listSchemas".equals(method)) throw new UnsupportedOperationException(method);
            assertThat(args[0]).isEqualTo("tenant-a");
            assertThat((int) args[2]).isOne();
            cursors.add((String) args[1]);
            return List.of();
        });

        assertThat(new LanceCatalogStore(authority, 1).listSchemas("lance_catalog", "tenant-a")).isEmpty();
        assertThat(cursors).containsExactly("");
    }

    @Test
    void rejectsNonPositiveOrUnboundedPageRequests() {
        var authority = authority((method, args) -> {
            throw new UnsupportedOperationException(method);
        });
        assertThatThrownBy(() -> new LanceCatalogStore(authority, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceCatalogStore(authority, ManagedSourceCatalog.MAX_LISTING_PAGE + 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ManagedSourceCatalog authority(Call call) {
        return (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class}, (proxy, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "toString" -> "pagination-authority";
                            case "hashCode" -> System.identityHashCode(proxy);
                            case "equals" -> proxy == args[0];
                            default -> throw new UnsupportedOperationException(method.getName());
                        };
                    }
                    if ("deployment".equals(method.getName())) {
                        return new SourceCatalogDeployment("lance_catalog", "test-incarnation", 1);
                    }
                    return call.invoke(method.getName(), args);
                });
    }

    @FunctionalInterface
    private interface Call {
        Object invoke(String method, Object[] args) throws Exception;
    }
}
