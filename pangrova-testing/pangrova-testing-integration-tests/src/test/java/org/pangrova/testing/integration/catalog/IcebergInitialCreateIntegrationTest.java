package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import java.net.URL;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Independently installed SDK role with real versioned provider IO and a single-table Meta port fixture. */
public final class IcebergInitialCreateIntegrationTest {
    private static final SchemaTableName NAME = new SchemaTableName("db", "docs");

    private IcebergInitialCreateIntegrationTest() {}

    static void exercise(Path scratch, Path plugins, StorageType provider, boolean restart) throws Exception {
        if (provider == StorageType.S3) {
            S3SdkWireFixture.exercise(scratch, "fixture-bucket", fixture -> {
                fixture.wire().allowOrdinaryCurrentReads("warehouse/db/");
                verify(plugins, provider,
                    fixture.wire().endpoint(), fixture::provider, restart, () -> fixture.wire().requests().stream()
                            .filter(request -> "PUT".equals(request.method())).count());
            });
        } else {
            OssSdkWireFixture.exerciseDefaultTrust(scratch, "iceberg-initial-create", fixture -> {
                fixture.wire().allowOrdinarySdkIo("/fixture-bucket/warehouse/db/");
                verify(plugins, provider, fixture.wire().endpoint(), fixture::provider, restart,
                    () -> fixture.wire().requests().stream()
                            .filter(request -> "PUT".equals(request.method())).count());
            });
        }
    }

    private static void verify(Path plugins, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, boolean restart, LongSupplier puts) throws Exception {
        var descriptor = descriptor(provider, endpoint);
        var authority = new InitialPointer();
        var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("alice", "lake",
                "db", "UTC", "en", Map.of(), "tenant", "", "initial-create-first-insert"));
        var inventory = open(plugins, authority);
        try {
            var connector = inventory.create(inventory.sealForPublication(descriptor));
            try {
                var metadata = connector.getMetadata(session);
                var declaration = new ConnectorTableMetadata(NAME, List.of("id"),
                        List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                        Map.of("format-version", "2"));
                long before = puts.getAsLong();
                assertThatThrownBy(() -> metadata.createTable(session, declaration))
                        .hasMessageContaining("create table");
                assertThat(puts.getAsLong() - before).isOne();
                assertThat(authority.head.headRevision()).isOne();
                if (!restart) verifyFirstAppend(connector, session, descriptor, stores, authority, puts);
            } finally {
                connector.shutdown();
            }
        } finally {
            inventory.shutdown();
        }
        if (restart) {
            var fresh = open(plugins, authority);
            try {
                var connector = fresh.create(fresh.sealForPublication(descriptor));
                try {
                    verifyFirstAppend(connector, session, descriptor, stores, authority, puts);
                } finally {
                    connector.shutdown();
                }
            } finally {
                fresh.shutdown();
            }
        }
    }

    private static PluginConnectorHandleFactory open(Path plugins, InitialPointer authority) {
        ClassLoader parent = new ClassLoader(IcebergInitialCreateIntegrationTest.class.getClassLoader()) {
            @Override public Enumeration<URL> getResources(String name) throws java.io.IOException {
                if (name.equals("META-INF/services/" + ConnectorFactory.class.getName())) {
                    return Collections.emptyEnumeration();
                }
                return super.getResources(name);
            }
        };
        return new PluginConnectorHandleFactory(parent, ignored -> "fixture", ignored -> Optional.empty(),
                ignored -> Optional.empty(), Optional.of(plugins), ignored -> Optional.empty(),
                ignored -> Optional.empty(), ignored -> Optional.empty(), ignored -> Optional.of(authority));
    }

    private static void verifyFirstAppend(CatalogHandle connector, ConnectorSession session,
            CatalogDescriptor descriptor, Supplier<ObjectStoreAccessorProvider> stores, InitialPointer authority,
            LongSupplier puts) throws Exception {
        var initial = authority.head;
        String scheme = java.net.URI.create(initial.location()).getScheme();
        var provider = StorageType.valueOf(scheme.toUpperCase(java.util.Locale.ROOT));
        String prefix = "native.storage." + scheme + ".";
        var location = ObjectLocation.forRoot("iceberg-warehouse", provider, initial.location(),
                descriptor.properties().get(prefix + "endpoint"), descriptor.properties().get(prefix + "region"),
                Map.of(), Map.of("path-style-access", "true"));
        try (var store = stores.get()) {
            var files = store.accessor(location.profile());
            var path = initial.metadataLocation().substring(initial.location().length() + 1);
            var revision = files.headExactVersion(location, path);
            byte[] emptyBytes;
            try (var input = files.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                emptyBytes = input.readAllBytes();
            }
            var empty = TableMetadataParser.read(new InMemoryInputFile(initial.metadataLocation(), emptyBytes));
            assertThat(empty.currentSnapshot()).isNull();
            assertThat(empty.uuid()).isEqualTo(initial.tableUuid());
            assertThat(empty.lastSequenceNumber()).isZero();
            var frozen = IcebergOriginalEmptyReadFixture.capture(connector, session, NAME);
            long before = puts.getAsLong();
            append(connector, session, List.of(List.of(), List.of()));
            assertThat(puts.getAsLong()).isEqualTo(before);
            assertThat(authority.head).isEqualTo(initial);
            append(connector, session, List.of(List.of(7L)));
            assertThat(authority.head.previousMetadataLocation()).isEqualTo(initial.metadataLocation());
            append(connector, session, List.of(List.of(), List.of(9L)));
            assertThat(authority.head.headRevision()).isEqualTo(3);
            before = puts.getAsLong();
            append(connector, session, List.of(List.of(), List.of()));
            assertThat(puts.getAsLong()).isEqualTo(before);
            assertThat(authority.head.headRevision()).isEqualTo(3);
            IcebergOriginalEmptyReadFixture.verifyAfterFirstAppend(connector, session, NAME, frozen);
            try (var input = files.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                assertThat(input.readAllBytes()).containsExactly(emptyBytes);
            }
            var next = authority.head.metadataLocation();
            var selected = files.headExactVersion(location, next.substring(initial.location().length() + 1));
            try (var input = files.openRevisionRange(location, selected, 0, selected.sizeBytes())) {
                var table = TableMetadataParser.read(new InMemoryInputFile(next, input.readAllBytes()));
                assertThat(table.uuid()).isEqualTo(empty.uuid());
                assertThat(table.currentSnapshot().sequenceNumber()).isEqualTo(2);
                assertThat(table.currentSnapshot().summary()).containsEntry("total-records", "2");
            }
        }
    }

    private static void append(CatalogHandle connector, ConnectorSession session, List<List<Long>> partitions) {
        var metadata = connector.getMetadata(session);
        var output = metadata.beginInsert(session, metadata.getTableHandle(session, NAME));
        var fragments = new ArrayList<byte[]>();
        for (var values : partitions) {
            try (var sink = connector.getPageSinkProvider().createPageSink(null, session, output)) {
                if (!values.isEmpty()) {
                    sink.appendPage(new Page(List.of("id"),
                            values.stream().map(id -> TypedRow.builder().putLong("id", id).build()).toList()));
                }
                fragments.add(sink.finishWithMetadata());
            }
        }
        long rows = partitions.stream().mapToLong(List::size).sum();
        var counts = metadata.finishDistributedWrite(session, output, fragments);
        assertThat(counts.rowsWritten()).isEqualTo(rows);
        assertThat(counts.affectedRows()).isEqualTo(rows);
    }

    private static CatalogDescriptor descriptor(StorageType provider, String endpoint) {
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        String prefix = "native.storage." + scheme + ".";
        var properties = Map.of("type", "meta", "warehouse", scheme + "://fixture-bucket/warehouse",
                prefix + "endpoint", endpoint, prefix + "region", provider == StorageType.S3 ? "us-west-1" : "cn-hangzhou",
                prefix + "path-style-access", "true", prefix + "tls-enabled", "true",
                prefix + "access-key", "fixture", prefix + "secret-key", "fixture");
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"));
    }

    private static final class InitialPointer implements ManagedTableCatalogAuthority {
        private static final Namespace DB = new Namespace("db", Map.of(), 1);
        private Table head;

        @Override public Observation namespace(Actor actor, String namespace) {
            requireOwner(actor, namespace);
            return new Observation(true, List.of(DB), List.of());
        }

        @Override public Observation table(Actor actor, String namespace, String table) {
            requireOwner(actor, namespace);
            assertThat(table).isEqualTo(NAME.table());
            return new Observation(head != null, List.of(), head == null ? List.of() : List.of(head));
        }

        @Override public Receipt createTable(Actor actor, String namespace, String table, String uuid,
                String location, String metadata, int version) {
            requireOwner(actor, namespace);
            assertThat(table).isEqualTo(NAME.table());
            assertThat(head).isNull();
            assertThat(metadata).startsWith(location + "/metadata/");
            head = new Table(namespace, table, uuid, location, metadata, null, version, 1);
            return Receipt.unknown("create table acknowledgement lost");
        }

        @Override public Receipt commitTable(Actor actor, String namespace, String table, String uuid,
                long revision, String previous, int version, String next) {
            requireOwner(actor, namespace);
            if (!head.table().equals(table) || !head.tableUuid().equals(uuid) || head.headRevision() != revision
                    || !head.metadataLocation().equals(previous)) return Receipt.conflict("stale head");
            head = new Table(namespace, table, uuid, head.location(), next, previous, version, revision + 1);
            return new Receipt(Outcome.APPLIED, 1, revision + 1, next, "applied");
        }

        private static void requireOwner(Actor actor, String namespace) {
            assertThat(actor).isEqualTo(new Actor("tenant", "alice"));
            assertThat(namespace).isEqualTo(DB.namespace());
        }

        @Override public Observation listNamespaces(Actor actor) { throw new AssertionError(); }
        @Override public Observation listTables(Actor actor, String name) { throw new AssertionError(); }
        @Override public Receipt createNamespace(Actor actor, String name, Map<String, String> properties) {
            throw new AssertionError();
        }
        @Override public Receipt alterNamespace(Actor actor, String name, long revision, Map<String, String> updates,
                List<String> removals) { throw new AssertionError(); }
        @Override public Receipt dropNamespace(Actor actor, String name, long revision) { throw new AssertionError(); }
        @Override public Receipt renameTable(Actor actor, String name, String table, String uuid, long revision,
                String path, String nextNamespace, String nextTable) { throw new AssertionError(); }
        @Override public Receipt dropTable(Actor actor, String name, String table, String uuid, long revision,
                String path) { throw new AssertionError(); }
    }
}
