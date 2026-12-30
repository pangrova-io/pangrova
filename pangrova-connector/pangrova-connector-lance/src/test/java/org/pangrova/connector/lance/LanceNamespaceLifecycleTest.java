package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.WriteParams;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.testing.testkit.MetaFixtureProcess;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.io.DataInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** MetaServer owns the namespace. The connector's exact lookup must never fall back to discovery. */
class LanceNamespaceLifecycleTest {
    @TempDir Path root;

    @Test
    void namespaceLifecycleIsAtomicAndMetadataOnly() throws Exception {
        var directory = Files.createDirectory(root.resolve("authority"));
        String uri = root.resolve("external.lance").toString();
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(64, true))));
        try (var allocator = new RootAllocator();
                var dataset = Dataset.create(allocator, uri, schema, new WriteParams.Builder().build())) {
            var process = MetaFixtureProcess.start(directory, "org.pangrova.metastore.client.LiveFileAuthority",
                    "lance-namespace");
            try (var input = new DataInputStream(process.getInputStream())) {
                assertThat(process.waitFor(3, TimeUnit.MINUTES)).as("Meta namespace process").isTrue();
                assertThat(process.exitValue()).as("See %s", directory.resolve("authority.log")).isZero();
                assertThat(input.readBoolean()).isTrue();
                assertThat(input.read()).isEqualTo(-1);
            } finally {
                if (process.isAlive()) process.destroyForcibly().waitFor();
            }
            try (var reopened = Dataset.open(uri, allocator)) {
                assertThat(reopened.version()).isEqualTo(dataset.version());
                assertThat(reopened.getSchema()).isEqualTo(schema);
                assertThat(reopened.countRows()).isZero();
            }
        }
    }

    @Test
    void exactTableLookupsNeverEnumerateAnUnrelatedName() {
        var deployment = new SourceCatalogDeployment("lake", "catalog-inc", 2);
        var session = LanceSplitManagerTest.session("tenant-a");
        var first = table("managed", "managed-id");
        var second = table("Managed", "managed-case-id");
        var rows = List.of(first, second).stream().map(LanceCatalogStore::state).toList();
        var reads = new ArrayList<SourceTableKey>();
        var observed = (ManagedSourceCatalog) java.lang.reflect.Proxy.newProxyInstance(
                ManagedSourceCatalog.class.getClassLoader(), new Class<?>[]{ManagedSourceCatalog.class},
                (proxy, method, args) -> {
                    if ("deployment".equals(method.getName())) return deployment;
                    if (!"load".equals(method.getName())) throw new AssertionError(method);
                    var requested = (SourceTableKey) args[0];
                    reads.add(requested);
                    return rows.stream().filter(row -> row.key().equals(requested)).findFirst();
                });
        var lookup = new LanceMetadata(deployment.catalog(), root.toString(),
                () -> new LanceCatalogStore(observed, 1), Optional.empty());
        assertThat(lookup.supportsExactTableNameLookup()).isTrue();
        assertThat(lookup.discoverRead(session, first.table()).handle()).isEqualTo(first);
        assertThat(lookup.discoverRead(session, second.table()).handle()).isEqualTo(second);
        var absent = new SchemaTableName("Exact", "MANAGED");
        assertThat(lookup.discoverRead(session, absent)).isNull();
        assertThat(reads).containsExactly(rows.get(0).key(), rows.get(1).key(), new SourceTableKey("tenant-a", absent));
    }

    private LanceTableHandle table(String name, String id) {
        var column = new LanceColumn("id", PangrovaType.BIGINT,
                PangrovaTypeConverter.toType(PangrovaType.BIGINT).getTypeSignature());
        return new LanceTableHandle("lake", "tenant-a", new SchemaTableName("Exact", name),
                id, root.resolve(id + ".lance").toString(), List.of(column), Map.of(), new byte[32], 0, 1, 0);
    }
}
