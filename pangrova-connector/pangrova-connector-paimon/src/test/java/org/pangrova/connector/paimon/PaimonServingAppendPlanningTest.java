package org.pangrova.connector.paimon;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.types.enums.PangrovaType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Runs the official SDK planner and serving SPI, without a journal, provider write, or Native dispatch. */
class PaimonServingAppendPlanningTest {
    private static final SchemaTableName TABLE = new SchemaTableName("db", "events");
    private static final String HASH = "a".repeat(64);

    @Test
    void originalParentPassesThroughServingCodecButDoesNotEnablePublicWrites() {
        var state = new AtomicReference<>(selected());
        var connector = connector(state);
        var caller = session();
        var metadata = connector.getMetadata(caller);
        var table = metadata.getTableHandle(caller, TABLE);
        assertThat(metadata.getTableCapabilities(caller, table).supportsWrite()).isFalse();
        var output = (PaimonOutputTableHandle) metadata.beginInsert(caller, table);
        assertThat(output.authoritativeAppend().orElseThrow().parent()).contains(state.get().publication());
        assertThat(output.writeBaseSnapshotId()).hasValue(4L);
        var codec = connector.getOutputHandleCodec();
        var decoded = codec.deserialize(codec.codecVersion(), codec.serialize(output));
        assertThat(decoded).isEqualTo(output);
        assertThat(codec.writeColumnNames(decoded)).containsExactly("id");
        var other = PaimonOutputHandleCodec.forServingCatalog("other");
        assertThatThrownBy(() -> other.deserialize(codec.codecVersion(), codec.serialize(output)))
                .hasMessageContaining("serving catalog");
        var external = new PaimonOutputTableHandle(output.schemaName(), output.tableName(), output.tableLocation(),
                output.tableUuid(), output.schemaFingerprint(), output.rowTypeJson(), output.layout(),
                new PaimonOutputTableHandle.WriteSemantics(Map.of(), "INSERT", 4, output.stagedFileNames(),
                        Optional.empty(), Optional.empty()));
        assertThatThrownBy(() -> codec.serialize(external)).hasMessageContaining("serving catalog");
        assertThatThrownBy(() -> codec.deserialize(codec.codecVersion(), new PaimonOutputHandleCodec()
                .serialize(external))).hasMessageContaining("serving catalog");
        assertThatThrownBy(() -> metadata.beginInsert(caller, table.withTimeTravelSnapshot("4")))
                .hasMessageContaining("historical selection");

        var original = state.get();
        var next = new PaimonRetainedPublication(original.publication().root(), UUID.randomUUID(), 5,
                HASH, HASH, HASH, 1);
        state.set(new PaimonServingCatalog.Selected(next, original.seed(), original.declaration()));
        assertThatThrownBy(() -> metadata.beginInsert(caller, table))
                .hasMessageContaining("current original accepted publication");
        var newTable = metadata.getTableHandle(caller, TABLE);
        assertThat(metadata.beginInsert(caller, newTable).writeBaseSnapshotId()).hasValue(5);
        // Previously issued bytes remain reopenable against their original parent after the head advances.
        assertThat(codec.deserialize(codec.codecVersion(), codec.serialize(output))).isEqualTo(output);
    }

    private static PaimonServingCatalog.Selected selected() {
        String location = "s3://fixture-bucket/warehouse/events";
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", UUID.randomUUID().toString(),
                1), "paimon", Map.of("warehouse", "s3://fixture-bucket/warehouse"), Set.of("tenant"));
        var seed = new PaimonSdkCatalogFormat().initialSchema(new ConnectorTableMetadata(TABLE, List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                Map.of("bucket", "2", "bucket-key", "id")), location);
        var root = new PaimonRetainedPublication.Root(declaration.deployment(), "tenant", UUID.randomUUID(), "main",
                TABLE.schema(), TABLE.table(), new CatalogObjectMembership.Scope(HASH, location), 0,
                seed.fingerprint());
        return new PaimonServingCatalog.Selected(
                new PaimonRetainedPublication(root, UUID.randomUUID(), 4, HASH, HASH, HASH, 1), seed, declaration);
    }

    private static PaimonServingConnector connector(AtomicReference<PaimonServingCatalog.Selected> state) {
        // Selection is the only permitted host interaction: this is planning, not a pin, write or publication.
        var host = (PaimonServingCatalog) Proxy.newProxyInstance(PaimonServingCatalog.class.getClassLoader(),
                new Class<?>[] {PaimonServingCatalog.class}, (instance, method, arguments) -> {
                    if (!method.getName().equals("select")) throw new AssertionError(method);
                    assertThat(arguments[0]).isEqualTo(new SourceTableKey("tenant", TABLE));
                    assertThat(arguments[1]).isEqualTo(OptionalLong.empty());
                    return Optional.of(state.get());
                });
        return new PaimonServingConnector("lake", Map.of(), Optional.of(host), Optional.empty(), ignored -> {
            throw new AssertionError("Output planning must not access storage");
        });
    }

    private static ConnectorSession session() {
        return new ConnectorSession() {
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
            @Override public String getUser() { return "writer"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
        };
    }
}
