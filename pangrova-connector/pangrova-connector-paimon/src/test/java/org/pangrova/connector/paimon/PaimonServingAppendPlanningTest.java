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

    @Test
    void fixedWriteOnlyAppendUsesOneWriterAndRequiresAnExplicitBucketKey() {
        var format = new PaimonSdkCatalogFormat();
        var fixed = selected(Map.of("bucket", "2", "bucket-key", "id", "write-only", "true"));
        assertThat(format.requiresSingleIssuedWriter(fixed.seed())).isTrue();
        assertThat(format.requiresSingleIssuedWriter(selected().seed())).isFalse();
        var caller = session();
        var metadata = connector(new AtomicReference<>(fixed)).getMetadata(caller);
        var handle = metadata.getTableHandle(caller, TABLE);
        assertThat(metadata.supportsOriginalSdkInsert(caller, handle)).isTrue();
        assertThat(metadata.supportsOriginalSdkDelete(caller, handle)).isFalse();
        assertThat(metadata.supportsOriginalSdkMerge(caller, handle)).isFalse();
        assertThatThrownBy(() -> selected(Map.of("write-only", "true")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> selected(Map.of("bucket", "2", "bucket-key", "id",
                "write-only", "true", "deletion-vectors.enabled", "true")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void writeOnlyMowRequiresExplicitDeclarationAndIndependentCompactionQualification() {
        var properties = Map.of("primary-key", "id", "bucket", "1", "write-only", "true",
                "deletion-vectors.enabled", "true", "deletion-vectors.merge-on-read", "false");
        for (String option : List.of("write-only", "deletion-vectors.enabled", "deletion-vectors.merge-on-read")) {
            var incomplete = new java.util.HashMap<>(properties);
            incomplete.remove(option);
            assertThatThrownBy(() -> selected(incomplete)).isInstanceOf(IllegalArgumentException.class);
        }
        var original = selected(properties);
        var schema = org.apache.paimon.schema.TableSchema.fromJson(original.seed().json());
        assertThat(PaimonFixedPrimaryKeyWriteEffect.writeOnlyMow(schema)).isTrue();
        assertThat(PaimonFixedPrimaryKeyWriteEffect.supportsInsert(schema)).isFalse();
        var caller = session();
        var metadata = connector(new AtomicReference<>(original)).getMetadata(caller);
        var table = metadata.getTableHandle(caller, TABLE);
        assertThat(metadata.supportsOriginalSdkInsert(caller, table)).isFalse();
        assertThat(metadata.supportsOriginalSdkDelete(caller, table)).isFalse();
        assertThat(metadata.supportsOriginalSdkMerge(caller, table)).isFalse();
        assertThatThrownBy(() -> metadata.beginInsert(caller, table)).hasMessageContaining("read-only");
    }

    @Test
    void managedLookupAppendDoesNotAuthorizeReadsOrOtherMutations() {
        var properties = Map.of("primary-key", "id", "bucket", "1", "write-only", "true",
                "changelog-producer", "lookup", "deletion-vectors.enabled", "true",
                "deletion-vectors.merge-on-read", "true", "manifest.merge-min-count", "1000");
        var selected = selected(properties);
        var format = new PaimonSdkCatalogFormat();
        assertThat(format.requiresSingleIssuedWriter(selected.seed())).isTrue();
        var connection = connector(new AtomicReference<>(selected), true);
        var caller = session();
        var metadata = connection.getMetadata(caller);
        var handle = metadata.getTableHandle(caller, TABLE);
        assertThat(metadata.supportsOriginalSdkInsert(caller, handle)).isTrue();
        assertThat(metadata.supportsOriginalSdkDelete(caller, handle)).isFalse();
        assertThat(metadata.supportsOriginalSdkMerge(caller, handle)).isFalse();
        assertThatThrownBy(() -> metadata.getTableStatistics(caller, handle))
                .isInstanceOf(SecurityException.class).hasMessageContaining("LOOKUP metadata requires");
        var output = (PaimonOutputTableHandle) metadata.beginInsert(caller, handle);
        assertThat(output.authoritativeAppend().orElseThrow().parent()).contains(selected.publication());
        assertThat(output.writeMode()).isEqualTo("INSERT");
        assertThatThrownBy(() -> metadata.beginInsert(caller, handle.withTimeTravelSnapshot("4")))
                .hasMessageContaining("historical selection");
        assertThatThrownBy(() -> connection.getSplitManager().getSplits(
                org.pangrova.connector.api.transaction.ConnectorTransactionHandle.empty(), caller, handle,
                org.pangrova.connector.api.metadata.DynamicFilter.ALL,
                org.pangrova.connector.api.metadata.Constraint.EMPTY))
                .hasMessageContaining("does not authorize ordinary row reads");
        for (String name : List.of("write-only", "deletion-vectors.enabled",
                "deletion-vectors.merge-on-read", "changelog-producer", "primary-key")) {
            var incomplete = new java.util.HashMap<>(properties);
            incomplete.remove(name);
            assertThatThrownBy(() -> selected(incomplete)).isInstanceOf(IllegalArgumentException.class);
        }
        var invalid = new java.util.HashMap<>(properties);
        invalid.put("changelog-producer", "input");
        assertThatThrownBy(() -> selected(invalid)).hasMessageContaining("S3 LOOKUP");
        assertThatThrownBy(() -> format.initialSchema(new ConnectorTableMetadata(TABLE, List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), properties),
                "oss://fixture-bucket/warehouse/events")).hasMessageContaining("S3 LOOKUP");
    }

    @Test
    void sdkAdditionPreservesTheUnpublishedFixedKeyAndBindsTheNewPhysicalDeclaration() {
        var format = new PaimonSdkCatalogFormat();
        var original = selected(Map.of("primary-key", "id", "bucket", "1"));
        var root = original.publication().root();
        var seed = original.seed();
        var next = format.addUnpublishedBigint(root, seed, "score");
        var prior = org.apache.paimon.schema.TableSchema.fromJson(seed.json());
        var schema = org.apache.paimon.schema.TableSchema.fromJson(next.json());
        assertThat(schema.id()).isOne();
        assertThat(schema.fields()).hasSize(2).startsWith(prior.fields().get(0));
        assertThat(schema.fields().get(1).name()).isEqualTo("score");
        assertThat(schema.fields().get(1).type()).isEqualTo(org.apache.paimon.types.DataTypes.BIGINT());
        assertThat(schema.primaryKeys()).containsExactly("id");
        assertThat(next.fingerprint()).isNotEqualTo(seed.fingerprint());
        var evolved = new PaimonRetainedPublication.Root(root.deployment(), root.tenant(), root.tableUuid(),
                root.branch(), root.schema(), root.table(), root.scope(), 1, next.fingerprint());
        var current = new PaimonServingCatalog.Initial(evolved, UUID.randomUUID(), next, original.declaration());
        var empty = format.emptySelection(current);
        assertThat(empty.snapshotId()).isEmpty();
        for (String unavailable : List.of("-1", "0", "1")) {
            assertThatThrownBy(() -> empty.handle().withTimeTravelSnapshot(unavailable))
                    .hasMessageContaining("immutable");
        }
        assertThat(empty.handle().tableIdentity().orElseThrow().schemaFingerprint())
                .isEqualTo(next.fingerprint());
        assertThatThrownBy(() -> format.addUnpublishedBigint(root, seed, "ID"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> format.addUnpublishedBigint(evolved, next, "later"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> format.addUnpublishedBigint(root, next, "another"))
                .isInstanceOf(IllegalStateException.class);
        var append = selected();
        assertThatThrownBy(() -> format.addUnpublishedBigint(append.publication().root(), append.seed(), "score"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void mixedAppendBindsThePriorReceiptAndTheNewDeclarationIndependently() {
        var format = new PaimonSdkCatalogFormat();
        var original = selected(Map.of("primary-key", "id", "bucket", "1"));
        var publication = original.publication();
        var seed = original.seed();
        var next = format.addUnpublishedBigint(publication.root(), seed, "score");
        var pending = new PaimonServingCatalog.Selected(publication, seed, original.declaration(), Optional.of(next));
        var connector = connector(new AtomicReference<>(pending));
        var caller = session();
        var metadata = connector.getMetadata(caller);
        var table = metadata.getTableHandle(caller, TABLE);
        var output = (PaimonOutputTableHandle) metadata.beginInsert(caller, table);
        var codec = connector.getOutputHandleCodec();
        var reopened = (PaimonOutputTableHandle) codec.deserialize(codec.codecVersion(), codec.serialize(output));
        assertThat(reopened).isEqualTo(output);
        var append = reopened.authoritativeAppend().orElseThrow();
        assertThat(append.parent()).contains(publication);
        assertThat(append.parentSeedSha256()).isEqualTo(seed.sha256());
        assertThat(append.parentSchemaUri()).isEqualTo(seed.objectUri());
        assertThat(append.root().schemaId()).isOne();
        assertThat(append.seed()).isEqualTo(next);
        assertThat(pending.physical()).isEqualTo(original);
        assertThatThrownBy(() -> new org.pangrova.protocol.catalog.PaimonAppendSelection(append.root(),
                append.revision(), append.snapshot(), next, append.parent(), next.sha256()))
                .isInstanceOf(IllegalArgumentException.class);
        var wrong = new PaimonRetainedPublication.Root(append.root().deployment(), "other", append.root().tableUuid(),
                "main", TABLE.schema(), TABLE.table(), append.root().scope(), 1, next.fingerprint());
        assertThatThrownBy(() -> new org.pangrova.protocol.catalog.PaimonAppendSelection(wrong,
                append.revision(), append.snapshot(), next, append.parent(), seed.sha256()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static PaimonServingCatalog.Selected selected() {
        return selected(Map.of("bucket", "2", "bucket-key", "id"));
    }

    private static PaimonServingCatalog.Selected selected(Map<String, String> options) {
        var original = initial(options);
        return new PaimonServingCatalog.Selected(
                new PaimonRetainedPublication(original.root(), UUID.randomUUID(), 4, HASH, HASH, HASH, 1),
                original.seed(), original.declaration());
    }

    static PaimonServingCatalog.Initial initial(Map<String, String> options) {
        var uuid = UUID.randomUUID();
        String location = "s3://fixture-bucket/warehouse/pg-" + uuid;
        var properties = Map.of("warehouse", "s3://fixture-bucket/warehouse", "type", "meta",
                "native.storage.s3.endpoint", "https://fixture.invalid", "native.storage.s3.region", "us-west-1",
                "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
                "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture");
        var deployment = new SourceCatalogDeployment("lake", UUID.randomUUID().toString(), 1);
        var declaration = new SourceCatalogDeclaration(deployment, "paimon", properties, Set.of("tenant"));
        var format = new PaimonSdkCatalogFormat();
        var seed = format.initialSchema(new ConnectorTableMetadata(TABLE, List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                options), location);
        var root = new PaimonRetainedPublication.Root(declaration.deployment(), "tenant", uuid, "main",
                TABLE.schema(), TABLE.table(), format.scope(properties, location), 0,
                seed.fingerprint());
        return new PaimonServingCatalog.Initial(root, UUID.randomUUID(), seed, declaration);
    }

    private static PaimonServingConnector connector(AtomicReference<PaimonServingCatalog.Selected> state) {
        return connector(state, false);
    }

    private static PaimonServingConnector connector(AtomicReference<PaimonServingCatalog.Selected> state,
            boolean lookup) {
        // Only catalog selection and role checks are allowed before a read hold or write admission.
        var host = (PaimonServingCatalog) Proxy.newProxyInstance(PaimonServingCatalog.class.getClassLoader(),
                new Class<?>[] {PaimonServingCatalog.class}, (instance, method, arguments) -> {
                    if (lookup && method.getName().equals("supportsLookupMorRead")) {
                        assertThat(arguments[0]).isEqualTo(state.get());
                        return false;
                    }
                    if (!method.getName().equals("select")) throw new AssertionError(method);
                    var args = arguments.length == 3 && arguments[0] instanceof org.pangrova.connector.api.session.ConnectorSession
                            ? java.util.Arrays.copyOfRange(arguments, 1, 3) : arguments;
                    assertThat(args[0]).isEqualTo(new SourceTableKey("tenant", TABLE));
                    if (lookup) {
                        assertThat(args[1]).isIn(OptionalLong.empty(),
                                OptionalLong.of(state.get().publication().snapshot()));
                    } else {
                        assertThat(args[1]).isEqualTo(OptionalLong.empty());
                    }
                    return Optional.of(state.get());
                });
        return new PaimonServingConnector("lake", Map.of(), Optional.of(host), Optional.empty(), ignored -> {
            throw new AssertionError("Output planning must not access storage");
        });
    }

    static ConnectorSession session() {
        return session("tenant", "writer", Optional.empty());
    }

    static ConnectorSession session(String tenant, String actor, Optional<ConnectorQueryAuthority> authority) {
        return new ConnectorSession() {
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return authority; }
            @Override public String getUser() { return actor; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", tenant); }
        };
    }
}
