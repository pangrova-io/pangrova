package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.parser.api.ast.statement.AlterTableStatement.AddColumn;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaPaimonCreateTest {
    private static final String WAREHOUSE = "s3://fixture-bucket/warehouse";
    private static final String ACCEPTANCE = "a".repeat(64);
    private static final UUID TABLE = PaimonCreateDeclaration.tableId("tenant", "lake", "first", "query", ACCEPTANCE);
    private static final Map<String, String> PROPERTIES = Map.of(
            "warehouse", WAREHOUSE, "metastore", "pangrova",
            "native.storage.s3.endpoint", "https://fixture.invalid", "native.storage.s3.region", "us-west-1",
            "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
            "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture");

    @Test
    void installedSdkAuthorsAnExactInitialSchemaUnderTheAllocatedRoot() {
        var statement = parse("CREATE TABLE lake.db.events (event_id BIGINT)");
        var declaration = PaimonCreateDeclaration.build(statement, TABLE, PROPERTIES, Optional.empty());
        assertThat(declaration.uuid()).isEqualTo(TABLE);
        assertThat(declaration.root()).isEqualTo(WAREHOUSE + "/pg-" + TABLE);
        assertThat(declaration.storageNamespace()).matches("[0-9a-f]{64}");
        var schema = declaration.schema();
        assertThat(schema.objectUri()).isEqualTo(declaration.root() + "/schema/schema-0");
        assertThat(PaimonInitialSchema.expectedUri(declaration.root(), 0)).isEqualTo(schema.objectUri());
        assertThat(schema.json()).contains("event_id", "BIGINT").doesNotContain("fixture");
        assertThat(PaimonInitialSchema.restore(schema.fingerprint(), schema.objectUri(),
                schema.wire(), schema.sha256()))
                .isEqualTo(schema);
    }

    @Test
    void sdkUnpublishedDescriptionKeepsExplicitSqlCharacterWidths() {
        var statement = parse("CREATE TABLE lake.db.events (id BIGINT, code VARCHAR(7), tag CHAR(3), "
                + "label STRING, plain VARCHAR, alias CHAR, bytes VARBINARY)");
        var created = PaimonCreateDeclaration.build(statement, TABLE, PROPERTIES, Optional.empty());
        var columns = PaimonSchema.installed(Optional.empty(), format -> {
            var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "first", 1),
                    "tenant", TABLE, "main", "db", "events", format.scope(PROPERTIES, created.root()),
                    0, created.schema().fingerprint());
            return format.describeUnpublished(root, created.schema());
        });
        assertThat(ShowDescribeExecutor.describeRows(columns)).extracting(row -> row.getString("data_type"))
                .containsExactly("BIGINT", "VARCHAR(7)", "VARCHAR(3)", "VARCHAR", "VARCHAR", "VARCHAR",
                        "VARBINARY");
    }

    @Test
    void identityTracksTheExactAdmissionAndCatalogIncarnation() {
        assertThat(PaimonCreateDeclaration.tableId("tenant", "lake", "first", "query", ACCEPTANCE)).isEqualTo(TABLE);
        assertThat(PaimonCreateDeclaration.tableId("tenant", "lake", "next", "query", ACCEPTANCE)).isNotEqualTo(TABLE);
        assertThat(PaimonCreateDeclaration.tableId("other", "lake", "first", "query", ACCEPTANCE)).isNotEqualTo(TABLE);
        assertThat(PaimonCreateDeclaration.tableId("tenant", "lake", "first", "other", ACCEPTANCE)).isNotEqualTo(TABLE);
        assertThat(PaimonCreateDeclaration.tableId("tenant", "lake", "first", "query", "b".repeat(64)))
                .isNotEqualTo(TABLE);
    }

    @Test
    void partialImplicitOrUnsupportedDeclarationsCannotBecomeNativeTables() {
        for (String sql : new String[] {
                "CREATE TABLE db.events (event_id BIGINT)",
                "CREATE TABLE IF NOT EXISTS lake.db.events (event_id BIGINT)",
                "CREATE TABLE lake.db.events (event_id BIGINT NOT NULL)",
                "CREATE TABLE lake.db.events (event_id BIGINT) COMMENT 'ignored'"}) {
            var statement = parse(sql);
            assertThatThrownBy(() -> PaimonCreateDeclaration.build(statement, TABLE, PROPERTIES, Optional.empty()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("explicit ordinary");
        }
        var changed = new HashMap<>(PROPERTIES);
        changed.put("s3.endpoint", "https://alternate.invalid");
        var statement = parse("CREATE TABLE lake.db.events (event_id BIGINT)");
        assertThatThrownBy(() -> PaimonCreateDeclaration.build(statement, TABLE, changed, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void oversizedSdkSchemaIsRejectedBeforeSigning() {
        String columns = IntStream.range(0, 900).mapToObj(i -> "sample_measurement_number_" + i + " BIGINT")
                .collect(Collectors.joining(", "));
        var statement = parse("CREATE TABLE lake.db.events (" + columns + ")");
        assertThatThrownBy(() -> PaimonCreateDeclaration.build(statement, TABLE, PROPERTIES, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("48 KiB");
    }

    @Test
    void schemaIdZeroStillRequiresTheOriginalAppliedRevision() {
        var created = fixedPrimaryKey();
        assertThatThrownBy(() -> previous(created, created.schema(), 0, 0))
                .isInstanceOf(io.grpc.StatusRuntimeException.class)
                .hasMessageContaining("DATA_LOSS");
        assertThat(previous(created, created.schema(), 0, 7).schemaRevision()).isEqualTo(7);
    }

    @Test
    void onlyTheUnpublishedFixedPrimaryKeyDeclarationCanAddOneBigint() {
        var created = fixedPrimaryKey();
        var initial = previous(created, created.schema(), 0);
        var next = MetaPaimonAlterTask.add(add("score BIGINT"), initial, PROPERTIES, Optional.empty());
        assertThat(next.objectUri()).isEqualTo(created.root() + "/schema/schema-1");
        assertThat(PaimonInitialSchema.expectedUri(created.root(), 1)).isEqualTo(next.objectUri());
        assertThat(next.fingerprint()).isNotEqualTo(initial.fingerprint());
        var successor = previous(created, next, 1);
        PaimonSchema.installed(Optional.empty(), format -> {
            var zero = PaimonSchema.restore(format, PROPERTIES, initial);
            var one = PaimonSchema.restore(format, PROPERTIES, successor);
            assertThat(zero.seed()).isEqualTo(created.schema());
            assertThat(one.seed()).isEqualTo(next);
            assertThat(format.describeUnpublished(zero.root(), zero.seed()).columns()).containsExactly("id", "payload");
            var metadata = format.describeUnpublished(one.root(), one.seed());
            assertThat(metadata.columns()).containsExactly("id", "payload", "score");
            assertThat(metadata.typedColumns().get(2).type().name()).isEqualTo("BIGINT");
            assertThatThrownBy(() -> format.describeUnpublished(one.root(), zero.seed()))
                    .isInstanceOf(IllegalStateException.class);
            return metadata;
        });
        assertThatThrownBy(() -> MetaPaimonAlterTask.add(add("extra BIGINT"), successor, PROPERTIES, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaPaimonAlterTask.add(add("payload BIGINT"), initial, PROPERTIES, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaPaimonAlterTask.add(add("score INT"), initial, PROPERTIES, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void alteredStorageAndNonPrimaryDeclarationsDoNotEvolve() {
        var created = fixedPrimaryKey();
        var initial = previous(created, created.schema(), 0);
        var route = new HashMap<>(PROPERTIES);
        route.put("native.storage.s3.endpoint", "https://other.invalid");
        assertThatThrownBy(() -> MetaPaimonAlterTask.add(add("score BIGINT"), initial, route, Optional.empty()))
                .isInstanceOf(SecurityException.class).hasMessageContaining("namespace");
        route.put("warehouse", "s3://fixture-bucket/different");
        assertThatThrownBy(() -> MetaPaimonAlterTask.add(add("score BIGINT"), initial, route, Optional.empty()))
                .isInstanceOf(SecurityException.class).hasMessageContaining("root");
        var ordinary = PaimonCreateDeclaration.build(parse("CREATE TABLE lake.db.events (id BIGINT)"),
                TABLE, PROPERTIES, Optional.empty());
        assertThatThrownBy(() -> MetaPaimonAlterTask.add(add("score BIGINT"),
                previous(ordinary, ordinary.schema(), 0), PROPERTIES, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static PaimonCreateDeclaration fixedPrimaryKey() {
        return PaimonCreateDeclaration.build(parse("CREATE TABLE lake.db.events (id BIGINT, payload BIGINT, "
                + "PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet','bucket'='1')"),
                TABLE, PROPERTIES, Optional.empty());
    }

    private static PaimonCatalogClient.Schema previous(PaimonCreateDeclaration created,
            PaimonInitialSchema schema, long id) {
        return previous(created, schema, id, 7 + id);
    }

    private static PaimonCatalogClient.Schema previous(PaimonCreateDeclaration created,
            PaimonInitialSchema schema, long id, long revision) {
        return new PaimonCatalogClient.Schema("tenant", "user", "lake", "first", 1, "db", "events",
                created.uuid(), created.root(), Sha256Digests.sha256Hex(created.storageNamespace()),
                ByteString.copyFromUtf8("managed"), id, schema.fingerprint(), schema.sha256(), schema.wire(),
                "a".repeat(64), 1, java.util.UUID.fromString("50414e47-524f-8000-8000-000000000009"), revision, java.util.Optional.empty());
    }

    private static AddColumn add(String column) {
        return (AddColumn) new AntlrSqlParser().parse("ALTER TABLE lake.db.events ADD COLUMN " + column);
    }

    private static CreateTableStatement parse(String sql) {
        return (CreateTableStatement) new AntlrSqlParser().parse(sql);
    }
}
