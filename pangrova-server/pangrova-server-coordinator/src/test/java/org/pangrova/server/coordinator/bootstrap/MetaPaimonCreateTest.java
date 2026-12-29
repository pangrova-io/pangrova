package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.catalog.PaimonInitialSchema;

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
        assertThat(schema.json()).contains("event_id", "BIGINT").doesNotContain("fixture");
        assertThat(PaimonInitialSchema.restore(schema.fingerprint(), schema.objectUri(),
                schema.wire(), schema.sha256()))
                .isEqualTo(schema);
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

    private static CreateTableStatement parse(String sql) {
        return (CreateTableStatement) new AntlrSqlParser().parse(sql);
    }
}
