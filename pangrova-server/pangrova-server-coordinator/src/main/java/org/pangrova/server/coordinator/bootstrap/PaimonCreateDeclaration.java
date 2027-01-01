package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.query.api.session.QuerySession;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** One SDK-authored schema and its exact storage scope. Building this declaration performs no table writes. */
record PaimonCreateDeclaration(UUID uuid, String root, String storageNamespace, PaimonInitialSchema schema) {
    private static final long UUID_VERSION_MASK = 0xf000L;
    private static final long UUID_VERSION_8 = 0x8000L;
    private static final long UUID_VARIANT_PAYLOAD = 0x3fff_ffff_ffff_ffffL;

    static PaimonCreateDeclaration build(CreateTableStatement statement, UUID uuid,
            Map<String, String> resolved, Optional<Path> pluginDirectory) {
        if (!ordinaryCreate(statement)) {
            throw new IllegalArgumentException("Expected one explicit ordinary Paimon CREATE TABLE statement");
        }
        var parts = statement.tableName().parts();
        if (!canonicalName(parts.get(1)) || !canonicalName(parts.get(2))) {
            throw new IllegalArgumentException("Expected canonical Paimon schema and table names");
        }
        var definition = TableDeclarationCompiler.compile(new SchemaTableName(parts.get(1), parts.get(2)), statement);
        String root = PaimonSchema.root(resolved, uuid);
        return PaimonSchema.installed(pluginDirectory, format -> declare(format, definition, uuid, root, resolved));
    }

    private static PaimonCreateDeclaration declare(PaimonCatalogFormat format, ConnectorTableMetadata definition,
            UUID uuid, String root, Map<String, String> resolved) {
        var seed = format.initialSchema(definition, root);
        PaimonSchema.requireVersion(seed, root, 0);
        if ("true".equals(definition.properties().get("deletion-vectors.enabled"))
                && !"lookup".equals(definition.properties().get("changelog-producer"))) {
            throw new IllegalArgumentException("Paimon write-only MOW requires a qualified compaction deployment");
        }
        var scope = format.scope(resolved, root);
        if (!root.equals(scope.tableRoot())) throw new IllegalArgumentException("Paimon table scope changed");
        return new PaimonCreateDeclaration(uuid, root, scope.namespaceId(), seed);
    }

    /** A single accepted statement always allocates the same root, including across Coordinator restarts. */
    static UUID tableId(String tenant, String catalog, String incarnation, String execution, String acceptance) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova.paimon.create.v1");
        Sha256Digests.updateUtf8Frame(digest, tenant);
        Sha256Digests.updateUtf8Frame(digest, catalog);
        Sha256Digests.updateUtf8Frame(digest, incarnation);
        Sha256Digests.updateUtf8Frame(digest, execution);
        Sha256Digests.updateUtf8Frame(digest, acceptance);
        return uuid(digest);
    }

    static UUID uuid(java.security.MessageDigest digest) {
        var id = ByteBuffer.wrap(digest.digest());
        long high = id.getLong() & ~UUID_VERSION_MASK | UUID_VERSION_8;
        long low = id.getLong() & UUID_VARIANT_PAYLOAD | Long.MIN_VALUE;
        return new UUID(high, low);
    }

    static boolean foregroundCreate(QuerySession session) {
        return session.userIdentity() != null && session.tenantId() != null && !session.tenantId().isBlank()
                && !session.internalMaterializationExecution() && session.stageImportWrite().isEmpty()
                && session.snapshotReadFence().isEmpty() && session.sourceSnapshots().isEmpty()
                && session.sourceIncrementalRanges().isEmpty() && session.queryAuthority().isPresent();
    }

    static boolean ordinaryCreate(CreateTableStatement statement) {
        return statement.tableName().parts().size() == 3 && !statement.ifNotExists()
                && statement.sortColumns().isEmpty()
                && (statement.primaryKeyColumns().isEmpty()
                        ? !statement.properties().containsKey("primary-key")
                        : new java.util.HashSet<>(statement.primaryKeyColumns()).size()
                                == statement.primaryKeyColumns().size()
                            && (!statement.properties().containsKey("primary-key")
                                || String.join(",", statement.primaryKeyColumns()).equals(
                                        statement.properties().get("primary-key"))))
                && !statement.useZOrder() && statement.comment().isEmpty()
                && statement.columns().stream().allMatch(column ->
                        (column.nullable() || statement.primaryKeyColumns().contains(column.name()))
                        && column.defaultValue().isEmpty() && column.embeddingSpec().isEmpty());
    }

    static boolean canonicalName(String value) {
        return value != null && value.matches("[A-Za-z_][A-Za-z0-9_]{0,127}");
    }
}
