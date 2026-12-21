package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.OfficialIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceOfficialIndexIntent;
import org.pangrova.connector.api.metadata.SourceScalarIndexIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;

/** Original authenticated catalog write for a format-owned official index, not an Artifact index build. */
@Internal
public final class OfficialIndexPublicationExecutor {
    private final BiFunction<String, ConnectorSession, CatalogRegistry.QueryCatalog> queryCatalogs;
    private final AccessControl access;

    public OfficialIndexPublicationExecutor(CatalogRegistry catalogs, AccessControl access) {
        queryCatalogs = Objects.requireNonNull(catalogs)::queryCatalog;
        this.access = Objects.requireNonNull(access);
    }

    private record ExactTarget(QualifiedTableName table, SourceCatalogDeployment deployment, TableIdentity identity,
            long snapshot, int fieldId, String field, String index) {
        private ExactTarget {
            Objects.requireNonNull(table);
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(identity);
            if (!table.catalog().equals(deployment.catalog()) || !identity.hasFormatUuid()
                    || !Sha256Digests.isSha256Hex(identity.schemaFingerprint())
                    || snapshot <= 0 || fieldId < 0 || !name(field) || !name(index)) {
                throw new IllegalArgumentException("Official index requires its original exact source and field");
            }
        }

        private static boolean name(String value) {
            return value != null && !value.isBlank() && value.length() <= 1024 && value.indexOf(0) < 0;
        }
    }

    /** Typed, already selected original source; no object receipts, authorization bytes, or worker grants. */
    public record Request(QualifiedTableName table, SourceCatalogDeployment deployment, TableIdentity identity,
            long snapshot, int fieldId, String field, String index,
            SourceOfficialIndexIntent.Specification specification, SourceOfficialIndexIntent.Budget budget) {
        public Request {
            new ExactTarget(table, deployment, identity, snapshot, fieldId, field, index);
            Objects.requireNonNull(specification);
            Objects.requireNonNull(budget);
        }

        private ExactTarget target() {
            return new ExactTarget(table, deployment, identity, snapshot, fieldId, field, index);
        }
    }

    /** Scalar B-tree publication uses the same source authorization but its own format and budget contract. */
    public record ScalarRequest(QualifiedTableName table, SourceCatalogDeployment deployment, TableIdentity identity,
            long snapshot, int fieldId, String field, String index, SourceScalarIndexIntent.Budget budget) {
        public ScalarRequest {
            new ExactTarget(table, deployment, identity, snapshot, fieldId, field, index);
            Objects.requireNonNull(budget);
        }

        private ExactTarget target() {
            return new ExactTarget(table, deployment, identity, snapshot, fieldId, field, index);
        }
    }

    @FunctionalInterface
    private interface FormatPublication {
        SourceSnapshot publish(ConnectorMetadata metadata, ConnectorSession session,
                ConnectorTableHandle selected, byte[] authority);
    }

    /** Resolves the pinned catalog handle and captures the same raw source authorization used at publication. */
    public SourceSnapshot publish(QuerySession session, Request request) {
        return publish(session, request.target(), (metadata, connector, selected, scope) -> {
            if (!(metadata instanceof OfficialIndexPublicationMetadata publication)) {
                throw new IllegalStateException("Original official index catalog publication is unavailable");
            }
            return publication.publishQualifiedOfficialIndex(connector, selected, request.fieldId(),
                    request.field(), request.index(), request.specification(), request.budget(), scope);
        });
    }

    /** Resolve the admitted SQL target once, then use the same guarded publication as the trusted host. */
    SourceSnapshot publishFormat(QuerySession session, QualifiedTableName table, long snapshot,
            String field, String index, IndexType type) {
        return publishFormat(session, table, snapshot, Optional.of(field), index, type);
    }

    SourceSnapshot rebuildFormat(QuerySession session, QualifiedTableName table, long snapshot, String index) {
        return publishFormat(session, table, snapshot, Optional.empty(), index, IndexType.BTREE);
    }

    private SourceSnapshot publishFormat(QuerySession session, QualifiedTableName table, long snapshot,
            Optional<String> requested, String index, IndexType type) {
        var owner = session.queryAuthority().orElseThrow();
        try (var operation = owner.enterOperation()) {
            if (!owner.queryId().equals(session.queryId()) || owner.isClosed()) {
                throw new IllegalStateException("Format index requires its original query");
            }
            var actor = Objects.requireNonNull(session.userIdentity());
            if (requested.isEmpty()) {
                access.checkCanAlterTable(actor, table.catalog(), table.schema(), table.table());
            }
            var requestedScope = requested.map(column -> authorize(access, actor, table, column));
            var connector = SessionContextConverter.toConnectorSession(session, table.catalog(), table.schema());
            var catalog = queryCatalogs.apply(table.catalog(), connector);
            var descriptor = catalog.handle().getDescriptor();
            var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                    descriptor.revision());
            var name = new SchemaTableName(table.schema(), table.table());
            var selected = Objects.requireNonNull(
                    type == IndexType.BTREE && catalog.metadata() instanceof ScalarIndexPublicationMetadata scalar
                            ? scalar.scalarIndexTable(connector, name, snapshot)
                            : catalog.metadata().getTableHandle(connector, name), "Missing format index target");
            var identity = selected.tableIdentity().orElseThrow();
            if (type == IndexType.BTREE && catalog.metadata() instanceof ScalarIndexPublicationMetadata scalar) {
                var rebuild = requested.isEmpty()
                        ? Optional.of(scalar.invalidatedBtree(connector, selected, snapshot, index))
                        : Optional.<ScalarIndexPublicationMetadata.InvalidatedBtree>empty();
                String field = requested.orElseGet(() -> rebuild.orElseThrow().field());
                var scope = requestedScope.orElseGet(() -> authorize(access, actor, table, field));
                int fieldId = scalar.scalarIndexFieldId(connector, selected, snapshot, field);
                if (rebuild.isPresent()) {
                    var previous = rebuild.orElseThrow();
                    if (!index.equals(previous.index()) || fieldId != previous.fieldId()
                            || previous.source().version() != snapshot) {
                        throw new IllegalArgumentException("B-tree rebuild target changed since invalidation");
                    }
                }
                var target = new ExactTarget(table, deployment, identity, snapshot, fieldId, field, index);
                var accepted = scalar.publishQualifiedScalarIndex(connector, selected, fieldId, field, index,
                        SQL_BTREE_BUDGET, scope, rebuild);
                return requirePublished(target, session.tenantId(), accepted);
            }
            if (requested.isEmpty()
                    || !(catalog.metadata() instanceof OfficialIndexPublicationMetadata publication)) {
                throw new UnsupportedOperationException("Catalog cannot publish this format index");
            }
            String field = requested.orElseThrow();
            var scope = requestedScope.orElseThrow();
            var resolved = publication.officialIndexField(connector, selected, snapshot, field);
            var spec = resolved.specification();
            requireIndexType(type, spec);
            int fieldId = resolved.id();
            var target = new ExactTarget(table, deployment, identity, snapshot, fieldId, field, index);
            var accepted = publication.publishQualifiedOfficialIndex(connector, selected, fieldId, field, index,
                    spec, SQL_SEARCH_BUDGET, scope);
            return requirePublished(target, session.tenantId(), accepted);
        }
    }

    static void requireIndexType(IndexType type, SourceOfficialIndexIntent.Specification specification) {
        if (!(type == IndexType.INVERTED && specification instanceof SourceOfficialIndexIntent.Utf8Bm25)
                && !(type == IndexType.VECTOR && specification instanceof SourceOfficialIndexIntent.IvfFlatL2)) {
            throw new IllegalArgumentException("Requested index differs from the declared search field");
        }
    }

    private static final long MIB = 1024L * 1024;
    private static final SourceOfficialIndexIntent.Budget SQL_SEARCH_BUDGET =
            new SourceOfficialIndexIntent.Budget(8 * MIB, 16 * MIB, 16, 4 * MIB, 28 * MIB);
    private static final SourceScalarIndexIntent.Budget SQL_BTREE_BUDGET =
            new SourceScalarIndexIntent.Budget(8 * MIB, 8 * MIB, 8, 4 * MIB, 20 * MIB);

    /** Admits only the scalar-specific format SPI under the original protected source and query. */
    public SourceSnapshot publishScalar(QuerySession session, ScalarRequest request) {
        return publish(session, request.target(), (metadata, connector, selected, scope) -> {
            if (!(metadata instanceof ScalarIndexPublicationMetadata publication)) {
                throw new IllegalStateException("Original scalar index catalog publication is unavailable");
            }
            return publication.publishQualifiedScalarIndex(connector, selected, request.fieldId(),
                    request.field(), request.index(), request.budget(), scope, Optional.empty());
        });
    }

    private SourceSnapshot publish(QuerySession session, ExactTarget request, FormatPublication publication) {
        var actor = Objects.requireNonNull(session.userIdentity(), "Official index requires its authenticated actor");
        var owner = session.queryAuthority().orElseThrow();
        var table = request.table();
        try (var operation = owner.enterOperation()) {
            if (!owner.queryId().equals(session.queryId()) || owner.isClosed()) {
                throw new IllegalStateException("Official index requires its original admitted query owner");
            }
            byte[] scope = authorize(access, actor, request);
            var connectorSession = SessionContextConverter.toConnectorSession(session, table.catalog(), table.schema());
            var queryCatalog = queryCatalogs.apply(table.catalog(), connectorSession);
            var descriptor = queryCatalog.handle().getDescriptor();
            var actual = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                    descriptor.revision());
            if (!actual.equals(request.deployment())) {
                throw new IllegalStateException("Original official index catalog publication is unavailable");
            }
            var base = queryCatalog.metadata().getTableHandle(connectorSession,
                    new SchemaTableName(table.schema(), table.table()));
            if (base == null || base.tableIdentity().filter(request.identity()::equals).isEmpty()) {
                throw new IllegalStateException("Official index table identity changed during selection");
            }
            var selected = base.withTimeTravelSnapshot(Long.toString(request.snapshot()));
            var accepted = publication.publish(queryCatalog.metadata(), connectorSession, selected, scope);
            return requirePublished(request, session.tenantId(), accepted);
        }
    }

    /** The returned accepted version must belong to the admitted table, not merely be a successful RPC. */
    static SourceSnapshot requirePublished(Request request, String tenant, SourceSnapshot accepted) {
        return requirePublished(request.target(), tenant, accepted);
    }

    static SourceSnapshot requirePublished(ScalarRequest request, String tenant, SourceSnapshot accepted) {
        return requirePublished(request.target(), tenant, accepted);
    }

    private static SourceSnapshot requirePublished(ExactTarget request, String tenant, SourceSnapshot accepted) {
        var state = Objects.requireNonNull(accepted, "Missing original accepted index publication").table();
        var proof = accepted.reference();
        long successor = Math.addExact(request.snapshot(), 1);
        var name = new SchemaTableName(request.table().schema(), request.table().table());
        var schema = HexFormat.of().parseHex(request.identity().schemaFingerprint());
        if (!proof.deployment().equals(request.deployment())
                || !state.key().table().equals(name) || !state.key().tenant().equals(tenant)
                || !proof.tenant().equals(tenant)
                || !state.tableId().equals(request.identity().formatTableUuid())
                || !proof.tableId().equals(state.tableId())
                || !state.datasetUri().equals(request.identity().location())
                || !proof.datasetUri().equals(state.datasetUri())
                || proof.generation() != state.generation()
                || proof.version() != successor || state.version() != successor
                || proof.exactRevisionScopeSha256().isEmpty()
                || !MessageDigest.isEqual(schema, state.schemaSha256())
                || !MessageDigest.isEqual(schema, proof.schemaSha256())) {
            throw new IllegalStateException("Official index result differs from its original accepted source");
        }
        return accepted;
    }

    static byte[] authorize(AccessControl access, UserIdentity actor, Request request) {
        return authorize(access, actor, request.target());
    }

    static byte[] authorize(AccessControl access, UserIdentity actor, ScalarRequest request) {
        return authorize(access, actor, request.target());
    }

    private static byte[] authorize(AccessControl access, UserIdentity actor, ExactTarget request) {
        return authorize(access, actor, request.table(), request.field());
    }

    private static byte[] authorize(AccessControl access, UserIdentity actor, QualifiedTableName table, String field) {
        var columns = Set.of(field);
        access.checkCanAlterTable(actor, table.catalog(), table.schema(), table.table());
        access.checkCanSelectFromColumns(actor, table.catalog(), table.schema(), table.table(), columns);
        if (access.getRowFilter(actor, table.catalog(), table.schema(), table.table()).isPresent()
                || access.getColumnMasks(actor, table.catalog(), table.schema(), table.table())
                .mask(field).isPresent()) {
            throw new AccessDeniedException("Official index requires an untransformed source column");
        }
        return DeferredAuthorizationScopeCodec.encode(DeferredAuthorizationScope.raw(table, columns, table));
    }
}
