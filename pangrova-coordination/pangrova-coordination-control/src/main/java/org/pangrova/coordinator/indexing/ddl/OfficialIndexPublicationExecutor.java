package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.OfficialIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceOfficialIndexIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.Objects;
import java.util.Set;

/** Original authenticated catalog write for a format-owned official index, not an Artifact index build. */
@Internal
public final class OfficialIndexPublicationExecutor {
    private final CatalogRegistry catalogs;
    private final AccessControl access;

    public OfficialIndexPublicationExecutor(CatalogRegistry catalogs, AccessControl access) {
        this.catalogs = Objects.requireNonNull(catalogs);
        this.access = Objects.requireNonNull(access);
    }

    /** Typed, already selected original source; no object receipts, authorization bytes, or worker grants. */
    public record Request(QualifiedTableName table, SourceCatalogDeployment deployment, TableIdentity identity,
            long snapshot, int fieldId, String field, String index,
            SourceOfficialIndexIntent.Specification specification, SourceOfficialIndexIntent.Budget budget) {
        public Request {
            Objects.requireNonNull(table);
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(identity);
            Objects.requireNonNull(specification);
            Objects.requireNonNull(budget);
            if (!table.catalog().equals(deployment.catalog()) || !identity.hasFormatUuid()
                    || snapshot <= 0 || fieldId < 0 || !name(field) || !name(index)) {
                throw new IllegalArgumentException("Official index requires its original exact source and field");
            }
        }

        private static boolean name(String value) {
            return value != null && !value.isBlank() && value.length() <= 1024 && value.indexOf(0) < 0;
        }
    }

    /** Resolves the pinned catalog handle and captures the same raw source authorization used at publication. */
    public SourceSnapshot publish(QuerySession session, Request request) {
        var actor = Objects.requireNonNull(session.userIdentity(), "Official index requires its authenticated actor");
        var owner = session.queryAuthority().orElseThrow();
        var table = request.table();
        try (var operation = owner.enterOperation()) {
            if (!owner.queryId().equals(session.queryId()) || owner.isClosed()) {
                throw new IllegalStateException("Official index requires its original admitted query owner");
            }
            byte[] scope = authorize(access, actor, request);
            var connectorSession = SessionContextConverter.toConnectorSession(session, table.catalog(), table.schema());
            var queryCatalog = catalogs.queryCatalog(table.catalog(), connectorSession);
            var descriptor = queryCatalog.handle().getDescriptor();
            var actual = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                    descriptor.revision());
            if (!actual.equals(request.deployment())
                    || !(queryCatalog.metadata() instanceof OfficialIndexPublicationMetadata publication)) {
                throw new IllegalStateException("Original official index catalog publication is unavailable");
            }
            var base = queryCatalog.metadata().getTableHandle(connectorSession,
                    new SchemaTableName(table.schema(), table.table()));
            if (base == null || base.tableIdentity().filter(request.identity()::equals).isEmpty()) {
                throw new IllegalStateException("Official index table identity changed during selection");
            }
            var selected = base.withTimeTravelSnapshot(Long.toString(request.snapshot()));
            return publication.publishQualifiedOfficialIndex(connectorSession, selected, request.fieldId(),
                    request.field(), request.index(), request.specification(), request.budget(), scope);
        }
    }

    static byte[] authorize(AccessControl access, UserIdentity actor, Request request) {
        var table = request.table();
        var columns = Set.of(request.field());
        access.checkCanAlterTable(actor, table.catalog(), table.schema(), table.table());
        access.checkCanSelectFromColumns(actor, table.catalog(), table.schema(), table.table(), columns);
        if (access.getRowFilter(actor, table.catalog(), table.schema(), table.table()).isPresent()
                || access.getColumnMasks(actor, table.catalog(), table.schema(), table.table())
                .mask(request.field()).isPresent()) {
            throw new AccessDeniedException("Official index requires an untransformed source column");
        }
        return DeferredAuthorizationScopeCodec.encode(DeferredAuthorizationScope.raw(table, columns, table));
    }
}
