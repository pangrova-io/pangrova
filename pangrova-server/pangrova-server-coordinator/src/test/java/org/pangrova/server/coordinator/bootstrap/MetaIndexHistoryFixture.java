package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** Test observer on the SQL host's existing signed Meta session, not another metadata catalog. */
public final class MetaIndexHistoryFixture {
    private final MetaFileFixture host;
    private final ConnectorSession session;
    private final String catalog, schema, table;

    public MetaIndexHistoryFixture(
            MetaFileFixture host,
            ConnectorSession session,
            String catalog,
            String schema,
            String table) {
        this.host = host;
        this.session = session;
        this.catalog = catalog;
        this.schema = schema;
        this.table = table;
    }

    private record Cut(
            IndexAuthorityClient authority,
            IndexAuthorityClient.Scope scope,
            java.time.Instant through,
            MetaCallDeadline budget) {}

    private Cut select() {
        var r = host.runtime();
        var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5));
        var limit = MetaCallDeadline.start(deadline, Duration.ofSeconds(5));
        r.requireConfirmedReady(limit);
        String tenant = session.getProperties().get("tenant_id"), principal = session.getUser();
        if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank())
            throw new IllegalStateException("Missing authenticated index observer");
        var check =
                new SourceCatalogAclView.Check(
                        SourceCatalogAclView.Privilege.SELECT, catalog, schema, table);
        var result =
                r.sourceCatalogAuthority()
                        .readCatalogAcl(
                                tenant,
                                principal,
                                Optional.of(check),
                                OptionalLong.empty(),
                                deadline,
                                limit);
        if (!(result instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                || !current.observation().authorized()
                || !current.observation().canAlterAllTables(catalog, schema))
            throw new IllegalStateException("Cannot select retained index authority");
        var deployment = current.observation().findCatalog(catalog).orElseThrow();
        var scope =
                new IndexAuthorityClient.Scope(
                        tenant,
                        principal,
                        current.observation().authorizationRevision(),
                        catalog,
                        deployment.incarnation(),
                        deployment.revision(),
                        schema,
                        table);
        return new Cut(r.indexAuthority(), scope, deadline, limit);
    }

    public IndexAuthorityClient.Directory directory() {
        var cut = select();
        if (cut.authority().read(cut.scope(), cut.through(), cut.budget())
                instanceof IndexAuthorityClient.Directory d) return d;
        throw new IllegalStateException("Index directory unavailable");
    }

    public IndexAuthorityClient.RetainedGeneration retained(UUID id, int generation) {
        var cut = select();
        if (cut.authority()
                        .readRetained(
                                cut.scope(),
                                new IndexAuthorityClient.Generation(id, generation),
                                cut.through(),
                                cut.budget())
                instanceof IndexAuthorityClient.RetainedGeneration original) return original;
        throw new IllegalStateException("Retained physical generation unavailable");
    }
}
